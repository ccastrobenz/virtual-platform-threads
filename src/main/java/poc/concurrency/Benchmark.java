package poc.concurrency;

import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import jdk.jfr.Configuration;
import jdk.jfr.DataAmount;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;
import jdk.jfr.Recording;
import jdk.jfr.StackTrace;
import jdk.jfr.Timespan;

public final class Benchmark {
    private static final String USAGE = """
            Uso: Benchmark [all|pool|future|virtual|structured] [llamadas] [latencia-ms]
                           [hilos-pool] [rondas] [archivo.jfr]
                 Benchmark structured-failure
            Valores por defecto: all 5000 30 64 1
            """;

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.print(USAGE);
            return;
        }
        if (args.length == 1 && args[0].equals("structured-failure")) {
            showStructuredFailure();
            return;
        }

        Options options;
        try {
            options = Options.parse(args);
        } catch (IllegalArgumentException error) {
            System.err.println(error.getMessage());
            System.err.print(USAGE);
            System.exit(2);
            return;
        }

        int warmupCalls = Math.min(options.calls(), 500);
        System.out.printf("JDK %s | %d CPU lógicas visibles | %d llamadas por lote | %d ms de espera | pool de %d%n",
                Runtime.version(), Runtime.getRuntime().availableProcessors(),
                options.calls(), options.delayMs(), options.poolSize());
        System.out.printf("Calentamiento: %d llamadas por estrategia%n", warmupCalls);
        for (Mode mode : options.modes()) {
            runBatch(mode, new Workload(warmupCalls, options.delayMs()), options.poolSize());
        }

        try (var recording = options.recordingPath() == null ? null : startRecording()) {
            System.out.printf("%5s %-11s %10s %12s %12s %12s %12s %12s %12s%n",
                    "ronda", "modo", "completas", "lote ms", "llamadas/s", "p95 ms",
                    "pico activas", "heap ini MiB", "heap max MiB");
            for (int round = 0; round < options.rounds(); round++) {
                for (Mode mode : options.modes()) {
                    measure(mode, round + 1, options);
                }
            }
            if (recording != null) {
                recording.stop();
                recording.dump(options.recordingPath());
                System.out.println("Grabación JFR guardada en " + options.recordingPath());
            }
        }
    }

    private static void measure(Mode mode, int round, Options options) throws Exception {
        var event = new BatchEvent();
        var memory = ManagementFactory.getMemoryMXBean();
        long heapStart = memory.getHeapMemoryUsage().getUsed();
        var heapPeak = new AtomicLong(heapStart);
        var workload = new Workload(options.calls(), options.delayMs());
        long elapsedNanos;
        try (var sampler = Executors.newSingleThreadScheduledExecutor()) {
            Runnable sample = () -> heapPeak.accumulateAndGet(memory.getHeapMemoryUsage().getUsed(), Math::max);
            var sampling = sampler.scheduleAtFixedRate(sample, 0, 5, TimeUnit.MILLISECONDS);
            event.begin();
            runBatch(mode, workload, options.poolSize());
            elapsedNanos = System.nanoTime() - workload.startedAt;
            event.end();
            sample.run();
            sampling.cancel(false);
        }

        long p95Nanos = workload.p95Nanos();
        double throughput = options.calls() * 1_000_000_000.0 / elapsedNanos;
        int peakInFlight = workload.peakInFlight.get();
        long peakBytes = heapPeak.get();
        System.out.printf(Locale.ROOT, "%5d %-11s %10d %12.1f %12.1f %12.1f %12d %12.2f %12.2f%n",
                round, mode.cliName(), options.calls(), elapsedNanos / 1_000_000.0, throughput,
                p95Nanos / 1_000_000.0, peakInFlight, heapStart / 1_048_576.0, peakBytes / 1_048_576.0);

        event.mode = mode.cliName();
        event.round = round;
        event.calls = options.calls();
        event.callsPerSecond = throughput;
        event.elapsedNanos = elapsedNanos;
        event.p95Nanos = p95Nanos;
        event.peakInFlight = peakInFlight;
        event.heapStartBytes = heapStart;
        event.heapPeakBytes = peakBytes;
        event.commit();
    }

    private static Recording startRecording() throws Exception {
        var recording = new Recording(Configuration.getConfiguration("profile"));
        try {
            recording.enable(BatchEvent.class).withoutStackTrace();
            recording.enable("jdk.VirtualThreadPinned").withThreshold(Duration.ofMillis(1)).withStackTrace();
            recording.start();
            return recording;
        } catch (RuntimeException | Error failure) {
            recording.close();
            throw failure;
        }
    }

    private static void runBatch(Mode mode, Workload workload, int poolSize) throws Exception {
        workload.startedAt = System.nanoTime();
        switch (mode) {
            case POOL -> runWithFutures(newPool(poolSize), workload);
            case FUTURE -> runWithCompletableFutures(poolSize, workload);
            case VIRTUAL -> runWithFutures(Executors.newVirtualThreadPerTaskExecutor(), workload);
            case STRUCTURED -> runInScope(workload);
        }
    }

    private static ThreadPoolExecutor newPool(int poolSize) {
        return new ThreadPoolExecutor(poolSize, poolSize, 0, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>());
    }

    private static void runWithFutures(ExecutorService executor, Workload workload) throws Exception {
        try (executor) {
            List<Future<Void>> futures = new ArrayList<>(workload.latencies.length);
            for (int call = 0; call < workload.latencies.length; call++) {
                futures.add(executor.submit(workload.task(call)));
            }
            for (var future : futures) {
                future.get();
            }
        }
    }

    private static void runWithCompletableFutures(int poolSize, Workload workload) {
        try (var executor = newPool(poolSize)) {
            var futures = new CompletableFuture<?>[workload.latencies.length];
            for (int call = 0; call < workload.latencies.length; call++) {
                int index = call;
                futures[call] = CompletableFuture.runAsync(() -> {
                    try {
                        workload.call(index);
                    } catch (InterruptedException error) {
                        Thread.currentThread().interrupt();
                        throw new CompletionException(error);
                    }
                }, executor);
            }
            CompletableFuture.allOf(futures).join();
        }
    }

    private static void runInScope(Workload workload) throws InterruptedException {
        try (var scope = StructuredTaskScope.open()) {
            for (int call = 0; call < workload.latencies.length; call++) {
                scope.fork(workload.task(call));
            }
            scope.join();
        }
    }

    private static void showStructuredFailure() throws InterruptedException {
        var siblingStarted = new CountDownLatch(1);
        var siblingInterrupted = new AtomicBoolean();
        var simulatedFailure = new IllegalStateException("Fallo simulado de una dependencia");
        try (var scope = StructuredTaskScope.open()) {
            scope.fork(() -> {
                siblingStarted.countDown();
                try {
                    Thread.sleep(Duration.ofSeconds(30));
                } catch (InterruptedException error) {
                    siblingInterrupted.set(true);
                    throw error;
                }
                return null;
            });
            scope.fork((Callable<Void>) () -> {
                siblingStarted.await();
                throw simulatedFailure;
            });
            scope.join();
            throw new AssertionError("Se esperaba que join() propagara el fallo");
        } catch (StructuredTaskScope.FailedException error) {
            if (error.getCause() != simulatedFailure || !siblingInterrupted.get()) {
                throw new AssertionError("El scope no propagó el fallo esperado y canceló la tarea hermana", error);
            }
            System.out.println("Causa propagada por join(): " + error.getCause().getMessage());
            System.out.println("Tarea hermana interrumpida antes del cierre del scope");
        }
    }

    private static final class Workload {
        private final long[] latencies;
        private final int delayMs;
        private final AtomicInteger inFlight = new AtomicInteger();
        private final AtomicInteger peakInFlight = new AtomicInteger();
        private long startedAt;

        private Workload(int calls, int delayMs) {
            this.latencies = new long[calls];
            this.delayMs = delayMs;
        }

        private Callable<Void> task(int index) {
            return () -> {
                call(index);
                return null;
            };
        }

        private void call(int index) throws InterruptedException {
            int active = inFlight.incrementAndGet();
            try {
                peakInFlight.accumulateAndGet(active, Math::max);
                Thread.sleep(delayMs);
                latencies[index] = System.nanoTime() - startedAt;
            } finally {
                inFlight.decrementAndGet();
            }
        }

        private long p95Nanos() {
            Arrays.sort(latencies);
            if (latencies[0] <= 0) {
                throw new IllegalStateException("El lote contiene llamadas sin completar");
            }
            return latencies[(int) Math.ceil(latencies.length * 0.95) - 1];
        }
    }

    private enum Mode {
        POOL, FUTURE, VIRTUAL, STRUCTURED;

        String cliName() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    private record Options(List<Mode> modes, int calls, int delayMs, int poolSize, int rounds, Path recordingPath) {
        static Options parse(String[] args) {
            if (args.length > 6) {
                throw new IllegalArgumentException("Demasiados argumentos");
            }
            String mode = args.length == 0 ? "all" : args[0];
            List<Mode> modes = mode.equals("all") ? List.of(Mode.values()) : List.of(parseMode(mode));
            return new Options(modes, positiveInt(args, 1, 5000, "llamadas"),
                    positiveInt(args, 2, 30, "latencia-ms"), positiveInt(args, 3, 64, "hilos-pool"),
                    positiveInt(args, 4, 1, "rondas"), args.length == 6 ? Path.of(args[5]) : null);
        }

        private static Mode parseMode(String name) {
            for (Mode mode : Mode.values()) {
                if (mode.cliName().equals(name)) {
                    return mode;
                }
            }
            throw new IllegalArgumentException("Estrategia desconocida: " + name);
        }

        private static int positiveInt(String[] args, int index, int fallback, String name) {
            if (args.length <= index) {
                return fallback;
            }
            int value;
            try {
                value = Integer.parseInt(args[index]);
            } catch (NumberFormatException error) {
                throw new IllegalArgumentException(name + " debe ser un entero positivo", error);
            }
            if (value < 1) {
                throw new IllegalArgumentException(name + " debe ser un entero positivo");
            }
            return value;
        }
    }

    @Name("poc.concurrency.Batch")
    @Label("Lote de I/O simulado")
    @StackTrace(false)
    static final class BatchEvent extends Event {
        @Label("Estrategia") String mode;
        @Label("Ronda") int round;
        @Label("Llamadas completadas") int calls;
        @Label("Llamadas por segundo") double callsPerSecond;
        @Label("Tiempo del lote") @Timespan(Timespan.NANOSECONDS) long elapsedNanos;
        @Label("Latencia p95") @Timespan(Timespan.NANOSECONDS) long p95Nanos;
        @Label("Pico de llamadas activas") int peakInFlight;
        @Label("Heap usado inicial") @DataAmount(DataAmount.BYTES) long heapStartBytes;
        @Label("Pico de heap usado") @DataAmount(DataAmount.BYTES) long heapPeakBytes;
    }
}
