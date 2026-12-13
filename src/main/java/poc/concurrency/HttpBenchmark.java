package poc.concurrency;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntConsumer;

public final class HttpBenchmark {
    private static final long NANOS_PER_SECOND = 1_000_000_000;
    private static final int UNBOUNDED_QUEUE = -1;
    private static final String USAGE = """
            Uso: HttpBenchmark MODO PUERTO LIMITE burst LLAMADAS [TIMEOUT_MS]
                 HttpBenchmark MODO PUERTO LIMITE rate LLAMADAS_POR_SEG SEGUNDOS [TIMEOUT_MS] [--queue N]
            Modos: pool | future | virtual | structured | async. Timeout por defecto: 3000 ms.
            --queue N limita las llegadas pendientes. Con 0, se rechaza si no hay cupo inmediato.
            """;
    private static final HttpResponse.BodyHandler<Void> DISCARD_BODY = HttpResponse.BodyHandlers.discarding();

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.print(USAGE);
            return;
        }
        Options options;
        try {
            options = Options.parse(args);
        } catch (IllegalArgumentException | ArithmeticException invalid) {
            System.err.println(invalid.getMessage());
            System.err.print(USAGE);
            System.exit(2);
            return;
        }

        try (var client = newClient()) {
            if (client.send(request(options.port(), "/health", 2_000), DISCARD_BODY).statusCode() != 200) {
                throw new IOException("El servidor local no respondió correctamente a /health");
            }
            var request = request(options.port(), "/call", options.timeoutMs());
            var warmup = new Trial(client, request, Math.min(options.limit(), options.calls()), options.limit(), 0,
                    UNBOUNDED_QUEUE);
            warmup.run(options.mode());
            var trial = new Trial(client, request, options.calls(), options.limit(), options.rate(), options.queueLimit());
            trial.run(options.mode());
            trial.writeCsv(options);
        }
    }

    static HttpClient newClient() {
        return HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2)).build();
    }

    static HttpRequest request(int port, String path, int timeoutMs) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofMillis(timeoutMs)).build();
    }

    private static final class Trial {
        private final HttpClient client;
        private final HttpRequest request;
        private final int limit;
        private final int rate;
        private final int queueLimit;
        private final Semaphore slots;
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicInteger peak = new AtomicInteger();
        private final Outcome[] outcomes;
        private final long[] latencyNanos;
        private int peakQueued;
        private long start;
        private long elapsed;

        Trial(HttpClient client, HttpRequest request, int calls, int limit, int rate, int queueLimit) {
            this.client = client;
            this.request = request;
            this.limit = limit;
            this.rate = rate;
            this.queueLimit = queueLimit;
            this.slots = new Semaphore(limit);
            this.outcomes = new Outcome[calls];
            this.latencyNanos = new long[calls];
        }

        void run(Mode mode) throws InterruptedException {
            start = System.nanoTime();
            switch (mode) {
                case POOL, FUTURE -> {
                    int workers = Math.min(limit, outcomes.length);
                    try (var executor = new ThreadPoolExecutor(workers, workers, 0, TimeUnit.MILLISECONDS,
                            new LinkedBlockingQueue<>())) {
                        if (mode == Mode.POOL) {
                            dispatch(index -> executor.execute(() -> send(index)));
                        } else {
                            var stages = new ArrayList<CompletableFuture<Void>>();
                            dispatch(index -> stages.add(CompletableFuture.runAsync(() -> send(index), executor)));
                            CompletableFuture.allOf(stages.toArray(CompletableFuture<?>[]::new)).join();
                        }
                    }
                }
                case VIRTUAL -> {
                    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                        dispatch(index -> executor.execute(() -> send(index)));
                    }
                }
                case STRUCTURED -> {
                    try (var scope = StructuredTaskScope.open()) {
                        dispatch(index -> scope.fork(() -> send(index)));
                        scope.join();
                    }
                }
                case ASYNC -> {
                    dispatch(this::sendAsync);
                    slots.acquire(limit);
                    slots.release(limit);
                }
            }
            if (rate != 0) {
                waitUntil(outcomes.length * NANOS_PER_SECOND / rate);
            }
            elapsed = System.nanoTime() - start;
        }

        private void dispatch(IntConsumer submit) throws InterruptedException {
            if (queueLimit != UNBOUNDED_QUEUE) {
                dispatchWithBoundedQueue(submit);
                return;
            }
            for (int index = 0; index < outcomes.length; index++) {
                waitUntil(dueNanos(index));
                slots.acquire();
                admit(index, submit);
            }
        }

        private void dispatchWithBoundedQueue(IntConsumer submit) throws InterruptedException {
            var pending = new ArrayDeque<Integer>();
            for (int index = 0; index < outcomes.length; index++) {
                long due = dueNanos(index);
                // Atiende primero las llegadas pendientes mientras esperas la siguiente.
                while (!pending.isEmpty()
                        && slots.tryAcquire(Math.max(0, due - (System.nanoTime() - start)), TimeUnit.NANOSECONDS)) {
                    admit(pending.removeFirst(), submit);
                }
                waitUntil(due);
                if (pending.isEmpty() && slots.tryAcquire()) {
                    admit(index, submit);
                } else if (pending.size() < queueLimit) {
                    pending.addLast(index);
                    peakQueued = Math.max(peakQueued, pending.size());
                } else {
                    outcomes[index] = Outcome.REJECTED;
                }
            }
            while (!pending.isEmpty()) {
                slots.acquire();
                admit(pending.removeFirst(), submit);
            }
        }

        private void admit(int index, IntConsumer submit) {
            peak.accumulateAndGet(active.incrementAndGet(), Math::max);
            submit.accept(index);
        }

        private void waitUntil(long offsetNanos) throws InterruptedException {
            long remaining = offsetNanos - (System.nanoTime() - start);
            while (remaining > 0 && !Thread.currentThread().isInterrupted()) {
                LockSupport.parkNanos(remaining);
                remaining = offsetNanos - (System.nanoTime() - start);
            }
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
        }

        private long dueNanos(int index) {
            return rate == 0 ? 0 : index * NANOS_PER_SECOND / rate;
        }

        private void send(int index) {
            try {
                record(index, status(client.send(request, DISCARD_BODY)), null);
            } catch (IOException failure) {
                record(index, null, failure);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new CompletionException(interrupted);
            } finally {
                releaseSlot();
            }
        }

        private void sendAsync(int index) {
            client.sendAsync(request, DISCARD_BODY).whenComplete((response, failure) -> {
                try {
                    if (failure == null) {
                        record(index, status(response), null);
                    } else {
                        record(index, null, failure);
                    }
                } finally {
                    releaseSlot();
                }
            });
        }

        private void record(int index, Outcome outcome, Throwable failure) {
            latencyNanos[index] = System.nanoTime() - start - dueNanos(index);
            if (failure instanceof CompletionException wrapped) {
                failure = wrapped.getCause();
            }
            if (failure != null) {
                outcome = failure instanceof HttpTimeoutException ? Outcome.TIMEOUT : Outcome.IO_ERROR;
            }
            outcomes[index] = outcome;
        }

        private void releaseSlot() {
            active.decrementAndGet();
            slots.release();
        }

        void writeCsv(Options options) {
            var counts = new int[Outcome.values().length];
            int completed = 0;
            int completedInWindow = 0;
            int successfulInWindow = 0;
            long windowNanos = options.rate() == 0 ? elapsed : options.seconds() * NANOS_PER_SECOND;
            for (int index = 0; index < outcomes.length; index++) {
                Outcome outcome = outcomes[index];
                if (outcome == null) {
                    throw new IllegalStateException("Falta el resultado de la llamada " + index);
                }
                counts[outcome.ordinal()]++;
                if (outcome == Outcome.REJECTED) {
                    continue;
                }
                long latency = latencyNanos[index];
                latencyNanos[completed++] = latency;
                if (dueNanos(index) + latency <= windowNanos) {
                    completedInWindow++;
                    if (outcome == Outcome.OK) {
                        successfulInWindow++;
                    }
                }
            }
            Arrays.sort(latencyNanos, 0, completed);
            double duration = elapsed / (double) NANOS_PER_SECOND;
            double window = windowNanos / (double) NANOS_PER_SECOND;
            System.out.println("mode,pattern,limit,target_rps,window_s,elapsed_s,offered,completed,ok,"
                    + "http_errors,timeouts,io_errors,completed_in_window,peak_in_flight,goodput_rps,"
                    + "p50_ms,p95_ms,p99_ms,rss_peak_kib,queue_limit,peak_queued,rejected");
            System.out.printf(Locale.ROOT,
                    "%s,%s,%d,%d,%.3f,%.3f,%d,%d,%d,%d,%d,%d,%d,%d,%.2f,%s,%s,%s,%s,%s,%s,%d%n",
                    options.mode().name().toLowerCase(Locale.ROOT), rate == 0 ? "burst" : "rate",
                    limit, rate, window, duration, outcomes.length, completed,
                    counts[Outcome.OK.ordinal()], counts[Outcome.HTTP_ERROR.ordinal()], counts[Outcome.TIMEOUT.ordinal()],
                    counts[Outcome.IO_ERROR.ordinal()], completedInWindow, peak.get(), successfulInWindow / window,
                    percentile(0.50, completed), percentile(0.95, completed), percentile(0.99, completed), peakRssKiB(),
                    queueLimit == UNBOUNDED_QUEUE ? "" : Integer.toString(queueLimit),
                    queueLimit == UNBOUNDED_QUEUE ? "" : Integer.toString(peakQueued), counts[Outcome.REJECTED.ordinal()]);
        }

        private String percentile(double quantile, int completed) {
            if (completed == 0) {
                return "";
            }
            double millis = latencyNanos[(int) Math.ceil(completed * quantile) - 1] / 1_000_000.0;
            return String.format(Locale.ROOT, "%.2f", millis);
        }
    }

    private static Outcome status(HttpResponse<Void> response) {
        return response.statusCode() / 100 == 2 ? Outcome.OK : Outcome.HTTP_ERROR;
    }

    private static String peakRssKiB() {
        try (var lines = Files.lines(Path.of("/proc/self/status"))) {
            return lines.filter(line -> line.startsWith("VmHWM:")).findFirst()
                    .map(line -> line.substring("VmHWM:".length()).strip().split("\\s+")[0]).orElse("");
        } catch (IOException unsupported) {
            return "";
        }
    }

    private enum Mode { POOL, FUTURE, VIRTUAL, STRUCTURED, ASYNC }

    private enum Outcome { OK, HTTP_ERROR, TIMEOUT, IO_ERROR, REJECTED }

    private record Options(Mode mode, int port, int limit, int calls, int rate, int seconds, int timeoutMs,
                           int queueLimit) {
        static Options parse(String[] args) {
            if (args.length < 5) {
                throw new IllegalArgumentException("Faltan argumentos");
            }
            Mode mode = Mode.valueOf(args[0].toUpperCase(Locale.ROOT));
            int port = positive(args[1]);
            if (port > 65_535) {
                throw new IllegalArgumentException("El puerto debe estar entre 1 y 65535");
            }
            int limit = positive(args[2]);
            int amount = positive(args[4]);
            return switch (args[3]) {
                case "burst" -> new Options(mode, port, limit, amount, 0, 0, readTimeout(args, 5, args.length),
                        UNBOUNDED_QUEUE);
                case "rate" -> {
                    if (args.length < 6) {
                        throw new IllegalArgumentException("Falta la duración de la carga sostenida");
                    }
                    int seconds = positive(args[5]);
                    int end = args.length;
                    int queueLimit = UNBOUNDED_QUEUE;
                    if (end >= 8 && args[end - 2].equals("--queue")) {
                        queueLimit = Integer.parseInt(args[end - 1]);
                        if (queueLimit < 0) {
                            throw new IllegalArgumentException("--queue debe ser cero o un entero positivo");
                        }
                        end -= 2;
                    }
                    yield new Options(mode, port, limit, Math.multiplyExact(amount, seconds), amount, seconds,
                            readTimeout(args, 6, end), queueLimit);
                }
                default -> throw new IllegalArgumentException("Patrón desconocido: " + args[3]);
            };
        }

        private static int readTimeout(String[] args, int index, int end) {
            if (end > index + 1) {
                throw new IllegalArgumentException("Demasiados argumentos");
            }
            return end == index ? 3_000 : positive(args[index]);
        }

        private static int positive(String arg) {
            int value = Integer.parseInt(arg);
            if (value < 1) {
                throw new IllegalArgumentException("Se esperaba un entero positivo: " + arg);
            }
            return value;
        }
    }
}
