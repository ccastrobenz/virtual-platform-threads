package poc.concurrency;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

public final class PinningDemo {
    private static final String PINNED_EVENT = "jdk.VirtualThreadPinned";
    private static final String CONTROL = "control-";
    private static final String MONITOR = "monitor-";

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("Uso: PinningDemo archivo.jfr");
            System.exit(2);
            return;
        }
        Path output = Path.of(args[0]);
        int tasks = 32;
        int delayMs = 50;
        runBatch(CONTROL, 4, 10);
        runBatch(MONITOR, 4, 10);

        double controlMs;
        double monitorMs;
        try (var recording = new Recording()) {
            recording.enable(PINNED_EVENT).withThreshold(Duration.ofMillis(1)).withStackTrace();
            recording.start();
            controlMs = runBatch(CONTROL, tasks, delayMs);
            monitorMs = runBatch(MONITOR, tasks, delayMs);
            recording.stop();
            recording.dump(output);
        }

        int controlEvents = 0;
        int monitorEvents = 0;
        try (var events = new RecordingFile(output)) {
            while (events.hasMoreEvents()) {
                var event = events.readEvent();
                if (!event.getEventType().getName().equals(PINNED_EVENT)) {
                    continue;
                }
                String threadName = event.getThread().getJavaName();
                if (threadName.startsWith(CONTROL)) {
                    controlEvents++;
                } else if (threadName.startsWith(MONITOR)) {
                    monitorEvents++;
                }
            }
        }

        System.out.printf("JDK %s | %d tareas de %d ms%n", Runtime.version(), tasks, delayMs);
        System.out.printf(Locale.ROOT, "Sin monitor   %7.1f ms | %d eventos de pinning%n", controlMs, controlEvents);
        System.out.printf(Locale.ROOT, "Con monitor   %7.1f ms | %d eventos de pinning%n", monitorMs, monitorEvents);
        System.out.println("Grabación JFR guardada en " + output);
    }

    private static double runBatch(String threadPrefix, int tasks, int delayMs) throws Exception {
        long startedAt = System.nanoTime();
        var factory = Thread.ofVirtual().name(threadPrefix, 0).factory();
        try (var executor = Executors.newThreadPerTaskExecutor(factory)) {
            var futures = new ArrayList<Future<Void>>(tasks);
            for (int i = 0; i < tasks; i++) {
                // A cada tarea le corresponde un monitor distinto para evitar la contención.
                Object lock = new Object();
                futures.add(executor.submit(() -> {
                    if (threadPrefix.equals(MONITOR)) {
                        synchronized (lock) {
                            Thread.sleep(delayMs);
                        }
                    } else {
                        Thread.sleep(delayMs);
                    }
                    return null;
                }));
            }
            for (var future : futures) {
                future.get();
            }
        }
        return (System.nanoTime() - startedAt) / 1_000_000.0;
    }
}
