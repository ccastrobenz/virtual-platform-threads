package poc.concurrency;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.atomic.AtomicBoolean;

public final class HttpCancellation {
    public static void main(String[] args) throws Exception {
        if (args.length != 2 || (!args[1].equals("failure") && !args[1].equals("deadline"))) {
            System.err.println("Uso: HttpCancellation PUERTO failure|deadline");
            System.exit(2);
            return;
        }
        int port = Integer.parseInt(args[0]);
        boolean simulateFailure = args[1].equals("failure");
        Duration deadline = simulateFailure ? Duration.ofSeconds(5) : Duration.ofMillis(750);
        var stockInterrupted = new AtomicBoolean();
        try (var client = HttpBenchmark.newClient()) {
            read(client, port, "/health");
            long start = System.nanoTime();
            String result;
            try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.awaitAllSuccessfulOrThrow(),
                    config -> config.withTimeout(deadline))) {
                scope.fork(() -> {
                    try {
                        return read(client, port, "/order/stock");
                    } catch (InterruptedException interrupted) {
                        stockInterrupted.set(true);
                        throw interrupted;
                    }
                });
                scope.fork(() -> read(client, port, "/order/details"));
                scope.fork(() -> {
                    if (simulateFailure) {
                        while (remoteActive(client, port) == 0) {
                            Thread.sleep(10);
                        }
                    }
                    return read(client, port, simulateFailure ? "/order/price?fail" : "/order/price");
                });
                scope.join();
                throw new AssertionError("La operación debía fallar o vencer");
            } catch (StructuredTaskScope.FailedException failure) {
                if (!simulateFailure || !(failure.getCause() instanceof PriceUnavailable)) {
                    throw failure;
                }
                result = failure.getCause().getMessage();
            } catch (StructuredTaskScope.TimeoutException timeout) {
                if (simulateFailure) {
                    throw timeout;
                }
                result = "plazo total agotado";
            }

            double elapsedMs = (System.nanoTime() - start) / 1_000_000.0;
            System.out.printf(Locale.ROOT, "Pedido cancelado en %.1f ms (%s)%n", elapsedMs, result);
            System.out.println("Llamada de inventario interrumpida en el cliente = " + stockInterrupted.get());
            System.out.println("Llamadas de inventario todavía activas en el servidor = " + remoteActive(client, port));
            if (!stockInterrupted.get()) {
                throw new AssertionError("La llamada de inventario debía interrumpirse");
            }
        }
    }

    private static int remoteActive(HttpClient client, int port) throws IOException, InterruptedException {
        return Integer.parseInt(read(client, port, "/order/active"));
    }

    private static String read(HttpClient client, int port, String path) throws IOException, InterruptedException {
        var response = client.send(HttpBenchmark.request(port, path, 4_000), HttpResponse.BodyHandlers.ofString());
        if (path.equals("/order/price?fail") && response.statusCode() == 503) {
            throw new PriceUnavailable();
        }
        if (response.statusCode() != 200) {
            throw new IOException(path + " devolvió HTTP " + response.statusCode());
        }
        return response.body();
    }

    private static final class PriceUnavailable extends IOException {
        private static final long serialVersionUID = 1L;

        PriceUnavailable() {
            super("servicio de precios devolvió HTTP 503");
        }
    }
}
