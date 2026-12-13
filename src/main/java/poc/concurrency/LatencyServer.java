package poc.concurrency;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public final class LatencyServer {
    public static void main(String[] args) throws IOException {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: LatencyServer PUERTO LATENCIA_MS CAPACIDAD [ERROR_CADA_N]");
            System.exit(2);
            return;
        }
        int port = Integer.parseInt(args[0]);
        int delayMs = Integer.parseInt(args[1]);
        int capacity = Integer.parseInt(args[2]);
        int failEvery = args.length == 4 ? Integer.parseInt(args[3]) : 0;
        if (delayMs < 1 || capacity < 1 || failEvery < 0) {
            throw new IllegalArgumentException("LATENCIA_MS y CAPACIDAD deben ser positivos y ERROR_CADA_N puede ser cero");
        }

        var serviceSlots = new Semaphore(capacity, true);
        var slowCalls = new AtomicInteger();
        var callNumber = new AtomicLong();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 1024);
        var workers = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(workers);
        server.createContext("/health", exchange -> respond(exchange, 200, "ok"));
        server.createContext("/call", exchange -> {
            boolean fail = failEvery > 0 && callNumber.incrementAndGet() % failEvery == 0;
            serveCall(exchange, serviceSlots, delayMs, fail);
        });
        server.createContext("/order/details", exchange -> respond(exchange, 200, "details"));
        server.createContext("/order/price", LatencyServer::serveFailure);
        server.createContext("/order/stock", exchange -> serveSlowCall(exchange, slowCalls));
        server.createContext("/order/active", exchange -> respond(exchange, 200, slowCalls.toString()));

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(0);
            workers.shutdownNow();
        }));
        server.start();
        System.out.printf("http://127.0.0.1:%d | latencia %d ms | capacidad %d%n",
                server.getAddress().getPort(), delayMs, capacity);
    }

    private static void serveCall(HttpExchange exchange, Semaphore slots, int delayMs, boolean fail) throws IOException {
        try (exchange) {
            slots.acquire();
            try {
                Thread.sleep(delayMs);
                writeResponse(exchange, fail ? 503 : 200, fail ? "unavailable" : "ok");
            } finally {
                slots.release();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static void serveFailure(HttpExchange exchange) throws IOException {
        boolean fail = "fail".equals(exchange.getRequestURI().getQuery());
        respond(exchange, fail ? 503 : 200, fail ? "price unavailable" : "price");
    }

    private static void serveSlowCall(HttpExchange exchange, AtomicInteger active) throws IOException {
        active.incrementAndGet();
        try (exchange) {
            Thread.sleep(2_000);
            writeResponse(exchange, 200, "stock");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            active.decrementAndGet();
        }
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        try (exchange) {
            writeResponse(exchange, status, body);
        }
    }

    private static void writeResponse(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }
}
