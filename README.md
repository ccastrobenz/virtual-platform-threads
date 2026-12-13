# PoC de concurrencia e I/O simulado en Java

Un cliente de consola lanza en ráfaga 5.000 llamadas con una espera bloqueante de 30 ms (`Thread.sleep`). Cada estrategia recibe la misma carga. La simulación permite observar el efecto de las esperas y las colas sin depender de una API, una base de datos o la red.

| Modo | Ejecución |
| --- | --- |
| `pool` | `ThreadPoolExecutor` con un número fijo de hilos de plataforma y una cola compartida. Recoge los resultados con `Future.get()`. |
| `future` | `CompletableFuture.runAsync` y `allOf` sobre un pool con la misma configuración. Cada espera sigue ocupando un hilo del pool. |
| `virtual` | `Executors.newVirtualThreadPerTaskExecutor()` ejecuta cada llamada en su propio hilo virtual. |
| `structured` | `StructuredTaskScope.open()` ejecuta cada subtarea en un hilo virtual. `join()` reúne las subtareas y propaga el fallo de cualquiera a través del scope. |

## Ejecutar el benchmark

Se requiere **JDK 25**. `StructuredTaskScope` es una API *preview* en esta versión y exige `--enable-preview` al compilar y ejecutar. La PoC usa únicamente el JDK. [Documentación de `StructuredTaskScope` en JDK 25](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/util/concurrent/StructuredTaskScope.html)

```bash
mkdir -p out
javac --release 25 --enable-preview -d out src/main/java/poc/concurrency/*.java
java --enable-preview -Xms128m -Xmx128m -cp out poc.concurrency.Benchmark
```

La siguiente ejecución mide dos rondas y guarda una grabación de Java Flight Recorder (JFR). Los argumentos posicionales son modo, llamadas por lote, latencia en milisegundos, tamaño del pool, rondas y archivo JFR opcional.

```bash
java --enable-preview -Xms128m -Xmx128m -cp out poc.concurrency.Benchmark \
  all 5000 30 64 2 out/benchmark.jfr
jfr print --events poc.concurrency.Batch out/benchmark.jfr
jfr summary out/benchmark.jfr
```

`poc.concurrency.Batch` guarda un evento por lote medido. El perfil JFR también permite inspeccionar GC y asignaciones. Para comparar estrategias en JVM independientes, ejecuta el siguiente comando desde la raíz del proyecto.

```bash
for mode in pool future virtual structured; do
  java --enable-preview -Xms128m -Xmx128m -cp out poc.concurrency.Benchmark \
    "$mode" 5000 30 64 3 "out/$mode.jfr"
done
```

### Leer las métricas

- **Llamadas/s** divide las llamadas completadas por el tiempo desde el inicio del lote hasta el cierre del executor o scope. Cada estrategia hace un calentamiento de hasta 500 llamadas antes de medir.
- **p95** mide, para cada llamada, el tiempo desde el inicio de la ráfaga hasta que termina su espera. Incluye su tiempo de envío, cola y planificación.
- **Pico activas** cuenta el máximo de operaciones iniciadas que aún no han salido de la tarea. Con 64 hilos de plataforma y esperas de 30 ms, el pool tiene una capacidad aproximada de 2.100 llamadas/s en este escenario.
- **Heap inicial y pico** miden el heap usado de toda la JVM con `MemoryMXBean`, con muestreo cada 5 ms y una lectura al terminar. El pico observado depende del GC y del intervalo de muestreo. El heap excluye la memoria nativa de los hilos de plataforma y la JVM. Si el perfil registra `jdk.ResidentSetSize`, puedes consultar sus muestras con `jfr print --events jdk.ResidentSetSize out/benchmark.jfr`. Para obtener el RSS máximo por proceso en Linux, ejecuta cada modo por separado con `/usr/bin/time -v`.

Con `all`, los modos comparten JVM y se ejecutan en un orden fijo. Las cifras sirven para comparar este escenario y pueden variar con el equipo, el calentamiento, el GC y la grabación. En esta simulación, la dependencia admite todas las esperas en paralelo. Con una base de datos o API real, el pool de conexiones, los límites de cuota y la latencia de la dependencia también determinan el rendimiento.

## Comparar los cinco modos con HTTP real

El servidor escucha en `127.0.0.1` y atiende `/call` por HTTP/1.1 en una JVM aparte. La latencia y la capacidad del servidor se configuran de forma independiente del límite de solicitudes en vuelo del cliente. Los cuatro modos originales usan `HttpClient.send`. El quinto, `async`, usa `HttpClient.sendAsync`, con el mismo límite y formato de respuesta. Cada proceso cliente reutiliza un solo `HttpClient` y calienta hasta un lote del tamaño de su límite antes de medir. [Documentación de `HttpClient` en JDK 25](https://docs.oracle.com/en/java/javase/25/docs/api/java.net.http/java/net/http/HttpClient.html)

Compila con el JDK 25 como en el benchmark original y deja el servidor en ejecución en una terminal. Los argumentos son puerto, latencia en milisegundos, capacidad de servicio y, opcionalmente, cada cuántas llamadas responder con HTTP 503. La capacidad es el número máximo de llamadas a `/call` que ejecutan la espera del servidor en paralelo.

```bash
java -Xms128m -Xmx128m -cp out poc.concurrency.LatencyServer 8080 30 64
```

En otra terminal, ejecuta una ráfaga de 5.000 solicitudes para cada modo y límite. Cada fila del CSV corresponde a una JVM cliente nueva.

```bash
(
  set -e
  first=1
  for limit in 64 512; do
    for mode in pool future virtual structured async; do
      row=$(java --enable-preview -Xms128m -Xmx128m -cp out \
        poc.concurrency.HttpBenchmark "$mode" 8080 "$limit" burst 5000)
      if [ "$first" -eq 1 ]; then
        printf '%s\n' "$row"
        first=0
      else
        printf '%s\n' "$row" | tail -n 1
      fi
    done
  done
) > out/http-matrix.csv
```

Puedes repetir la matriz con una capacidad mayor del servidor para ver cómo cambia el resultado. Para medir carga sostenida, `rate` recibe las solicitudes programadas por segundo y la duración en segundos. Este ejemplo prueba dos tasas durante 30 segundos. Cambia `async` por cualquiera de los otros modos para repetir el escenario.

```bash
for rps in 1000 3000; do
  java --enable-preview -Xms128m -Xmx128m -cp out \
    poc.concurrency.HttpBenchmark async 8080 64 rate "$rps" 30 > "out/http-rate-$rps.csv"
done
```

- **`offered`, `completed` y `completed_in_window`** separan las llegadas programadas, los resultados HTTP tras drenar las pendientes y los resultados que llegaron dentro de la ventana de carga. Los resultados incluyen los errores HTTP, de transporte y por timeout.
- **`goodput_rps`** mide respuestas HTTP 2xx por segundo dentro de la ventana. El CSV distingue HTTP no 2xx, timeouts y otros errores de I/O. Puedes agregar un timeout en milisegundos al final del comando. El valor por defecto es 3.000 ms y rige desde el envío HTTP. Para comprobar el conteo de HTTP 503, inicia el servidor con un cuarto argumento como `10`.
- **`p50_ms`, `p95_ms` y `p99_ms`** miden la latencia desde la llegada programada hasta el resultado, incluidos errores. En `burst`, todas las llegadas se programan para el inicio. En `rate`, se espacian a intervalos regulares. La latencia incluye la espera por un cupo del cliente y la cola del servidor.
- **`peak_in_flight` y `rss_peak_kib`** registran el pico de cupos ocupados y, en Linux, el máximo RSS del proceso cliente hasta la lectura del CSV, incluido el calentamiento. Fuera de Linux se deja el campo RSS vacío.

### Comparar políticas de cola bajo saturación

En `rate`, las llegadas se acumulan por defecto hasta obtener un cupo. `--queue N` limita a `N` las solicitudes pendientes por un cupo. El cliente atiende las pendientes por orden de llegada y rechaza las nuevas cuando se llenan los cupos y la cola. Con `--queue 0`, cada llegada requiere un cupo inmediato. La opción funciona con los cinco modos.

Con el servidor de 30 ms y capacidad 64 descrito arriba, compara las tres políticas a 3.000 llegadas/s durante cinco segundos.

```bash
java --enable-preview -Xms128m -Xmx128m -cp out \
  poc.concurrency.HttpBenchmark async 8080 64 rate 3000 5 > out/http-queue-default.csv
java --enable-preview -Xms128m -Xmx128m -cp out \
  poc.concurrency.HttpBenchmark async 8080 64 rate 3000 5 --queue 128 > out/http-queue-128.csv
java --enable-preview -Xms128m -Xmx128m -cp out \
  poc.concurrency.HttpBenchmark async 8080 64 rate 3000 5 --queue 0 > out/http-queue-0.csv
```

El CSV añade `queue_limit`, `peak_queued` y `rejected`. Con la política por defecto, los dos campos de cola quedan vacíos. Con cualquiera de las políticas, `offered = completed + rejected`. Los percentiles solo incluyen solicitudes admitidas, así que conviene leer el p95 junto con `rejected` y `goodput_rps`. El límite acota la cola de espera del cliente. El benchmark conserva un registro por llegada para calcular los percentiles y mantiene el mismo límite de solicitudes en vuelo.

### Cancelar un pedido con tres llamadas HTTP

Con el mismo servidor, el cliente de ejemplo consulta detalles, precio e inventario dentro de un `StructuredTaskScope`. `failure` fuerza un HTTP 503 del servicio de precios. `deadline` impone un plazo total de 750 ms mientras inventario tarda 2.000 ms. Ejecuta cada escenario por separado y espera que termine el trabajo remoto antes de repetirlo.

```bash
java --enable-preview -cp out poc.concurrency.HttpCancellation 8080 failure
java --enable-preview -cp out poc.concurrency.HttpCancellation 8080 deadline
```

La demo imprime cuánto tardó en cerrarse el scope, confirma si la llamada de inventario fue interrumpida en el cliente y consulta cuántas llamadas de inventario siguen ejecutándose en el servidor. La interrupción cancela la espera local. Para detener trabajo que el servidor ya empezó, la aplicación remota tendría que cooperar. [Documentación de `HttpClient`](https://docs.oracle.com/en/java/javase/25/docs/api/java.net.http/java/net/http/HttpClient.html)

## Comprobar la cancelación estructurada

```bash
java --enable-preview -cp out poc.concurrency.Benchmark structured-failure
```

Una subtarea espera mientras otra falla. La demo comprueba que `join()` propaga la causa y que el scope interrumpe la subtarea hermana antes de terminar el cierre. La cancelación depende de que la subtarea coopere con la interrupción. [Documentación de `StructuredTaskScope`](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/util/concurrent/StructuredTaskScope.html)

## Reproducir el pinning con JFR

El pinning ocurre cuando un hilo virtual bloqueado sigue ligado al hilo de plataforma que lo ejecuta. Esta demo compara 32 esperas de 50 ms con y sin `synchronized`, con cuatro hilos portadores. Cada tarea tiene su propio monitor, así que la contención por un lock compartido queda fuera del experimento. [Guía de hilos virtuales de JDK 25](https://docs.oracle.com/en/java/javase/25/core/virtual-threads.html)

```bash
mkdir -p out
# Apunta JDK21_HOME a una instalación de JDK 21.
"$JDK21_HOME/bin/java" -Djdk.virtualThreadScheduler.parallelism=4 \
  -Djdk.virtualThreadScheduler.maxPoolSize=4 \
  src/main/java/poc/concurrency/PinningDemo.java out/pinning-21.jfr

# Con java del JDK 25 en PATH.
java -Djdk.virtualThreadScheduler.parallelism=4 \
  -Djdk.virtualThreadScheduler.maxPoolSize=4 \
  src/main/java/poc/concurrency/PinningDemo.java out/pinning-25.jfr

jfr print --events jdk.VirtualThreadPinned --stack-depth 16 out/pinning-21.jfr
```

En la verificación local, el lote con monitor tardó unos 403 ms y registró 32 eventos en JDK 21. En JDK 25 tardó unos 51 ms y registró cero eventos. Desde JDK 24, JEP 491 permite liberar el portador durante las esperas dentro de `synchronized`. El pinning todavía puede ocurrir si código nativo invoca Java y este acaba bloqueándose. [JEP 491](https://openjdk.org/jeps/491), [guía de JFR e hilos virtuales](https://docs.oracle.com/en/java/javase/25/core/virtual-threads.html)

## Cuándo usar cada opción

- **Hilos virtuales** cuando hay muchas tareas independientes que pasan gran parte del tiempo esperando I/O bloqueante, como llamadas con JDBC o clientes HTTP síncronos. Limita el acceso a la dependencia con su pool de conexiones o un semáforo si su capacidad es menor que la concurrencia de la aplicación. [Guía de hilos virtuales](https://docs.oracle.com/en/java/javase/25/core/virtual-threads.html)
- **Structured Concurrency** cuando varias llamadas pertenecen a una misma operación y comparten su ciclo de vida, especialmente si un fallo debe cancelar el trabajo hermano. En JDK 25 su API sigue en *preview*. [Documentación de `StructuredTaskScope`](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/util/concurrent/StructuredTaskScope.html)
- **`CompletableFuture`** cuando interesa componer resultados o encadenar etapas de APIs que exponen futuros. Para trabajo que consume CPU, un pool acotado a la capacidad del equipo permite controlar el paralelismo. [Documentación de `CompletableFuture`](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/util/concurrent/CompletableFuture.html), [guía de hilos virtuales](https://docs.oracle.com/en/java/javase/25/core/virtual-threads.html)
