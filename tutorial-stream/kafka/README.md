# Kafka Streams streaming engine — bridge job

`MfStreamKafkaBridgeJob.java` is the Kafka-engine adapter the MobilityAPI
`kafkaEngine` spawns. It is a Kafka Streams topology
(`stream → mapValues(lift) → processValues(stream time) → to`) that reads one float
and its event time per line from stdin, applies a lifted MEOS operation through
JMEOS `GeneratedFunctions`, and writes the transformed float and the stream time per
line to stdout. Arguments: `<op> [arg]`. With the operation `positions` it answers the
positions of moving features instead, each built as a temporal point of MEOS.

The topology runs broker-free through `TopologyTestDriver` (in-process,
parallelism 1, ordered) — the same execution the BerlinMOD Kafka Streams parity
suite uses — so the engine needs no cluster. The MobilityAPI tier holds no MEOS:
the `kafkaEngine` (pure Go) pipes the source instants through this job, where MEOS
runs as a JMEOS UDF — the streaming analogue of the request-response tier issuing
a named function to a database backend.

## Build the classpath

The job compiles and runs against Kafka Streams (with `kafka-streams-test-utils`
for `TopologyTestDriver`) and the JMEOS jar, both from a
[MobilityKafka](https://github.com/MobilityDB/MobilityKafka) built as its README
states, which installs the JMEOS jar:

```
MK=/path/to/MobilityKafka
CP="$(cd $MK && mvn -o -q -pl binding dependency:build-classpath -Dmdep.outputFile=/dev/stdout)"
javac -cp "$CP" -d . MfStreamKafkaBridgeJob.java
```

## Wire it into the tier

Select the Kafka engine and point it at the job. MEOS runs inside the job, so the
tier itself is the default (cgo-free) build:

```
OPENS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
       --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED \
       --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
       --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED"

MFAPI_STREAM_ENGINE=kafka \
MFAPI_KAFKA_CMD="java $OPENS -cp $CP:. MfStreamKafkaBridgeJob" \
MFAPI_KAFKA_LIBPATH=/path/to/libmeos-dir \
MFAPI_DSN=<dsn> ./mfapi
```

A `POST …/queries` then runs the continuous transform on Kafka Streams and
delivers the result over the same Server-Sent Events stream as the in-process and
Flink engines. The `--add-opens` flags are the Java 17+ requirement for the JNR
FFI the JMEOS jar uses.

## Engine contract

The `kafkaEngine` and the job communicate by the same line protocol as the Flink
engine: a value and its event time in, the transformed value and the watermark out,
in order (the topology runs at parallelism 1). The watermark is the stream time of
Kafka Streams, the greatest event time read. Kafka Streams refuses a negative
timestamp, so the job counts event times from 0001-01-01. The tier pairs each output
with its source instant's timestamp. The operation `positions` reads and answers the
lines the [Flink job](../flink/README.md#engine-contract) states. The same tutorial drives the Flink and Kafka engines by
switching `MFAPI_STREAM_ENGINE`; both serve the identical lifted-operation set
(`ln, exp, log10, ceil, floor, abs, degrees, radians, sin, cos, tan, add, sub,
mul, div`) and delegate windowed aggregation to the in-process engine.
