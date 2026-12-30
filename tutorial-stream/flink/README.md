# Flink streaming engine — bridge job

`MfStreamBridgeJob.java` is the Flink-engine adapter the MobilityAPI `flinkEngine`
spawns. It is a continuous Flink DataStream that reads one float and its event time
per line from stdin, applies a lifted MEOS operation through MobilityFlink's
`MeosStatelessMap` wiring (which initialises MEOS per task thread), and writes the
transformed float and the watermark of the stream per line to stdout. Arguments:
`<op> [arg]`. With the operation `positions` it answers the positions of moving
features instead, each built as a temporal point of MEOS.

The MobilityAPI tier holds no MEOS: the `flinkEngine` (pure Go) pipes the source
instants through this job, where MEOS runs as a JMEOS UDF — the streaming
analogue of the request-response tier issuing a named function to a database
backend.

## Build the classpath

The job compiles and runs against MobilityFlink's wirings, the JMEOS jar, and the
Flink runtime, all three from a [MobilityFlink](https://github.com/MobilityDB/MobilityFlink)
built as its README states, which installs the JMEOS jar and leaves the MEOS
library in `.meos-chain/prefix/lib`:

```
MF=/path/to/MobilityFlink
CP="$MF/binding/target/classes:$(cd $MF && mvn -o -q -pl binding dependency:build-classpath -Dmdep.outputFile=/dev/stdout)"
javac -cp "$CP" -d . MfStreamBridgeJob.java
```

## Wire it into the tier

Select the Flink engine and point it at the job. MEOS runs inside the job, so the
tier itself is the default (cgo-free) build:

```
OPENS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
       --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED \
       --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
       --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED"

MFAPI_STREAM_ENGINE=flink \
MFAPI_FLINK_CMD="java $OPENS -cp $CP:. MfStreamBridgeJob" \
MFAPI_FLINK_LIBPATH=/path/to/libmeos-dir \
MFAPI_DSN=<dsn> ./mfapi
```

A `POST …/queries` then runs the continuous transform on Flink and delivers the
result over the same Server-Sent Events stream as the in-process engine. The
`--add-opens` flags are Flink's requirement on Java 17+.

## Engine contract

The `flinkEngine` and the job communicate by a line protocol, in order (the job runs
at parallelism 1):

| line | content |
|---|---|
| in | `<value> <event time>` |
| out | `<transformed value> <watermark>` |

For the operation `positions`, which a query over `.../tgsequence/queries` runs, a
record is the position of a feature and its answer that position as MF-JSON:

| line | content |
|---|---|
| in | `<feature> <longitude> <latitude> [<height>] <event time>` |
| out | `<feature> <MF-JSON of the temporal point> <watermark>` |

An event time counts microseconds since 1970. The job gives the stream a watermark
after each record, the greatest event time read, and writes a value once the
watermark reaches it; a record that arrives late is written at once and moves no
watermark. The tier pairs each output with its source instant's timestamp. As a
watermark never moves back, the tier adds to the times of a replay that starts
again what places them after those of the passes before, and takes it off the
watermark the job answers (`stream_watermark.go`).

`go test -tags bridgejob -run TestBridgeJobAnswers .`, with `MFAPI_FLINK_CMD`,
`MFAPI_KAFKA_CMD` and `MFAPI_NEBULA_CMD` set, checks that the three jobs answer the values
and the watermarks of the in-process engine, and the positions the service streams; it skips a job whose command is not set.

Any engine that honours this contract (a Kafka Streams or Spark Structured
Streaming job) plugs in through `MFAPI_FLINK_CMD` without a tier change.
