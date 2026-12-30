# Nebula streaming engine — bridge job

`MfStreamNebulaBridgeJob.py` is the Nebula-engine adapter the MobilityAPI
`nebulaEngine` spawns. It runs one continuous query of
[MobilityNebula](https://github.com/MobilityDB/MobilityNebula) that reads one float
and its event time per line, applies a lifted MEOS operation, and writes the
transformed float and the watermark per line to stdout. Arguments:
`<path of nes-repl-embedded> <op> [arg]`.

MobilityNebula declares the MEOS functions in its SQL, so the operation is a call of
its query. For `mul 2` the job submits:

```sql
SELECT asText(tMul(tfloat(v, UINT64(946684800000)), FLOAT64(2.0))) AS v, at
FROM records INTO results;
```

With the operation `positions` it answers the positions of moving features instead:

```sql
SELECT id, at, asMFJSON(tgeompoint(geometryFromHexEWKB(p), UINT64(946684800000))) AS placed
FROM records INTO results;
```

`records` is a TCP source that the job hands its stdin to, and `results` a print
sink. The MobilityAPI tier holds no MEOS: the `nebulaEngine` (pure Go) pipes the
source instants through this job — the streaming analogue of the request-response
tier issuing a named function to a database backend.

## Build the runtime

The job runs `nes-repl-embedded`, the REPL of MobilityNebula with the engine inside,
so it needs no cluster. Build it as the README of MobilityNebula states:

```
cmake --build build --target nes-repl-embedded
```

The job itself is Python 3 and needs no package.

## Wire it into the tier

Select the Nebula engine and point it at the job. MEOS runs inside Nebula, so the
tier itself is the default (cgo-free) build:

```
MFAPI_STREAM_ENGINE=nebula \
MFAPI_NEBULA_CMD="python3 MfStreamNebulaBridgeJob.py /path/to/nes-repl-embedded" \
MFAPI_NEBULA_LIBPATH=/path/to/libmeos-dir \
MFAPI_DSN=<dsn> ./mfapi
```

A `POST …/queries` then runs the continuous transform on Nebula and delivers the
result over the same Server-Sent Events stream as the other engines.

## Engine contract

The `nebulaEngine` and the job communicate by the same line protocol as the Flink
engine: a value and its event time in, the transformed value and the watermark out,
in order (the query runs on one worker thread). The watermark is the greatest event
time read, as the watermark Nebula gives a stream in event time. Nebula writes a
float with six decimals, so the query writes the result with `asText`, which keeps
fifteen. A value MEOS refuses, such as the logarithm of zero, ends the query; the
job then writes the error of Nebula to stderr and ends with the status 1.

The operation `positions` reads and answers the lines the
[Flink job](../flink/README.md#engine-contract) states. The time of Nebula is an unsigned
number of milliseconds, which holds neither a time before 1970 nor a microsecond, so the
point of each position is at a fixed time, as the float of a transform is; the tier takes
the time from its own record.
