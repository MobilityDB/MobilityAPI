# MobilityAPI — MF Stream tutorial (continuous queries)

`tutorial.ipynb` walks through the streaming half of MobilityAPI: the
continuous-query endpoints of the Stream proposal for OGC API – Moving Features
(titled "Part 4: Stream Extension"; OGC holds no draft of it, so they are
MobilityAPI extensions), served by the same Go tier over MobilityDB/MEOS. A
continuous query applies a **lifted** scalar operation (`ln`, `exp`, `×`, `+`, …)
to a streaming `tfloat` and delivers the transformed instants over Server-Sent
Events — the streaming counterpart of applying a float operation to a scalar.

The notebook is plain HTTP + SSE, so it is **engine-agnostic**: it runs on the
in-process `meos-local` engine, and the same notebook drives the Flink, Kafka
Streams, Nebula, and Spark Structured Streaming engines once selected. Those plug into
the `StreamEngine` seam exactly as PostgreSQL, DuckDB, and Spark plug into the
request–response `Backend` seam.

## Selecting the engine

The engine is chosen where the tier starts, not in the notebook:

- default — the in-process `meos-local` engine (`-tags meos`, libmeos linked).
- `MFAPI_STREAM_ENGINE=flink` — run each continuous query as a Flink DataStream
  job; the tier itself needs no MEOS. See [`flink/README.md`](flink/README.md) for
  the bridge job and its configuration (`MFAPI_FLINK_CMD`, `MFAPI_FLINK_LIBPATH`).

The Kafka Streams engine (`MFAPI_STREAM_ENGINE=kafka`) plugs into the same seam
through the same line-protocol contract; see [`kafka/README.md`](kafka/README.md)
for its bridge job and configuration (`MFAPI_KAFKA_CMD`, `MFAPI_KAFKA_LIBPATH`). So
does the Nebula engine (`MFAPI_STREAM_ENGINE=nebula`); see
[`nebula/README.md`](nebula/README.md) (`MFAPI_NEBULA_CMD`, `MFAPI_NEBULA_LIBPATH`). A
Spark Structured Streaming engine plugs in the same way.

`MFAPI_STREAM_ENGINE` sets the tier's default engine; a single running tier can
also switch engines per query — a query may carry `"engine": "flink" | "kafka" |
"nebula" | "meos-local"` in its `POST …/queries` body to run on that engine regardless of the
default (empty uses the default). The query's response reports the engine that
served it in its `engine` field, so the tutorial can drive Flink, Kafka, Nebula and the
in-process engine live in one tier (each named cluster engine still requires its
`MFAPI_<RUNTIME>_CMD`, and fails loudly if unset).

## Prerequisites

- The Go tier built **with the streaming engine** and reachable on
  `http://localhost:8088`:

  ```
  CGO_ENABLED=1 go build -tags meos -o mfapi .
  MFAPI_DSN=<dsn> LD_LIBRARY_PATH=/usr/local/lib ./mfapi
  ```

  The build reads MEOS's own `meos.pc`, so a libmeos installed somewhere other
  than `/usr/local` is named once, by pointing `PKG_CONFIG_PATH` at the
  prefix's `lib/pkgconfig` and `LD_LIBRARY_PATH` at its `lib`.

  The default (cgo-free) build serves every other endpoint but reports the
  streaming engine as not built (`501`). Point the notebook at another host with
  the `MFAPI_HOST` environment variable.

- A Jupyter kernel. The first cell installs `requests`.

The notebook is self-contained: it creates its own `stream_demo` collection, one
moving feature, and a `speed` temporal float, then registers and streams a
continuous transform. No external dataset is required.

## Endpoints exercised

| Method | Path | Meaning |
|---|---|---|
| `POST` | `…/tproperties/{name}/queries` | register a continuous transform (`operation`) or a windowed aggregate (`aggregation` + `window`) |
| `GET` | `…/tproperties/{name}/queries` | list registered queries |
| `GET` | `…/tproperties/{name}/queries/{queryId}` | query status (`cquery` link object) |
| `GET` | `…/tproperties/{name}/queries/{queryId}/stream` | result stream (Server-Sent Events) |
| `DELETE` | `…/tproperties/{name}/queries/{queryId}` | stop the query |
| `POST` | `…/tproperties/{name}/ingest` | push a live record (`{datetime, value}`) to the live queries on the property |
| `POST` | `…/tgsequence/queries` | register a position (geometry) query |
| `GET` | `…/tgsequence/queries/{queryId}/stream` | the moving feature's positions (SSE) |

A query registered with `"live": true` runs over the pushed stream instead of a
replay of stored values: a producer `POST`s records to `…/ingest` and every live
query on the property processes them in real time — the broker-agnostic form of
the EDR Pub/Sub source (a Kafka/MQTT binding feeds the same hub).

Each event has a member `watermark`, the greatest time among the records the query
has read: every record of an earlier time has been read, save one that arrives
late. On records in time order it is the time of the event's own record, and for a
window that of the record that closes it. A replay that starts again starts its
watermark again. The watermark is the same on each engine: the Flink and Kafka
Streams jobs answer it with each value.

The geometry query streams the moving feature's position as `{datetime,
coordinates, sequence, watermark}` events — the feed an animated map consumes; that of
a collection (`/collections/{cid}/tgsequence/queries`) streams those of all its features,
each with the `id` of its feature. Both run on Flink, Kafka Streams or Nebula as a
property query does, selected by the same `engine` or `MFAPI_STREAM_ENGINE`: the job
builds each position as a temporal point of MEOS, and the events are the same on each
engine, so a map reads one stream whatever the engine. Without one of the three the tier
streams the positions itself, which needs no MEOS. The animated maps of
this tutorial are the pages of
[MobilityDeck's `stream/map`](https://github.com/MobilityDB/MobilityDeck/tree/main/stream/map):
a browser subscribes to the SSE stream, and
[MEOS.js](https://github.com/MobilityDB/MEOS.js) computes the position of each
moving feature at the clock between the streamed vertices, drawn by DeckGL over a
MapLibre basemap. A property query (speed → knots, or a windowed aggregate)
overlays the live value.
