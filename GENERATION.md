# MobilityAPI generation

MobilityAPI is a projection of the MEOS-API catalog (`meos-idl.json`), derived from MobilityDB
master: what the tier knows of MEOS is generated from the catalog rather than kept by hand. This
document states the rule every MobilityDB binding follows, as MobilityDB's
[`doc/contributing/generation/BINDINGS.md`](https://github.com/MobilityDB/MobilityDB/blob/master/doc/contributing/generation/BINDINGS.md)
writes it, and how MobilityAPI meets each part of it.

## The generator

`tools/codegen` writes two files from the catalog, both committed:

- `catalog_gen.go` holds the tables the tier reads MEOS from:
  - `temporalTypes`, the MEOS temporal types: each with its base type, its bounding box, the token
    `asMFJSON` writes for it, whether it is spatial, whether it is a number, whether MEOS
    interpolates it linearly, the static spatial types MobilityDB relates its values to by
    `eIntersects` (`Regions`), and the functions of `featureFunctions` MobilityDB declares over it
    (`Funcs`), all read from the catalog's type registry and SQL signatures. A type MEOS writes no
    MF-JSON for has an empty token, which keeps `tdouble2`, `tdouble3` and `tdouble4`, the types of
    temporal aggregation, off every surface.
  - `boxFunctions`: for each bounding box type, the functions of `featureFunctions` MobilityDB
    declares over it.
  - `mathOps`: the MEOS functions that take a temporal number and answer one, each with its SQL name,
    its C symbol and the C type of its one further parameter. A function is one when its Doxygen
    group is `meos_temporal_math` or `meos_temporal_transf`, its category is `transformation`, it
    takes and answers a `Temporal`, its class admits a `tfloat`, and it takes at most one further
    parameter, not itself temporal.
  - `rasterTypes`: the types a raster collection holds, `raster` and `raquet`, each the SQL type of a
    struct of the family `RASTER`, with the SQL functions MobilityDB declares over it, counted by the
    rule of MobilityDB's `tools/raster_matrix.py`.
- `mathops_meos_gen.go`, behind the `meos` build tag: the cgo call of each operation of `mathOps`, so
  a MEOS rename is a compile error rather than a wrong call. `argConversions` fills a `double`, an
  `int` and a `bool` from the one value a query carries; `argUnfillable` states the types one value
  cannot fill, an interval and an interpolation, whose 3 operations get no call. A type in neither
  stops the generator, naming the function that takes it.

`tools/refresh-from-master.sh` derives the catalog from MobilityDB master through MEOS-API's
`refresh-binding.sh`, stages it at `tools/codegen/meos-idl.json` (`CATALOG_DEST` in
`tools/refresh.conf`, git-ignored) and regenerates both files; `-catalog` names another catalog:

```bash
go run ./tools/codegen -o catalog_gen.go -o-meos mathops_meos_gen.go
```

## The rule, part by part

1. **A binding binds every catalog function of an enabled family.** MobilityAPI departs from this
   part: it is a service over MobilityDB, and reaches the functions its tables select by their own
   metadata, the 21 operations of `mathOps`, the functions MobilityDB declares over each of the 23
   temporal types, and those of the family `RASTER` over its 2 raster types. No list of headers is
   kept and no build option drops a family: a type or an operation MEOS adds reaches the tables with
   the next catalog.
2. **A binding has two layers.** The tier's low layer is cgo, behind the `meos` build tag: the
   generated `mathops_meos_gen.go`, and the stream engine (`stream_engine_meos.go`,
   `stream_geometry_meos.go`), which calls 42 MEOS functions. Its user-facing layer is the endpoints of
   OGC API – Moving Features, which call the SQL functions of the engine behind the tier, MobilityDB,
   or MobilityDuck and MobilitySpark under the `duckdb` and `spark` build tags, by the SQL names the
   catalog states. Every function either layer calls is of the public API; none is of the
   `meos_internal` group.
3. **A function is declared from its catalog signature.** MobilityAPI departs from this part. cgo
   takes the prototype of each MEOS function it calls from the headers the preambles include,
   through `pkg-config: meos`: `meos.h`, and in `stream_geometry_meos.go` also `meos_geo.h`,
   `meos_cbuffer.h` and `meos_rgeo.h`.
4. **A binding generates from the catalog of the MEOS it builds against.** `.github/workflows/go.yml`
   derives the catalog through MEOS-API's `provision-meos` action at `MOBILITYDB_REF`, master or the
   commit a dispatch names, regenerates both files and fails when they differ from the committed
   ones. Its test job builds libmeos from the same commit through the same action
   (`build-libmeos: "true"`) and runs `go test -tags meos` against it.
   `.github/workflows/meos-surface-refresh.yml` regenerates both files on its schedule through
   MEOS-API's refresh action, by `GEN_CMD` and `GEN_PATHS` in `tools/refresh.conf`.
5. **A binding's object layer is generated from the catalog's object model.** A service has no
   object layer: the catalog's object model does not apply to MobilityAPI, whose user-facing layer is
   the endpoints of part 2.

## What is written by hand

What MEOS does not state is kept beside the code that uses it, and tests hold it to the generated
tables:

- `featureFunctions` in `tools/codegen`, the SQL functions the tier applies to a feature's temporal
  geometry; `trip_functions_test.go` holds it to the functions the tier's SQL calls.
- `liftedOps` in `stream.go`, the operations of `mathOps` that are pointwise, by SQL name. The
  catalog places `derivative` and `trend` in the group and category of `sin` and `abs`, since all
  four transform a temporal number's values, but only the first two walk segments, and a stream
  record is one instant. `catalog_test.go` checks every entry against `mathOps`: the name is one the
  catalog states, it names exactly one function, and the query supplies the further parameter
  exactly when the catalog gives it as a double.
- `ogcScalar` in `main.go`, the OGC temporal-property token Part 1 defines for a base type, and the
  interpolation the tier assumes when a request body names none. It is keyed by base type, five
  bases for the four tokens (`int4` and `int8` both answer `TInteger`), so every temporal type MEOS
  builds over one of them is carried. `tPropAlias`
  holds the further spellings a client may send for a type. `catalog_test.go` asserts that every
  non-spatial type MEOS writes MF-JSON for, over a base the standard names, resolves through
  `tPropType` with the MEOS type and the token `temporalTypes` carries, that no spatial type
  resolves, since a spatial value is a moving feature's geometry, and that the store's value columns
  are one per scalar type.
- The stream engine, `stream_engine_meos.go` and `stream_geometry_meos.go`.

## What is open

- Rule 3: a cgo preamble includes a header only for the types it defines, and declares the
  prototype it calls from the catalog signature.
