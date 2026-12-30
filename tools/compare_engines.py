#!/usr/bin/env python3
# The same display from every engine: ask two tiers, each over its own engine and
# the same conformance fixture, the same requests, and refuse any request whose
# answers differ. bench/run_compare.sh (#row) asks two tiers the same requests for
# their load; no script of the tier compares what they answer, which this one does.
#
# WHAT COUNTS AS THE SAME. Two answers are the same when their statuses are equal
# and, for a success, their documents are equal as JSON values:
#   * a number is compared by its value, so 575000 and 575000.0 are one number,
#     the first as MobilityDB writes it and the second as DuckDB's JSON does;
#   * the timeStamp of a TemporalProperties document is the time it was written,
#     which the standard defines it to carry, so it is left out on both sides, as
#     the check of the committed samples in .github/workflows/go.yml leaves it out;
#   * an error is compared by its status alone: its description is the engine's
#     own wording of the same error (PostgreSQL's ERROR and SQLSTATE, DuckDB's
#     Invalid Input Error, Spark's FAILED_EXECUTE_UDF around the MEOS message).
#
#   python3 tools/compare_engines.py [--writes] <base A> <base B> [<outdir>]
#
# With --writes both tiers are also sent #WRITES, which create, replace, extend
# and delete a feature of the fixture, and every answer is compared the same way.
# The feature is deleted at the end, so the fixture holds what it held.
#
# Each request is one line, SAME or DIFF; the exit status is the number of DIFF
# lines, so any difference fails the step. With an outdir, the two answers to a
# differing request are written there, keys sorted, as their unified diff.

import difflib
import json
import os
import sys
import urllib.error
import urllib.request

# The requests a viewer makes of a collection of moving features: the listing,
# the features and their filters by box and by period, a feature, its temporal
# geometry with the filters a sequence takes, its temporal properties and the
# time series of the collection.
REQUESTS = [
    "/collections",
    "/collections/conformance",
    "/collections/conformance/items",
    "/collections/conformance/items?limit=1",
    "/collections/conformance/items?bbox=574500,6219500,577000,6221000",
    "/collections/conformance/items?datetime=2026-01-01T08:05:00Z/2026-01-01T08:30:00Z",
    "/collections/conformance/items?exclude-properties=geometry",
    "/collections/conformance/items/1",
    "/collections/conformance/items/1/tgsequence",
    "/collections/conformance/items/1/tgsequence?datetime=2026-01-01T08:05:00Z/2026-01-01T08:30:00Z",
    "/collections/conformance/items/1/tgsequence?leaf=2026-01-01T08:05:00Z",
    "/collections/conformance/items/1/tproperties",
    "/collections/conformance/items/1/tproperties/speed",
    "/collections/conformance/items/1/tproperties/heading",
    "/collections/conformance/items/1/tproperties/status",
    "/collections/conformance/items/1/tproperties/anchored",
    "/collections/conformance/items/2/tgsequence",
    "/collections/conformance/timeseries",
]

ITEMS = "/collections/conformance/items"


def moving_point(datetimes, coordinates):
    """A Feature whose temporal geometry is a linear MovingPoint, as #WRITES sends it."""
    return {"type": "Feature", "id": 900001, "properties": {"name": "Written"},
            "temporalGeometry": {"type": "MovingPoint", "interpolation": "Linear",
                                 "datetimes": datetimes, "coordinates": coordinates}}


def observation(id, position, t):
    """A FeatureCollection of one position, the body the bulk ingest takes."""
    return {"type": "FeatureCollection", "features": [
        {"type": "Feature", "id": id, "properties": {"t": t},
         "geometry": {"type": "Point", "coordinates": position}}]}


# The requests that write a feature, each followed by the reading of what it wrote:
# (method, path, body).
WRITES = [
    ("POST", ITEMS, moving_point(["2026-01-02T10:00:00Z", "2026-01-02T10:10:00Z"],
                                 [[575000, 6220000], [576000, 6220500]])),
    ("GET", ITEMS + "/900001", None),
    ("PUT", ITEMS + "/900001", moving_point(["2026-01-02T11:00:00Z", "2026-01-02T11:10:00Z"],
                                            [[575500, 6220100], [576500, 6220600]])),
    ("GET", ITEMS + "/900001", None),
    ("POST", ITEMS + "/900001/tgsequence",
     moving_point(["2026-01-02T12:00:00Z", "2026-01-02T12:10:00Z"],
                  [[577000, 6220700], [577500, 6220900]])["temporalGeometry"]),
    ("GET", ITEMS + "/900001/tgsequence", None),
    ("POST", "/collections/conformance/bulk",
     observation(900001, [578000, 6221000], "2026-01-02T13:00:00Z")),
    ("GET", ITEMS + "/900001/tgsequence", None),
    ("DELETE", ITEMS + "/900001", None),
    ("GET", ITEMS + "/900001", None),
    ("POST", "/collections/conformance/bulk",
     observation(900002, [578000, 6221000], "2026-01-02T13:00:00Z")),
    ("GET", ITEMS + "/900002", None),
    ("DELETE", ITEMS + "/900002", None),
    ("GET", ITEMS, None),
]


def fetch(url, method="GET", body=None):
    """(status, body) of a request, an error status included, as #row reads a status."""
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=120) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def canonical(x):
    """x with every number a float and every timeStamp left out, as the norm of the
    samples check in .github/workflows/go.yml leaves the timeStamp out."""
    if isinstance(x, dict):
        return {k: canonical(v) for k, v in x.items() if k != "timeStamp"}
    if isinstance(x, list):
        return [canonical(v) for v in x]
    if isinstance(x, (int, float)) and not isinstance(x, bool):
        return float(x)
    return x


def document(body):
    """The JSON value of a body through #canonical, or its text when it is no JSON."""
    try:
        return canonical(json.loads(body))
    except ValueError:
        return body.decode("utf-8", "replace")


def main(argv):
    """Compare the answers of two tiers to #REQUESTS and #WRITES through #fetch and #document."""
    requests = [("GET", path, None) for path in REQUESTS]
    if "--writes" in argv:
        argv = [a for a in argv if a != "--writes"]
        requests += WRITES
    if len(argv) not in (3, 4):
        sys.stderr.write("usage: compare_engines.py [--writes] <base A> <base B> [<outdir>]\n")
        return 2
    a, b = argv[1].rstrip("/"), argv[2].rstrip("/")
    out = argv[3] if len(argv) == 4 else None
    if out:
        os.makedirs(out, exist_ok=True)
    differ = 0
    for n, (method, path, body) in enumerate(requests):
        sa, ba = fetch(a + path, method, body)
        sb, bb = fetch(b + path, method, body)
        da, db = document(ba), document(bb)
        if sa == sb and (sa >= 400 or da == db):
            print(f"SAME {sa} {method} {path}")
            continue
        differ += 1
        print(f"DIFF {sa}/{sb} {method} {path}")
        if out:
            ta = json.dumps(da, sort_keys=True, indent=1).splitlines()
            tb = json.dumps(db, sort_keys=True, indent=1).splitlines()
            name = f"{n:02}" + "".join(c if c.isalnum() else "_" for c in path)
            with open(os.path.join(out, name + ".diff"), "w") as f:
                f.write("\n".join(difflib.unified_diff(ta, tb, a + path, b + path, lineterm="")))
    print(f"{len(requests) - differ} same, {differ} differ")
    return differ


if __name__ == "__main__":
    sys.exit(main(sys.argv))
