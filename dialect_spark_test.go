package main

import "testing"

func TestRewriteSparkSQL(t *testing.T) {
	in := "SELECT id, CAST(Tmin(b) AS text), Xmin(b), asMFJSON(g) FROM s"
	got := rewriteSparkSQL(in)
	want := "SELECT id, CAST(Tmin(b) AS string), Xmin(b), asMFJSON(g) FROM s"
	if got != want {
		t.Errorf("rewriteSparkSQL\n got %q\nwant %q", got, want)
	}
	// every function keeps the name the catalog states
	id := "SELECT sequenceN(trip, 1), eIntersects(trip, env), speed(trip), azimuth(trip), asMFJSON(trip), tgeompointFromMFJSON(j)"
	if rewriteSparkSQL(id) != id {
		t.Errorf("identity functions were rewritten: %q", rewriteSparkSQL(id))
	}
}

// oneNameBackend is #fakeBackend on an engine holding one function per name, as
// #sparkBackend is.
type oneNameBackend struct{ fakeBackend }

func (oneNameBackend) holdsOneFunctionPerName() {}

func TestSqlFn(t *testing.T) {
	prev := db
	defer func() { db = prev }()
	cases := []struct{ fn, arg, pg, spark string }{
		{"transform", "stbox", "transform", "stboxTransform"},
		{"transform", "tgeompoint", "transform", "geoTransform"},
		{"transform", "geometry", "transform", "geoTransform"},
		{"stbox", "raster", "stbox", "rasterStbox"},
		{"merge", "tgeompoint", "merge", "temporalMerge"},
		{"cumulativeLength", "tgeompoint", "cumulativeLength", "geoCumulativeLength"},
		// a function the catalog does not rename keeps its name on every engine
		{"speed", "tgeompoint", "speed", "speed"},
		{"stbox", "geometry", "stbox", "stbox"},
	}
	for _, c := range cases {
		db = &fakeBackend{}
		if got := sqlFn(c.fn, c.arg); got != c.pg {
			t.Errorf("sqlFn(%q, %q) over MobilityDB = %q, want %q", c.fn, c.arg, got, c.pg)
		}
		db = &oneNameBackend{}
		if got := sqlFn(c.fn, c.arg); got != c.spark {
			t.Errorf("sqlFn(%q, %q) over Spark = %q, want %q", c.fn, c.arg, got, c.spark)
		}
	}
}

func TestInlineParams(t *testing.T) {
	got := inlineParams("WHERE id=$1 AND name=$2 AND k=$10", []any{int64(7), "O'Hara", 1, 2, 3, 4, 5, 6, 7, 42})
	want := "WHERE id=7 AND name='O''Hara' AND k=42"
	if got != want {
		t.Errorf("inlineParams\n got %q\nwant %q", got, want)
	}
}
