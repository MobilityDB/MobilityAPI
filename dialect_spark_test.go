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

// TestOperatorCall holds operatorCall to the function the catalog states behind
// && for each pair, on every engine alike, as #TestSqlFn holds sqlFn.
func TestOperatorCall(t *testing.T) {
	prev := db
	defer func() { db = prev }()
	cases := []struct{ left, right, want string }{
		{"tgeompoint", "stbox", "stboxOverlaps(a, b)"},
		{"tgeompoint", "tstzspan", "stboxOverlaps(a, b)"},
		{"tfloat", "tstzspan", "tboxOverlaps(a, b)"},
		{"tbool", "tstzspan", "spanOverlaps(a, b)"},
		{"tstzspan", "tstzspan", "spanOverlaps(a, b)"},
		// a pair MobilityDB declares no && for keeps the operator
		{"tgeompoint", "text", "a && b"},
	}
	for _, be := range []Backend{&fakeBackend{}, &oneNameBackend{}} {
		db = be
		for _, c := range cases {
			if got := operatorCall("&&", c.left, c.right, "a", "b"); got != c.want {
				t.Errorf("operatorCall(&&, %q, %q) over %T = %q, want %q", c.left, c.right, be, got, c.want)
			}
		}
	}
}

// TestCastCall holds castCall to the function the catalog states a cast is
// declared with, on every engine alike, as #TestOperatorCall holds operatorCall.
func TestCastCall(t *testing.T) {
	prev := db
	defer func() { db = prev }()
	cases := []struct{ from, to, want string }{
		{"stbox", "geometry", "geometry(x)"},
		{"stbox", "geography", "geography(x)"},
		{"tgeompoint", "stbox", "stbox(x)"},
		{"stbox", "tstzspan", "timeSpan(x)"},
		// a cast MobilityDB declares with no function is written as the cast
		{"geometry", "geography", "CAST(x AS geography)"},
		// a cast from text runs the input function, written as the reader of the type
		{"text", "tstzspan", "tstzspanFromText(x)"},
		{"text", "tstzset", "tstzsetFromText(x)"},
	}
	for _, be := range []Backend{&fakeBackend{}, &oneNameBackend{}} {
		db = be
		for _, c := range cases {
			if got := castCall("x", c.from, c.to); got != c.want {
				t.Errorf("castCall(x, %q, %q) over %T = %q, want %q", c.from, c.to, be, got, c.want)
			}
		}
	}
	// A cast from text MobilityDB declares with a function runs that function,
	// under the name each engine holds it by.
	for be, want := range map[Backend]string{&fakeBackend{}: "set(x)", &oneNameBackend{}: "setMake(x)"} {
		db = be
		if got := castCall("x", "text", "textset"); got != want {
			t.Errorf("castCall(x, \"text\", \"textset\") over %T = %q, want %q", be, got, want)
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
