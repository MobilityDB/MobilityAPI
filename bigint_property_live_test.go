package main

import (
	"strings"
	"testing"
)

// Every scalar type is stored by a token that answers the type itself, so its
// value is read from the column it is written to.
func TestStoredTokenAnswersItsType(t *testing.T) {
	for name, tt := range scalarTemporalTypes {
		if got, ok := tPropType(tt.stored()); !ok || got != tt {
			t.Errorf("%s is stored as %q, which answers %+v", name, tt.stored(), got)
		}
	}
}

// A tbigint property, whose OGC name TInteger is that of a tint, is read,
// extended, listed and cut in the column that holds it.
func TestLiveBigintProperty(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	const props = "/collections/conformance/items/2/tproperties"
	const wide = props + "/wide"
	atsDo(t, mux, "DELETE", wide, "")
	defer atsDo(t, mux, "DELETE", wide, "")
	if rec := atsDo(t, mux, "POST", props, `{"name":"wide","type":"tbigint","datetimes":["2026-01-01T00:00:00Z"],`+
		`"values":[5000000000],"interpolation":"Step"}`); rec.Code != 201 {
		t.Fatalf("POST = %d (%s)", rec.Code, rec.Body.String())
	}
	read := func(want ...string) {
		t.Helper()
		rec := atsDo(t, mux, "GET", wide, "")
		for _, w := range append(want, `"TInteger"`) {
			if rec.Code != 200 || !strings.Contains(rec.Body.String(), w) {
				t.Errorf("GET = %d without %s (%s)", rec.Code, w, rec.Body.String())
			}
		}
	}
	read("5000000000")
	if rec := atsDo(t, mux, "POST", wide, `{"datetimes":["2026-01-02T00:00:00Z"],"values":[6000000000],`+
		`"interpolation":"Step"}`); !oneOf(rec.Code, 200, 201) {
		t.Errorf("POST a sequence = %d (%s)", rec.Code, rec.Body.String())
	}
	read("5000000000", "6000000000")
	if rec := atsDo(t, mux, "GET", props, ""); !strings.Contains(rec.Body.String(), `"TInteger"`) ||
		strings.Contains(rec.Body.String(), "tbigint") {
		t.Errorf("the listing names the type otherwise than TInteger (%s)", rec.Body.String())
	}
	if rec := atsDo(t, mux, "DELETE", wide+"/1", ""); !oneOf(rec.Code, 200, 204) {
		t.Errorf("DELETE a sequence = %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := atsDo(t, mux, "GET", wide, ""); strings.Contains(rec.Body.String(), "5000000000") ||
		!strings.Contains(rec.Body.String(), "6000000000") {
		t.Errorf("the first sequence is not the one cut (%s)", rec.Body.String())
	}
}
