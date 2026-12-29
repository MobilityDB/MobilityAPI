package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

const table = `<table><caption>Table 1 — Attributes of a Thing entity</caption><tr><th>Name</th></tr>
<tr><td><tt>id</tt></td><td>An id</td><td>ANY</td><td>1</td></tr></table>
<table><caption>Table 2 — Direct relation between a Thing entity and other entity types</caption>
<tr><td>Location</td><td>Where</td><td>Thing</td><td>MULT</td></tr></table>`

func TestTheTablesAreRead(t *testing.T) {
	types, err := parse(strings.Replace(table, "MULT", "0..*", 1))
	if err != nil || len(types) != 1 {
		t.Fatalf("%v, %v", types, err)
	}
	if a := types[0].attributes[0]; a != (attribute{"id", "ANY", true}) {
		t.Errorf("the attribute is %v", a)
	}
	if r := types[0].relations[0]; r != (relation{"Locations", "Thing", true, false}) {
		t.Errorf("the relation is %v", r)
	}
}

func TestAnUnknownMultiplicityStopsTheGenerator(t *testing.T) {
	if _, err := parse(strings.Replace(table, "MULT", "2", 1)); err == nil {
		t.Error("a multiplicity no table uses is read")
	}
}

// The committed model is the one the tables OGC publishes state. It needs the
// network, so it runs when asked for, as #TestATSSchemaBundleMatchesOGC does.
func TestTheModelIsThePublishedOne(t *testing.T) {
	if os.Getenv("MFAPI_SCHEMA_FRESHNESS") == "" {
		t.Skip("set MFAPI_SCHEMA_FRESHNESS=1 to fetch " + standardURL + " and compare")
	}
	doc, err := published()
	if err != nil {
		t.Fatal(err)
	}
	src, err := generate(doc)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := os.ReadFile("../../sensorthings_gen.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(src, committed) {
		t.Error("sensorthings_gen.go is not what the standard states; run go run ./tools/stamodel -o sensorthings_gen.go")
	}
}
