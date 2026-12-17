package main

import (
	"context"
	"strings"
	"testing"
)

// crsCode reads the crs of a Collection body as a name or an array of names,
// each through MEOS, the first the storage system; an absent crs is CRS84 and
// any other shape is refused before MEOS is asked. The engine is a
// #fakeBackend that answers 3857 to every name, or refuses every name.
func TestCrsCode(t *testing.T) {
	prev := db
	defer func() { db = prev }()
	ctx := context.Background()

	db = &fakeBackend{answers: []fakeAnswer{{"srsSRID", [][]any{{3857}}}}}
	read := map[string]int{
		``:      4326,
		`null`:  4326,
		`25832`: 25832,
		`"http://www.opengis.net/def/crs/EPSG/0/3857"`:                                                   3857,
		`["http://www.opengis.net/def/crs/EPSG/0/3857", "http://www.opengis.net/def/crs/OGC/1.3/CRS84"]`: 3857,
	}
	for in, want := range read {
		if got, err := crsCode(ctx, []byte(in)); err != nil || got != want {
			t.Errorf("crsCode(%s) = %d, %v, want %d", in, got, err, want)
		}
	}
	for _, in := range []string{`4326.5`, `[]`, `{"type":"name"}`, `[4326]`} {
		if _, err := crsCode(ctx, []byte(in)); errStatus(err, 0) != 400 {
			t.Errorf("crsCode(%s) = %v, want a 400", in, err)
		}
	}

	db = &fakeBackend{}
	for _, in := range []string{`"OGC:CRS84h"`, `["EPSG:3857", "4258"]`} {
		if _, err := crsCode(ctx, []byte(in)); errStatus(err, 0) != 400 {
			t.Errorf("crsCode(%s) with the name refused = %v, want a 400", in, err)
		}
	}
}

// featureCRS reads the name the crs of a Feature states in its properties,
// through MEOS, and keeps the SRID of the collection where it states none;
// the engine is a #fakeBackend, as in #TestCrsCode.
func TestFeatureCRS(t *testing.T) {
	prev := db
	defer func() { db = prev }()
	ctx := context.Background()

	db = &fakeBackend{answers: []fakeAnswer{{"srsSRID", [][]any{{3857}}}}}
	if got, err := featureCRS(ctx, nil, 25832); err != nil || got != 25832 {
		t.Errorf("featureCRS(absent) = %d, %v, want the collection's 25832", got, err)
	}
	in := `{"type":"Name","properties":{"name":"urn:ogc:def:crs:EPSG::3857"}}`
	if got, err := featureCRS(ctx, []byte(in), 4326); err != nil || got != 3857 {
		t.Errorf("featureCRS(%s) = %d, %v, want 3857", in, got, err)
	}
	for _, in := range []string{`"EPSG:3857"`, `{"type":"Link","properties":{"href":"x"}}`} {
		if _, err := featureCRS(ctx, []byte(in), 4326); errStatus(err, 0) != 400 {
			t.Errorf("featureCRS(%s) = %v, want a 400", in, err)
		}
	}
}

// Against MobilityDB, opened by #atsLiveMux, each name the published OGC
// standards write is read as its SRID, and any other is a 400 carrying the
// message of MEOS.
func TestCrsCodeLive(t *testing.T) {
	_, done := atsLiveMux(t)
	defer done()
	ctx := context.Background()

	read := map[string]int{
		`"http://www.opengis.net/def/crs/EPSG/0/25832"`:   25832,
		`"https://www.opengis.net/def/crs/EPSG/0/3857"`:   3857,
		`"http://www.opengis.net/def/crs/OGC/1.3/CRS84"`:  4326,
		`"https://www.opengis.net/def/crs/OGC/1.3/CRS84"`: 4326,
		`"[EPSG:3812]"`: 3812,
		`"[OGC:CRS84]"`: 4326,
		`"http://www.opengis.net/def/crs/OGC/0/CRS84"`: 4326,
		`"ESRI:102001"`:                                   102001,
		`"urn:ogc:def:crs:EPSG::3812"`:                    3812,
		`["https://www.opengis.net/def/crs/EPSG/0/3857"]`: 3857,
	}
	for in, want := range read {
		if got, err := crsCode(ctx, []byte(in)); err != nil || got != want {
			t.Errorf("crsCode(%s) = %d, %v, want %d", in, got, err, want)
		}
	}
	for _, in := range []string{`"OGC:CRS84h"`, `"http://www.opengis.net/def/crs/OGC/0/CRS84h"`,
		`"http://www.opengis.net/def/crs/epsg/0/3857"`, `"4258"`, `"not a crs"`} {
		_, err := crsCode(ctx, []byte(in))
		if errStatus(err, 0) != 400 || !strings.Contains(err.Error(), "Unknown coordinate reference system") {
			t.Errorf("crsCode(%s) = %v, want a 400 with the message of MEOS", in, err)
		}
	}
}

// validID guards the collection id interpolated into CREATE/DROP TABLE.
func TestValidID(t *testing.T) {
	good := []string{"ships", "drones", "fleet_2026", "_tmp", "a"}
	bad := []string{"", "Ships", "bad-name", "drop table", "f leet", "2026fleet", "x;y", `a"b`}
	for _, s := range good {
		if !validID.MatchString(s) {
			t.Errorf("validID rejected a valid id %q", s)
		}
	}
	for _, s := range bad {
		if validID.MatchString(s) {
			t.Errorf("validID accepted an unsafe id %q", s)
		}
	}
}

// propSel / featCols switch the projection between the generic JSONB properties
// column and the typed ships columns (the envelope is assembled in the tier).
func TestSchemaMode(t *testing.T) {
	if propSel(true) != "CAST(coalesce(properties,CAST('{}' AS jsonb)) AS text)" {
		t.Errorf("generic propSel wrong: %s", propSel(true))
	}
	if propSel(false) != "mmsi, name" {
		t.Errorf("typed propSel wrong: %s", propSel(false))
	}
	if featCols(true) != "id, properties" || featCols(false) != "id, mmsi, name" {
		t.Errorf("featCols wrong: %q / %q", featCols(true), featCols(false))
	}
}

// propsJSON serialises a feature's properties for the generic jsonb column.
func TestPropsJSON(t *testing.T) {
	if got := propsJSON(nil); got != "{}" {
		t.Errorf("propsJSON(nil) = %q, want {}", got)
	}
	if got := propsJSON(map[string]any{"model": "X500"}); got != `{"model":"X500"}` {
		t.Errorf("propsJSON = %q", got)
	}
}
