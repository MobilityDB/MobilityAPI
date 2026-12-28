//go:build meos

package main

// Mirrors #TestMeosWindowAggregate of stream_meos_test.go for the aggregations of a
// geometry query (#geometryAggregations): each is measured in process, over a value of each
// temporal type that answers it, with no server behind the tier.

import (
	"context"
	"encoding/json"
	"math"
	"runtime"
	"testing"
	"time"

	"github.com/MobilityDB/GoMEOS/types"
)

// valueHexWKB answers the hex WKB of the value of the temporal type typ written in text, which
// a geometry query reads. It is called on a thread #initMEOSThread has initialized.
func valueHexWKB(t *testing.T, typ, text string) string {
	t.Helper()
	var v interface {
		AsHexWKB(variant uint8) (string, error)
	}
	var err error
	switch typ {
	case "tgeompoint":
		v, err = types.TGeomPointFromText(text)
	case "tgeogpoint":
		v, err = types.TGeogPointFromText(text)
	case "tgeometry":
		v, err = types.TGeometryFromText(text)
	case "tcbuffer":
		v, err = types.TCBufferFromText(text)
	case "trgeometry":
		v, err = types.TRGeometryFromText(text)
	default:
		t.Fatalf("no value of type %s is written here", typ)
	}
	if err != nil {
		t.Fatalf("%s %s: %v", typ, text, err)
	}
	hex, err := v.AsHexWKB(0)
	if err != nil {
		t.Fatalf("the hex WKB of %s %s: %v", typ, text, err)
	}
	return hex
}

func TestMeosGeometryAggregateOfEachType(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := initMEOSProcess(); err != nil {
		t.Fatal(err)
	}
	if err := initMEOSThread(); err != nil {
		t.Fatal(err)
	}
	defer finalizeMEOSThread()

	const (
		planar  = "[Point(500000 6200000)@2026-01-01 00:00:00+00, Point(500300 6200400)@2026-01-01 00:10:00+00]"
		degrees = "[Point(9 56)@2026-01-01 00:00:00+00, Point(9 56.01)@2026-01-01 00:10:00+00]"
		square  = "[Polygon((0 0,2 0,2 2,0 2,0 0))@2026-01-01 00:00:00+00, Polygon((1 1,3 1,3 3,1 3,1 1))@2026-01-01 00:10:00+00]"
		disc    = "[Cbuffer(Point(0 0),1)@2026-01-01 00:00:00+00, Cbuffer(Point(10 0),1)@2026-01-01 00:10:00+00]"
		body    = "Polygon((0 0,2 0,2 1,0 1,0 0));[Pose(Point(0 0),0)@2026-01-01 00:00:00+00, Pose(Point(10 0),0)@2026-01-01 00:10:00+00]"
		about   = "POLYGON((8.9 55.9,9.1 55.9,9.1 56.1,8.9 56.1,8.9 55.9))"
		away    = "POLYGON((1 1,2 1,2 2,1 2,1 1))"
		origin  = "POLYGON((-0.001 -0.001,0.001 -0.001,0.001 0.001,-0.001 0.001,-0.001 -0.001))"
	)
	for _, c := range []struct {
		typ, text   string
		srid        int
		agg, region string
		want        any
	}{
		{"tgeompoint", planar, 25832, "COUNT", "", 2},
		{"tgeompoint", planar, 25832, "LENGTH", "", 500.0},
		{"tgeompoint", degrees, 4326, "LENGTH", "", 1113.4191934},
		{"tgeogpoint", degrees, 4326, "LENGTH", "", 1113.4191934},
		{"tgeompoint", planar, 25832, "INTERSECT", away, false},
		{"tgeompoint", degrees, 4326, "INTERSECT", about, true},
		{"tgeogpoint", degrees, 4326, "INTERSECT", about, true},
		{"tgeogpoint", degrees, 4326, "INTERSECT", away, false},
		{"tgeometry", square, 3857, "AREA", "", 7.0},
		{"tgeometry", square, 3857, "VOLUME", "", 2400.0},
		{"tgeometry", square, 3857, "INTERSECT", origin, true},
		{"tcbuffer", disc, 3857, "AREA", "", 20 + math.Pi},
		{"tcbuffer", disc, 3857, "VOLUME", "", 600 * math.Pi},
		{"tcbuffer", disc, 3857, "INTERSECT", origin, true},
		{"tcbuffer", disc, 3857, "INTERSECT", away, false},
		{"trgeometry", body, 3857, "AREA", "", 12.0},
		{"trgeometry", body, 3857, "VOLUME", "", 1200.0},
		{"trgeometry", body, 3857, "INTERSECT", origin, true},
		{"trgeometry", body, 3857, "INTERSECT", away, false},
	} {
		e, _ := defaultStreamEngine()
		ctx, cancel := context.WithCancel(context.Background())
		h, err := e.Submit(ctx, QuerySpec{Kind: "geometry", GeoType: c.typ, SRID: c.srid,
			Value: valueHexWKB(t, c.typ, c.text), Agg: c.agg, Region: c.region,
			Window: Window{Type: "COUNT", Size: 2}, Interval: time.Millisecond}, nil)
		if err != nil {
			t.Errorf("%s %s: %v", c.typ, c.agg, err)
			cancel()
			continue
		}
		ev, ok := <-h.Results()
		cancel()
		got, want := ev["value"], c.want
		g, gok := got.(float64)
		w, wok := want.(float64)
		if !ok || gok != wok || (gok && math.Abs(g-w) > 1e-9*w) || (!gok && got != want) {
			t.Errorf("%s of a %s = %v (status %s), want %v", c.agg, c.typ, got, h.Status(), want)
		}
		if ok && (ev["windowStart"] != "2026-01-01T00:00:00Z" || ev["windowEnd"] != "2026-01-01T00:10:00Z") {
			t.Errorf("%s of a %s covers [%v, %v]", c.agg, c.typ, ev["windowStart"], ev["windowEnd"])
		}
	}

	// The path of a window is written in WGS 84
	e, _ := defaultStreamEngine()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h, err := e.Submit(ctx, QuerySpec{Kind: "geometry", GeoType: "tgeompoint", SRID: 25832,
		Value: valueHexWKB(t, "tgeompoint", planar), Agg: "TO_TRAJ",
		Window: Window{Type: "COUNT", Size: 2}, Interval: time.Millisecond}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var path struct {
		Type        string
		Coordinates [][]float64
	}
	raw, _ := json.Marshal((<-h.Results())["value"])
	if json.Unmarshal(raw, &path) != nil || path.Type != "LineString" || len(path.Coordinates) != 2 ||
		math.Abs(path.Coordinates[0][0]-9) > 1e-9 || math.Abs(path.Coordinates[0][1]-55.94) > 0.01 {
		t.Errorf("TO_TRAJ = %s, want a LineString from longitude 9 and latitude 55.94", raw)
	}

	// What MEOS cannot read is refused when the query is submitted, and the tier serves on
	for what, spec := range map[string]QuerySpec{
		"a value that is no WKB": {GeoType: "tgeompoint", SRID: 25832, Value: "00zz", Agg: "COUNT"},
		"a region that is no WKT": {GeoType: "tgeompoint", SRID: 25832, Agg: "INTERSECT",
			Value: valueHexWKB(t, "tgeompoint", planar), Region: "POLYGON(("},
	} {
		spec.Kind, spec.Window, spec.Interval = "geometry", Window{Type: "COUNT", Size: 2}, time.Millisecond
		if _, err := e.Submit(ctx, spec, nil); err == nil {
			t.Errorf("%s is accepted", what)
		}
	}
}
