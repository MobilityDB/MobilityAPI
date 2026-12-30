// Geometry continuous query: streams a moving feature's position (its temporal
// point) as Server-Sent Events — the feed an animated map consumes. It reuses
// the same registry, lifecycle and SSE delivery as the property streams, but its
// records carry coordinates instead of a scalar value, and it needs no engine
// transform: the positions come straight from the stored trajectory.
//
// With an aggregation and a window, it is a MobilityAPI extension following the
// Table 7 of the Stream proposal (no OGC class is claimed): the engine computes,
// by MEOS, one value per window of the feature's temporal geometry
// (#geometryAggregations).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// shapeTypes are the temporal types whose values are lines or polygons, whose
// window LENGTH and AREA measure what the feature covers during the window,
// the union of its values or the region its motion sweeps.
var shapeTypes = map[string]bool{"tgeometry": true, "tgeography": true, "trgeometry": true, "tcbuffer": true}

// geometryAggregations answers, per aggregation of Table 7, whether a
// collection of the temporal type typ held in the system srid answers it: ""
// when it does, the reason when it does not.
//
//   - COUNT, the instants of the window, for every type.
//   - A moving point (MF-JSON's MovingPoint): LENGTH, the distance travelled,
//     on the spheroid for a point in longitude and latitude; TO_TRAJ, the path
//     of the window; INTERSECT, whether it ever meets the query's region.
//   - A line or polygon (#shapeTypes): LENGTH and AREA of what the feature
//     covers during the window, the union of its values or the region its
//     motion sweeps, each overlap counted once; INTERSECT. MEOS unites them on
//     the plane alone, so a collection in longitude and latitude has neither.
//   - VOLUME of a line or polygon (#shapeTypes): its space-time volume over the
//     window, the integral of its area over the time, in the square units of
//     the collection times seconds (#spaceTimeVolume). Values at two instants
//     never meet, so no union is computed and a collection of geographies is
//     measured on the spheroid; a geometry in longitude and latitude has no
//     area MEOS measures but on the plane, so it has no volume.
func geometryAggregations(typ string, srid int) map[string]string {
	out := map[string]string{"COUNT": "",
		"VOLUME": "a moving point has no area, so no space-time volume"}
	t := temporalTypeByName[typ]
	switch {
	case t != nil && t.MFJSON == "MovingPoint":
		out["LENGTH"], out["TO_TRAJ"], out["INTERSECT"] = "", "", ""
	case shapeTypes[typ]:
		out["INTERSECT"] = ""
		if geographic(typ) || srid == 4326 {
			why := "MEOS unites the values of a collection in longitude and latitude on the plane alone"
			out["LENGTH"], out["AREA"] = why, why
		} else {
			out["LENGTH"], out["AREA"] = "", ""
		}
		out["VOLUME"] = ""
		if srid == 4326 && !geographic(typ) {
			out["VOLUME"] = "MEOS measures the area of a geometry in longitude and latitude on the plane alone"
		}
	}
	return out
}

// answeredAggregations is the names geometryAggregations answers, sorted, for
// an error a client reads.
func answeredAggregations(m map[string]string) string {
	var names []string
	for k, why := range m {
		if why == "" {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// parsePositionsMFJSON extracts the (timestamp, coordinates) positions from a
// MovingPoint MF-JSON document, handling both the flat form and a sequence set.
// Each position carries the number of its sequence, from 1, so a client draws
// no path across the gap between two sequences; the flat form is sequence 1.
// The positions are in time order, so the watermark of each is its own time.
func parsePositionsMFJSON(b []byte) ([]Event, error) {
	var doc map[string]any
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, err
	}
	var out []Event
	collect := func(m map[string]any, seq int) {
		dts, _ := m["datetimes"].([]any)
		coords, _ := m["coordinates"].([]any)
		n := len(dts)
		if len(coords) < n {
			n = len(coords)
		}
		for i := 0; i < n; i++ {
			ts, _ := dts[i].(string)
			out = append(out, Event{"datetime": ts, "coordinates": coords[i], "sequence": seq, "watermark": ts})
		}
	}
	if seqs, ok := doc["sequences"].([]any); ok {
		for i, s := range seqs {
			if m, ok := s.(map[string]any); ok {
				collect(m, i+1)
			}
		}
	} else {
		collect(doc, 1)
	}
	if len(out) == 0 {
		return nil, errors.New("temporal geometry has no positions to stream")
	}
	return out, nil
}

// geometryEvents loads the moving feature's trajectory once and replays its
// positions as a paced, looping Event stream.
func geometryEvents(ctx context.Context, tbl string, fid int, interval time.Duration) (<-chan Event, error) {
	// transform to WGS84 so the positions are web-map coordinates regardless of
	// the collection's stored CRS (e.g. ships are in EPSG:25832).
	var mf *string
	err := db.QueryRow(ctx, "SELECT asMFJSON("+inWGS84(collectionType(ctx, tbl), "trip")+") FROM "+ident(tbl)+" WHERE id=$1", fid).Scan(&mf)
	if err != nil {
		return nil, err
	}
	if mf == nil {
		return nil, errors.New("feature has no trajectory")
	}
	positions, err := parsePositionsMFJSON([]byte(*mf))
	if err != nil {
		return nil, err
	}
	return replayEvents(ctx, positions, interval), nil
}

// postGeometryQuery registers a continuous query that streams the moving
// feature's position.
func postGeometryQuery(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("cid")
	tbl, _, err := collectionMeta(r.Context(), cid)
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	var one int
	if err := db.QueryRow(r.Context(), "SELECT 1 FROM "+ident(tbl)+" WHERE id=$1", fid).Scan(&one); errors.Is(err, ErrNoRows) {
		httpErr(w, 404, "feature not found")
		return
	} else if err != nil {
		httpErr(w, 500, err.Error())
		return
	}

	var body struct {
		IntervalMs  int        `json:"intervalMs"`
		Aggregation string     `json:"aggregation"`
		Window      windowBody `json:"window"`
		Region      string     `json:"region"`
		Engine      string     `json:"engine"`
		Topic       string     `json:"topic"`
	}
	if r.Body != nil {
		json.NewDecoder(r.Body).Decode(&body)
	}
	interval := time.Duration(body.IntervalMs) * time.Millisecond
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	if err := checkKafkaTopic(body.Topic); err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	if agg := strings.ToUpper(strings.TrimSpace(body.Aggregation)); agg != "" {
		postGeometryAggregate(w, r, cid, tbl, fid, agg, body.Window, body.Region, body.Engine, body.Topic,
			interval)
		return
	}

	eng, err := positionEngine(body.Engine)
	if err != nil {
		httpErr(w, 501, err.Error())
		return
	}
	qctx, qcancel := context.WithCancel(context.Background())
	events, err := geometryEvents(qctx, tbl, fid, interval)
	if err != nil {
		qcancel()
		httpErr(w, 400, err.Error())
		return
	}
	spec := QuerySpec{Kind: "geometry", CID: cid, FID: fid, Interval: interval, Topic: body.Topic}
	cq, err := registerPositions(qctx, qcancel, eng, spec, events)
	if err != nil {
		httpErr(w, 501, err.Error())
		return
	}
	writeJSON(w, 201, cqueryLink(r, cq))
}

// postGeometryAggregate registers a continuous query that aggregates each
// window of the feature's temporal geometry, as #postQuery registers one over
// a temporal property: the aggregation checked against the collection's type
// (#geometryAggregations), the feature's value read once and handed to the
// engine, which computes each window by MEOS.
func postGeometryAggregate(w http.ResponseWriter, r *http.Request, cid, tbl string, fid int, agg string,
	wb windowBody, region, engine, topic string, interval time.Duration) {
	_, srid, err := collectionMeta(r.Context(), cid)
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	typ := collectionType(r.Context(), cid)
	aggs := geometryAggregations(typ, srid)
	why, known := aggs[agg]
	if !known {
		httpErr(w, 400, "aggregation "+agg+" is not defined for a collection of "+typ+" (supported: "+
			answeredAggregations(aggs)+")")
		return
	}
	if why != "" {
		httpErr(w, 400, "aggregation "+agg+" is not answered for a collection of "+typ+": "+why)
		return
	}
	if agg == "INTERSECT" && strings.TrimSpace(region) == "" {
		httpErr(w, 400, "the INTERSECT aggregation needs a region, a WKT geometry in CRS84")
		return
	}
	win, err := parseWindow(wb)
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	var hex *string
	if err := db.QueryRow(r.Context(), "SELECT asHexWKB(trip) FROM "+ident(tbl)+" WHERE id=$1", fid).
		Scan(&hex); err != nil || hex == nil {
		httpErr(w, 404, "feature not found")
		return
	}
	eng, err := engineFor(engine)
	if err != nil {
		httpErr(w, 501, err.Error())
		return
	}
	spec := QuerySpec{Kind: "geometry", CID: cid, FID: fid, Agg: agg, Window: win, Interval: interval,
		Engine: strings.ToLower(strings.TrimSpace(engine)), GeoType: typ, SRID: srid, Value: *hex,
		Region: region, Topic: topic}
	qctx, qcancel := context.WithCancel(context.Background())
	cq, err := streamReg.submit(qctx, qcancel, eng, spec, nil)
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	writeJSON(w, 201, cqueryLink(r, cq))
}

// listGeometryQueries lists the geometry continuous queries of a feature.
func listGeometryQueries(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("cid")
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	list := streamReg.list(cid, fid, "")
	out := make([]any, 0, len(list))
	for _, cq := range list {
		out = append(out, cqueryLink(r, cq))
	}
	writeJSON(w, 200, map[string]any{"queries": out, "numberReturned": len(out)})
}
