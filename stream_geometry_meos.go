//go:build meos

// The window aggregations of a geometry continuous query
// (#geometryAggregations), computed by MEOS in process on the query's own
// thread, as #runAggregate computes those of a temporal property: the
// feature's temporal geometry is read once from its WKB, each window is its
// restriction to the window's span, and each aggregation is one MEOS function
// of it.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/MobilityDB/GoMEOS/functions"
	"github.com/MobilityDB/GoMEOS/types"
)

// pgEpochUnix is the Unix second of 2000-01-01, the origin of a TimestampTz.
const pgEpochUnix = 946684800

// geoWindow is one window of a geometry query: its bounds as TimestampTz, the
// upper one included for a COUNT window, whose bounds are its first and last
// instants, and excluded for a time window.
type geoWindow struct {
	lo, hi   int64
	upperInc bool
}

// geometryWindows answers the windows of the feature's instants times: COUNT
// windows of Size consecutive instants, TUMBLING windows of a fixed span
// aligned on its multiples, and HOPPING windows of a fixed span ending on each
// multiple of the hop, as #runAggregate and #runHopping close them over a
// property's records.
func geometryWindows(times []int64, w Window) []geoWindow {
	var out []geoWindow
	if len(times) == 0 {
		return out
	}
	if w.Type == "COUNT" {
		for i := 0; i+w.Size <= len(times); i += w.Size {
			out = append(out, geoWindow{times[i], times[i+w.Size-1], true})
		}
		return out
	}
	usec := func(sec int64) int64 { return (sec - pgEpochUnix) * 1000000 }
	unix := func(t int64) int64 { return t/1000000 + pgEpochUnix }
	first, last := unix(times[0]), unix(times[len(times)-1])
	span := tumblingSpanSeconds(w)
	if w.Type == "TUMBLING" {
		for lo := nextMultiple(first, span) - span; lo <= last; lo += span {
			out = append(out, geoWindow{usec(lo), usec(lo + span), false})
		}
		return out
	}
	hop := hopSeconds(w)
	for end := nextMultiple(first, hop); end-span <= last; end += hop {
		out = append(out, geoWindow{usec(end - span), usec(end), false})
	}
	return out
}

// geometryQuery is what a geometry aggregation reads: the feature's temporal
// value, the times of its instants, and the region of an INTERSECT in the
// value's system.
type geometryQuery struct {
	temp   *types.Temporal
	times  []int64
	region *types.Geo
}

// openGeometryQuery reads the feature's value from its hex WKB and the region
// of an INTERSECT from WKT in CRS84, carried into the value's system or read as
// a geography for a value of geographies.
func openGeometryQuery(spec QuerySpec) (*geometryQuery, error) {
	temp, err := types.TemporalFromHexWKB(spec.Value)
	if err != nil {
		return nil, fmt.Errorf("the feature's temporal geometry cannot be read: %w", err)
	}
	// WKB states no SRID, so the value takes the collection's, which its
	// region and its path are read against
	if spec.SRID > 0 && (shapeTypes[spec.GeoType] || temporalTypeByName[spec.GeoType] != nil &&
		temporalTypeByName[spec.GeoType].MFJSON == "MovingPoint") {
		withSRID, err := types.Cast[types.TSpatial](temp).SetSRID(int32(spec.SRID))
		temp.Free()
		if err != nil {
			return nil, fmt.Errorf("the feature's temporal geometry cannot take SRID %d: %w", spec.SRID, err)
		}
		temp = withSRID
	}
	q := &geometryQuery{temp: temp}
	if q.times, err = temp.Timestamps(); err == nil && spec.Agg == "INTERSECT" {
		q.region, err = openRegion(spec)
	}
	if err != nil {
		q.close()
		return nil, err
	}
	return q, nil
}

// openRegion reads the region of an INTERSECT, in the system of the value it is
// related to.
func openRegion(spec QuerySpec) (*types.Geo, error) {
	in, err := functions.GeomIn(spec.Region, -1)
	if err != nil {
		return nil, fmt.Errorf("region %s is no WKT geometry: %w", spec.Region, err)
	}
	g := types.GeometryFromPointer(in.Pointer())
	defer g.Free()
	region, err := g.SetSRID(4326)
	if err == nil && (geographic(spec.GeoType) || spec.SRID != 4326) {
		g4326 := region
		defer g4326.Free()
		if geographic(spec.GeoType) {
			region, err = types.Cast[types.Geometry](g4326).ToGeog()
		} else {
			region, err = g4326.Transform(int32(spec.SRID))
		}
	}
	if err != nil {
		return nil, fmt.Errorf("region %s cannot be read in the collection's system: %w", spec.Region, err)
	}
	return region, nil
}

func (q *geometryQuery) close() {
	q.temp.Free()
	if q.region != nil {
		q.region.Free()
	}
}

// traversed answers what a value of lines or polygons covers, the union of its
// values or the region its motion sweeps, each overlap counted once.
func traversed(typ string, t *types.Temporal) (*types.Geo, error) {
	switch typ {
	case "trgeometry":
		return types.Cast[types.TRGeometry](t).TraversedArea(true)
	case "tcbuffer":
		return types.Cast[types.TCBuffer](t).TraversedArea(true)
	}
	return types.Cast[types.TGeo](t).TraversedArea(true)
}

// spaceTimeVolume answers the space-time volume of a value of lines or
// polygons, the integral of its area over its time, in its square units times
// seconds: MEOS answers it in microseconds, as the integral of a temporal
// number, and the windows of a query are stated in seconds. A geography is
// measured on the spheroid. Its dispatch per type mirrors #traversed.
func spaceTimeVolume(typ string, t *types.Temporal) (float64, error) {
	var v float64
	var err error
	switch typ {
	case "trgeometry":
		v, _, err = types.Cast[types.TRGeometry](t).SpaceTimeVolume()
	case "tcbuffer":
		v, _, err = types.Cast[types.TCBuffer](t).SpaceTimeVolume()
	default:
		v, _, err = types.Cast[types.TGeo](t).SpaceTimeVolume(true)
	}
	if err != nil {
		return 0, fmt.Errorf("the window's space-time volume cannot be computed: %w", err)
	}
	return v / 1e6, nil
}

// intersects answers whether a value ever meets a region. Its dispatch per type
// mirrors #traversed.
func intersects(typ string, t *types.Temporal, region *types.Geo) (bool, error) {
	var res int
	var known bool
	var err error
	switch typ {
	case "trgeometry":
		res, known, err = types.Cast[types.TRGeometry](t).EIntersects(region)
	case "tcbuffer":
		res, known, err = types.Cast[types.TCBuffer](t).EIntersects(region)
	default:
		res, known, err = types.Cast[types.TGeo](t).EIntersects(region)
	}
	if err != nil {
		return false, fmt.Errorf("the window cannot be related to the region: %w", err)
	}
	if !known {
		return false, fmt.Errorf("the window cannot be related to the region")
	}
	return res == 1, nil
}

// geometryValue computes the aggregation of one window, sub being the value
// restricted to it.
func geometryValue(spec QuerySpec, q *geometryQuery, sub *types.Temporal) (any, error) {
	switch spec.Agg {
	case "LENGTH", "AREA":
		if spec.Agg == "AREA" || shapeTypes[spec.GeoType] {
			g, err := traversed(spec.GeoType, sub)
			if err != nil {
				return nil, fmt.Errorf("the window's covered geometry cannot be computed: %w", err)
			}
			defer g.Free()
			measure := g.Length
			if spec.Agg == "AREA" {
				measure = g.Area
			}
			v, _, err := measure(false)
			return v, err
		}
		point := types.Cast[types.TPoint](sub)
		// A point in longitude and latitude travels its distance on the spheroid
		if spec.GeoType == "tgeompoint" && spec.SRID == 4326 {
			geog, err := types.Cast[types.TGeomPoint](sub).ToTgeogpoint()
			if err != nil {
				return nil, fmt.Errorf("the window cannot be read on the spheroid: %w", err)
			}
			defer geog.Free()
			point = types.Cast[types.TPoint](geog)
		}
		v, _, err := point.Length(true)
		return v, err
	case "VOLUME":
		return spaceTimeVolume(spec.GeoType, sub)
	case "TO_TRAJ":
		path, err := types.Cast[types.TPoint](sub).Trajectory(false)
		if err != nil {
			return nil, fmt.Errorf("the window's path cannot be computed: %w", err)
		}
		defer path.Free()
		// GeoJSON is written in WGS 84 (RFC 7946)
		if spec.SRID != 4326 && !geographic(spec.GeoType) {
			wgs, err := path.Transform(4326)
			if err != nil {
				return nil, fmt.Errorf("the window's path cannot be written in WGS 84: %w", err)
			}
			defer wgs.Free()
			path = wgs
		}
		js, err := path.AsGeoJSON(0, 15, nil)
		if err != nil {
			return nil, fmt.Errorf("the window's path cannot be written in GeoJSON: %w", err)
		}
		return json.RawMessage(js), nil
	case "INTERSECT":
		return intersects(spec.GeoType, sub, q.region)
	}
	return nil, fmt.Errorf("unknown aggregation %q", spec.Agg)
}

// windowOf answers the value restricted to a window, nil where it has no instant
// in it.
func windowOf(temp *types.Temporal, w geoWindow) (*types.Temporal, error) {
	span, err := types.TsTzSpanMake(w.lo, w.hi, true, w.upperInc)
	if err != nil {
		return nil, err
	}
	defer span.Free()
	return temp.AtTstzspan(span)
}

// runGeometry reads the query's value, reports on ready whether it could, and
// emits one aggregate per window, paced and looping as the position stream
// loops over the stored trajectory.
func (h *meosHandle) runGeometry(ctx context.Context, spec QuerySpec, ready chan<- error) {
	q, err := openGeometryQuery(spec)
	ready <- err
	if err != nil {
		h.setStatus("failed")
		return
	}
	defer q.close()
	windows := geometryWindows(q.times, spec.Window)
	if len(windows) == 0 {
		h.setStatus("stopped")
		return
	}
	tick := time.NewTicker(spec.Interval)
	defer tick.Stop()
	for {
		for _, w := range windows {
			select {
			case <-ctx.Done():
				h.setStatus("stopped")
				return
			case <-tick.C:
			}
			count := 0
			for _, t := range q.times {
				if t >= w.lo && (t < w.hi || (w.upperInc && t == w.hi)) {
					count++
				}
			}
			sub, err := windowOf(q.temp, w)
			if err != nil {
				h.setStatus("failed")
				return
			}
			if sub == nil {
				continue
			}
			var val any
			if spec.Agg == "COUNT" {
				val = count
			} else {
				val, err = geometryValue(spec, q, sub)
			}
			sub.Free()
			if err != nil {
				h.setStatus("failed")
				return
			}
			ev := Event{
				"windowStart": pgTimeRFC3339(w.lo),
				"windowEnd":   pgTimeRFC3339(w.hi),
				"aggregation": spec.Agg,
				"value":       val,
				"count":       count,
				"watermark":   pgTimeRFC3339(windowWatermark(q.times, w)),
			}
			if !h.emit(ctx, ev) {
				return
			}
		}
	}
}

// windowWatermark is the watermark of the result of a window: the first time of
// the value that closes the window, or its last time, as the records of a
// property query have it.
func windowWatermark(times []int64, w geoWindow) int64 {
	for _, t := range times {
		if t >= w.hi {
			return t
		}
	}
	return times[len(times)-1]
}

// pgTimeRFC3339 writes a TimestampTz as an RFC 3339 UTC time.
func pgTimeRFC3339(t int64) string {
	return time.UnixMicro(t + pgEpochUnix*1000000).UTC().Format(time.RFC3339Nano)
}
