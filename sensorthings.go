// OGC SensorThings API 2.0 (OGC 23-019), read-only, over the store of the moving
// features collections: the entities of its core data model (clause 8, conformance
// class A.4) and the relations between them.
//
// Nothing is registered for it. A moving feature is a Thing, an instant of its
// temporal geometry a HistoricalLocation and the Location it links to, a stored
// temporal property a Datastream, and an instant of that property an Observation,
// so what is written through OGC API - Moving Features is read here with no copy.
// Every value is computed by a function MobilityDB declares; the documents are
// assembled here, as #buildFeature assembles a feature.
//
// Where the tables of the standard and its informative CSDL example name a
// relation differently, the table is followed, being the normative one: a
// Datastream links to its ObservedProperty. The relation of a Thing its Table 4
// calls Location is Locations, as every listing and every resource path of the
// standard writes it.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// staRoot is the root of the SensorThings resources: the service root and the
// version number of the standard (clause 9.6.1).
const staRoot = "/v2.0/"

// The conformance classes of OGC 23-019 the service declares: A.4, the core data
// model; A.5, the abstract API, which a service meets through A.6, its reads; and
// A.1, their binding to HTTP. ats_sensorthings_read_test.go holds their tests.
const (
	confSTADataModel = "http://www.opengis.net/spec/sensorthings/2.0/conf-class/datamodel/core"
	confSTAAPI       = "http://www.opengis.net/spec/sensorthings/2.0/conf-class/api/abstract"
	confSTARead      = "http://www.opengis.net/spec/sensorthings/2.0/conf-class/api/read"
	confSTAHTTP      = "http://www.opengis.net/spec/sensorthings/2.0/conf-class/binding/http"
)

// staAttr is one member of an entity, and staEntity an entity as its members in
// the order the tables of the standard list them.
type staAttr struct {
	name  string
	value any
}
type staEntity []staAttr

// MarshalJSON writes the members in their order.
func (e staEntity) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, a := range e {
		if i > 0 {
			b.WriteByte(',')
		}
		k, err := json.Marshal(a.name)
		if err != nil {
			return nil, err
		}
		v, err := json.Marshal(a.value)
		if err != nil {
			return nil, err
		}
		b.Write(k)
		b.WriteByte(':')
		b.Write(v)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// staSel selects entities: those of a collection, of one of its features, of a
// temporal property name and of an instant, each when it is given. last selects
// the last instant of each feature, which is where its Thing is located.
type staSel struct {
	cid  string
	fid  *int64
	name *string
	at   string
	last bool
	// window is what a filter over the selection requires of the instants it reads
	window *staWindow
}

// staEmit receives the entities a reader reads, one at a time.
type staEmit func(staEntity) error

// staEntityType is an entity type of the data model: the entity set that holds
// its entities, its attributes and its relations. #staModel states them all.
type staEntityType struct {
	set, name  string
	attributes []staAttribute
	relations  []staRelation
}

// staAttribute is an attribute of an entity type, its data type as the standard
// names it, and whether every entity has it. One the standard does not state
// says what it means.
type staAttribute struct {
	name, typ string
	required  bool
	meaning   string
}

// staModel is the data model the service serves: the tables of the standard, as
// tools/stamodel reads them (#staTables), and the attributes the service adds to
// them. OGC 23-019 does not say what holds between two HistoricalLocations of a
// Thing or two Observations of a Datastream, so each states the interpolation of
// the temporal value it is read from, by the names of OGC Moving Features, and
// each instant whether that is interrupted before the next one (#staInterruptions).
var staModel = func() []staEntityType {
	interrupted := map[string]string{
		"HistoricalLocations": "Whether the path of the Thing is interrupted between this HistoricalLocation and the next one",
		"Observations":        "Whether the values of the Datastream are interrupted between this Observation and the next one",
	}
	between := map[string]string{
		"Things":      "What holds between two HistoricalLocations of the Thing",
		"Datastreams": "What holds between two Observations of the Datastream",
	}
	model := append([]staEntityType(nil), staTables...)
	for i, e := range model {
		if meaning := between[e.set]; meaning != "" {
			model[i].attributes = append(append([]staAttribute(nil), e.attributes...),
				staAttribute{name: "interpolation", typ: "String", meaning: meaning +
					": nothing (Discrete), the value of the earlier (Step) or a value linear in time (Linear), " +
					"as OGC Moving Features defines them; Discrete when absent"})
		}
		if meaning := interrupted[e.set]; meaning != "" {
			model[i].attributes = append(append([]staAttribute(nil), e.attributes...),
				staAttribute{name: "interruptedAfter", typ: "Boolean", meaning: meaning +
					", so that nothing is interpolated from one to the other, as between two sequences of OGC Moving Features; false when absent"})
		}
	}
	return model
}()

// staInterpolation is the SQL of the interpolation of a temporal value by its OGC
// name, those #mdbInterp reads: Discrete for a value that states none, such as one
// of a single instant.
func staInterpolation(value string) string {
	return "CASE WHEN interp(" + value + ") IN ('Step', 'Linear') THEN interp(" + value + ") ELSE 'Discrete' END"
}

// staPeriod is the SQL of the first and of the last timestamp a temporal value
// states, read from its span, whose bounds they are unless it excludes them.
func staPeriod(value string) (first, last string) {
	span := "timeSpan(" + value + ")"
	return "CASE WHEN lowerInc(" + span + ") THEN lower(" + span + ") ELSE startTimestamp(" + staObserved(value) + ") END",
		"CASE WHEN upperInc(" + span + ") THEN upper(" + span + ") ELSE endTimestamp(" + staObserved(value) + ") END"
}

// staWhole joins to each row the temporal value of a column, as whole, and the
// timestamps after which it is interrupted, as ends (#staInterruptions). An array
// holds its elements uncompressed, so the functions over whole share one reading of
// what is stored, and the join lets a page read the rows of its features alone.
func staWhole(column string) string {
	return " CROSS JOIN LATERAL (SELECT whole, " + staInterruptions("whole") + " AS ends FROM (SELECT (ARRAY[" + column +
		"])[1] AS whole OFFSET 0) w OFFSET 0) v"
}

// staInterruptions is the SQL of the timestamps after which a temporal value is
// interrupted, an array: of each of its sequences but the last the last timestamp
// it states, which is the one before its bound when it excludes that. It is null
// for a value of one sequence, and for a discrete one, which interpolates nothing.
func staInterruptions(value string) string {
	return "CASE WHEN interp(" + value + ") IN ('Step', 'Linear') THEN CASE WHEN numSequences(" + value + ") > 1 THEN " +
		"(SELECT array_agg(CASE WHEN upperInc(s) THEN endTimestamp(s) ELSE timestampN(s, numTimestamps(s) - 1) END) " +
		"FROM unnest((sequences(" + value + "))[:numSequences(" + value + ") - 1]) AS s) END END"
}

// staRelation is a navigation attribute of an entity type: the entity set it
// leads to, whether it leads to several entities, and whether to at least one.
type staRelation struct {
	name, target   string
	many, required bool
}

// staRelationsOf answers the relations of the entity type a set holds.
func staRelationsOf(set string) []staRelation {
	for _, e := range staModel {
		if e.set == set {
			return e.relations
		}
	}
	return nil
}

// staRelate is, by entity set and relation, the selection of the entities related
// to the one a selection identifies. A relation the store states no entity of, one
// to or from a feature of interest, has none.
var staRelate = map[string]func(staSel) staSel{
	"Things/Locations":           func(s staSel) staSel { return staSel{cid: s.cid, fid: s.fid, last: true} },
	"Things/HistoricalLocations": staThingOf,
	"Things/Datastreams":         staThingOf,
	// The Thing located at a Location is the one whose last instant it is
	"Locations/Things":               func(s staSel) staSel { return staSel{cid: s.cid, fid: s.fid, at: s.at, last: true} },
	"Locations/HistoricalLocations":  staSame,
	"HistoricalLocations/Locations":  staSame,
	"HistoricalLocations/Thing":      staThingOf,
	"Datastreams/Thing":              staThingOf,
	"Datastreams/Sensor":             func(s staSel) staSel { return staSel{cid: s.cid} },
	"Datastreams/ObservedProperty":   func(s staSel) staSel { return staSel{cid: s.cid, name: s.name} },
	"Datastreams/Observations":       staSame,
	"Sensors/Datastreams":            staSame,
	"ObservedProperties/Datastreams": staSame,
	"Observations/Datastream":        func(s staSel) staSel { return staSel{cid: s.cid, fid: s.fid, name: s.name} },
}

// staSame selects by what identifies the entity itself, and staThingOf by the
// feature it belongs to.
func staSame(s staSel) staSel    { return s }
func staThingOf(s staSel) staSel { return staSel{cid: s.cid, fid: s.fid} }

// staSet is one entity set: how the identifier of an entity selects it, and the
// SQL relations that hold the rows of a selection.
type staSet struct {
	key   func(id string) (staSel, bool)
	parts func(ctx context.Context, sel staSel) ([]staPart, error)
}

// staSets are the entity sets of the core data model. A collection of moving
// features states no feature of interest, whose relations are all optional, so
// the sets of Features and of FeatureTypes are empty.
var staSets = map[string]staSet{
	"Things":              {staThingKey, staThings},
	"Locations":           {staInstantKey, staLocations},
	"HistoricalLocations": {staInstantKey, staHistoricalLocations},
	"Datastreams":         {staDatastreamKey, staDatastreams},
	"Sensors":             {staSensorKey, staSensors},
	"ObservedProperties":  {staObservedPropertyKey, staObservedProperties},
	"Observations":        {staObservationKey, staObservations},
	"Features":            {staNoKey, staNone},
	"FeatureTypes":        {staNoKey, staNone},
}

// The identifiers. An id joins by colons what identifies the entity in the store:
// the collection, whose name holds no colon (#validID), the feature, the property
// and the instant, whose form (staTime) holds none either, so a property name
// holding one is read back whole.

func staThingID(cid string, fid int64) string { return cid + ":" + strconv.FormatInt(fid, 10) }

// staTime is the form an instant has in an identifier, in UTC.
const staTime = "20060102T150405.999999Z"

// staInstantID answers the form a timestamp the engine wrote has in an identifier.
func staInstantID(at string) (string, error) {
	t, err := time.Parse(rfc3339Layout, rfc3339(at))
	if err != nil {
		return "", err
	}
	return t.UTC().Format(staTime), nil
}

// staReadInstant reads back, in RFC 3339, the instant #staInstantID writes. Only
// the form written is an identifier, so one instant has one.
func staReadInstant(s string) (string, bool) {
	t, err := time.Parse(staTime, s)
	if err != nil || t.Format(staTime) != s {
		return "", false
	}
	return t.Format(rfc3339Layout), true
}

func staThingKey(id string) (staSel, bool) {
	cid, f, ok := strings.Cut(id, ":")
	fid, err := strconv.ParseInt(f, 10, 64)
	if !ok || err != nil || staThingID(cid, fid) != id {
		return staSel{}, false
	}
	return staSel{cid: cid, fid: &fid}, true
}

func staDatastreamKey(id string) (staSel, bool) {
	p := strings.SplitN(id, ":", 3)
	if len(p) != 3 {
		return staSel{}, false
	}
	sel, ok := staThingKey(p[0] + ":" + p[1])
	sel.name = &p[2]
	return sel, ok
}

// staInstantOf splits the instant from the end of an identifier and reads what
// precedes it with key.
func staInstantOf(id string, key func(string) (staSel, bool)) (staSel, bool) {
	i := strings.LastIndex(id, ":")
	if i < 0 {
		return staSel{}, false
	}
	at, ok := staReadInstant(id[i+1:])
	if !ok {
		return staSel{}, false
	}
	sel, ok := key(id[:i])
	sel.at = at
	return sel, ok
}

func staInstantKey(id string) (staSel, bool)     { return staInstantOf(id, staThingKey) }
func staObservationKey(id string) (staSel, bool) { return staInstantOf(id, staDatastreamKey) }
func staSensorKey(id string) (staSel, bool)      { return staSel{cid: id}, id != "" }
func staNoKey(string) (staSel, bool)             { return staSel{}, false }

func staObservedPropertyKey(id string) (staSel, bool) {
	cid, name, ok := strings.Cut(id, ":")
	return staSel{cid: cid, name: &name}, ok
}

// staLink is the URL of the entity of a set: its id is a string, which a key
// quotes, doubling the quotes it holds (clause 9.5).
func staLink(set, id string) string {
	return staRoot + set + "('" + url.PathEscape(strings.ReplaceAll(id, "'", "''")) + "')"
}

// staNew writes an entity of a set: its entity-id, its identifier, the members
// given and the link of each relation of its type.
func staNew(set, id string, members ...staAttr) staEntity {
	self := staLink(set, id)
	e := append(staEntity{{"@id", self}, {"id", id}}, members...)
	for _, r := range staRelationsOf(set) {
		e = append(e, staAttr{r.name + "@navigationLink", self + "/" + r.name})
	}
	return e
}

// staCollection is a collection of moving features, whose type and system say
// what the Locations of its features are.
type staCollection struct {
	cid, title, desc, typ string
	srid                  int
}

// staCollections reads the collections of moving features a selection takes,
// leaving out the raster ones, which hold none.
func staCollections(ctx context.Context, sel staSel) ([]staCollection, error) {
	sql, args := "SELECT id, title, description, item_type, crs FROM collections", []any{}
	if sel.cid != "" {
		sql, args = sql+" WHERE id=$1", append(args, sel.cid)
	}
	rows, err := db.Query(ctx, sql+" ORDER BY id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []staCollection
	for rows.Next() {
		var c staCollection
		var title, desc, itemType *string
		var srid *int
		if err := rows.Scan(&c.cid, &title, &desc, &itemType, &srid); err != nil {
			return nil, err
		}
		if itemType != nil && *itemType == coverageItems {
			continue
		}
		c.title = c.cid
		if title != nil && *title != "" {
			c.title = *title
		}
		if desc != nil {
			c.desc = *desc
		}
		if srid != nil {
			c.srid = *srid
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	for i := range out {
		out[i].typ = collectionType(ctx, out[i].cid)
	}
	return out, nil
}

// staThingName is the name of a Thing: the name its properties state, or the
// title of its collection and its identifier there.
func staThingName(c staCollection, fid int64, props json.RawMessage) string {
	// A map keeps the case of a member, which a field of a struct does not
	var p map[string]any
	if json.Unmarshal(props, &p) == nil {
		if s, ok := p["name"].(string); ok && s != "" {
			return s
		}
	}
	return c.title + " " + strconv.FormatInt(fid, 10)
}

// staObserved is the SQL of a temporal value at the timestamps it states, a
// discrete value: an instant that a sequence excludes as its bound is no value
// of it, and two sequences meeting at an instant state one value there.
func staObserved(value string) string {
	return "atTime(" + value + ", set(timestamps(" + value + ")))"
}

// staWhere collects the conditions of a selection and their arguments.
type staWhere struct {
	conds []string
	args  []any
}

// add appends a condition on the parameter that holds v, written $ in cond.
func (w *staWhere) add(cond string, v any) {
	w.args = append(w.args, v)
	w.conds = append(w.conds, strings.ReplaceAll(cond, "$", "$"+itoa(len(w.args))))
}

func (w *staWhere) String() string {
	if len(w.conds) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(w.conds, " AND ")
}

// staScanFeature reads the row of a feature, its identifier and its properties
// as #propSel projects them, followed by the columns rest receives.
func staScanFeature(rows Rows, generic bool, rest ...any) (fid int64, props json.RawMessage, err error) {
	if generic {
		var pt string
		err = rows.Scan(append([]any{&fid, &pt}, rest...)...)
		return fid, json.RawMessage(pt), err
	}
	var mmsi *int64
	var name *string
	err = rows.Scan(append([]any{&fid, &mmsi, &name}, rest...)...)
	return fid, typedProps(mmsi, name), err
}

// staEach runs a query and hands each of its rows to read.
func staEach(ctx context.Context, sql string, args []any, read func(Rows) error) error {
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := read(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// The media types a Location is encoded in: those of Table 7, and that of the
// WKT of Listing 20.
const (
	staGeoJSON = "application/geo+json"
	staGeoPose = "application/geopose+json"
	staWKT     = "application/vnd.ogc.wkt"
)

// staPlace is the SQL that writes the instant i of a collection's temporal
// geometry as a Location, and the SQL of its media type: the GeoJSON of the
// geometry of its value, the place a rigid geometry occupies being its geometry
// moved there. GeoJSON holds no arc, so a geometry with one, as the circle of a
// circular buffer, is written in WKT, which does; and a geodetic pose, whose text
// starts with GeodPose, is written as a GeoPose, which holds no planar one. All
// are in WGS 84, which GeoJSON (RFC 7946) and GeoPose fix. It answers false for a
// collection whose values have no such place: those of a type MobilityDB casts to
// no geometry, and those in an unknown system, for which
// #featureCollectionDescription states no extent either.
func staPlace(c staCollection) (sql, encoding string, ok bool) {
	t := temporalTypeByName[c.typ]
	if t == nil || (c.srid == 0 && typeHas(c.typ, "setSRID")) {
		return "", "", false
	}
	value, base := "getValue(i)", t.Base
	if c.typ == "trgeometry" {
		value, base = "startValue(i)", "geometry"
	}
	place := func(x, typ string) string { return sqlFn("transform", typ) + "(" + x + ", 4326)" }
	choose := func(cond, x, enc, y, other string) (string, string, bool) {
		return "CASE WHEN " + cond + " THEN CAST(" + x + " AS text) ELSE CAST(" + y + " AS text) END",
			"CASE WHEN " + cond + " THEN '" + enc + "' ELSE '" + other + "' END", true
	}
	if base == "pose" {
		return choose("asText("+value+") LIKE 'GeodPose%'", "asGeoPose("+place(value, "pose")+")", staGeoPose,
			"asGeoJSON("+place(castCall(value, base, "geometry"), "geometry")+")", staGeoJSON)
	}
	if base != "geometry" && base != "geography" && castFns[[2]string{base, "geometry"}] != "" {
		value, base = castCall(value, base, "geometry"), "geometry"
	}
	switch base {
	case "geometry":
		return choose("ST_HasArc("+value+")", "asText("+place(value, base)+")", staWKT,
			"asGeoJSON("+place(value, base)+")", staGeoJSON)
	case "geography":
		return "CAST(asGeoJSON(" + place(value, base) + ") AS text)", "'" + staGeoJSON + "'", true
	}
	return "", "", false
}

// staLocation is the location of a place in a media type: the document itself,
// or for WKT its text.
func staLocation(encoding, place string) any {
	if encoding == staWKT {
		return place
	}
	return json.RawMessage(place)
}

// staProperties is the condition of a selection on the rows of mf_tproperty.
func staProperties(sel staSel) *staWhere {
	w := &staWhere{}
	if sel.cid != "" {
		w.add("cid=$", sel.cid)
	}
	if sel.fid != nil {
		w.add("fid=$", *sel.fid)
	}
	if sel.name != nil {
		w.add("name=$", *sel.name)
	}
	return w
}

// staResults is the SWE Common component that describes a value of each scalar
// temporal type, by its base type, as #ogcScalar gives the token of Moving
// Features for it.
var staResults = map[string]string{
	"bool": "Boolean", "int4": "Count", "int8": "Count", "float8": "Quantity", "text": "Text",
}

// staColumn is a value column of mf_tproperty and the temporal type it holds.
type staColumn struct{ col, typ string }

// staColumns answers the value columns the store has: one written before the tier
// carried a type has no column for it (#ensureTPropTable). The column a value is
// in names its type, which the token of Moving Features beside it does not always
// do, as TInteger is the token of tint and of tbigint.
func staColumns(ctx context.Context) []staColumn {
	var all, out []staColumn
	var names []string
	for _, c := range tPropValueColumnNames() {
		all, names = append(all, staColumn{c.name, c.typ}), append(names, c.name)
	}
	held := func(columns string) bool {
		rows, err := db.Query(ctx, "SELECT "+columns+" FROM mf_tproperty LIMIT 0")
		if err == nil {
			rows.Close()
		}
		return err == nil
	}
	if held(strings.Join(names, ", ")) {
		return all
	}
	for _, c := range all {
		if held(c.col) {
			out = append(out, c)
		}
	}
	return out
}

const staUnitCode = "https://vocabulary.uncefact.org/UnitMeasureCode#"

// staUnit is the uom of a Quantity: a reference to the unit the store states, the
// URI itself, or for a common code of UN/CEFACT its entry in the vocabulary
// UN/CEFACT publishes. A property stating no unit has one that is not known,
// which SWE Common writes as the nil value of that meaning.
func staUnit(uom string) map[string]string {
	switch {
	case uom == "":
		return map[string]string{"href": "http://www.opengis.net/def/nil/OGC/0/unknown"}
	case len(uom) == 3:
		return map[string]string{"href": staUnitCode + uom, "label": uom}
	}
	return map[string]string{"href": uom}
}

// staResult writes the text of a value as the JSON its resultType describes: a
// text as a string, a number or a Boolean as itself, and a number JSON has no
// literal for (NaN, an infinity) as the string SWE Common writes it by.
func staResult(base, value string) any {
	if base != "text" && json.Valid([]byte(value)) {
		return json.RawMessage(value)
	}
	if base != "text" && value == "Infinity" {
		return "+Infinity"
	}
	return value
}

// staSegment matches an entity set, or an entity of it by its key, a string in
// single quotes with the quotes it holds doubled.
var staSegment = regexp.MustCompile(`^(?s)([A-Za-z]+)(?:\('((?:[^']|'')*)'\))?$`)

// staSplit splits a resource path at its slashes, those a quoted key holds aside.
func staSplit(path string) []string {
	quoted := false
	return strings.FieldsFunc(path, func(c rune) bool {
		if c == '\'' {
			quoted = !quoted
		}
		return c == '/' && !quoted
	})
}

// staKeyed reads the name and the key of a segment, the key nil when it has none.
func staKeyed(segment string) (name string, key *string) {
	m := staSegment.FindStringSubmatch(segment)
	if m == nil {
		return "", nil
	}
	if strings.HasSuffix(m[0], ")") {
		k := strings.ReplaceAll(m[2], "''", "'")
		key = &k
	}
	return m[1], key
}

// staMeet is the selection of what two selections of one entity set both select,
// false when they agree on nothing.
func staMeet(a, b staSel) (staSel, bool) {
	if a.cid == "" {
		a.cid = b.cid
	}
	if a.fid == nil {
		a.fid = b.fid
	}
	if a.name == nil {
		a.name = b.name
	}
	if a.at == "" {
		a.at = b.at
	}
	a.window = a.window.and(b.window)
	a.last = a.last || b.last
	return a, (b.cid == "" || a.cid == b.cid) && (b.fid == nil || *a.fid == *b.fid) &&
		(b.name == nil || *a.name == *b.name) && (b.at == "" || a.at == b.at)
}

// errStaNothing is a path that addresses nothing.
type errStaNothing string

func (e errStaNothing) Error() string { return string(e) }

// staTarget is what a resource path addresses: a selection of an entity set, all
// of it or the one entity it identifies, which one holds, nil when a relation
// leads to none; and the rest of the path, an attribute of that entity.
type staTarget struct {
	set    string
	source staSet
	sel    staSel
	many   bool
	one    staEntity
	rest   []string
}

// staResolve follows a resource path (clauses 9.6.4 to 9.6.11) from its entity set
// over the relations of #staModel: each entity on the way exists, and one named by
// its key in a related set is of that set.
func staResolve(ctx context.Context, path []string) (t staTarget, err error) {
	name, key := staKeyed(path[0])
	source, ok := staSets[name]
	if !ok {
		return t, errStaNothing("no such entity set: " + path[0])
	}
	t = staTarget{set: name, source: source, many: true, rest: path[1:]}
	for segment := path[0]; ; {
		if key != nil {
			own, ok := staSets[t.set].key(*key)
			both, meet := staMeet(own, t.sel)
			if !ok || !meet {
				return t, errStaNothing("no such entity: " + segment)
			}
			t.sel, t.many = both, false
		}
		if t.many {
			return t, nil
		}
		if t.one, err = staOne(ctx, t.source, t.sel); err != nil {
			return t, err
		}
		if t.one == nil && (key != nil || len(t.rest) > 0 && t.rest[0] != "$ref") {
			return t, errStaNothing("no such entity: " + segment)
		}
		if key != nil {
			t.sel, _ = staSets[t.set].key(*key)
		}
		if len(t.rest) == 0 {
			return t, nil
		}
		var relation *staRelation
		name, key = staKeyed(t.rest[0])
		for _, r := range staRelationsOf(t.set) {
			if r.name == name {
				relation = &r
			}
		}
		if relation == nil || key != nil && !relation.many {
			return t, nil
		}
		segment, t.rest = t.rest[0], t.rest[1:]
		related := staRelate[t.set+"/"+relation.name]
		t.set, t.many, t.source = relation.target, relation.many, staSets[relation.target]
		if related != nil {
			t.sel = related(t.sel)
		} else {
			t.source, t.sel = staSet{key: staNoKey, parts: staNone}, staSel{}
		}
	}
}

// staOne reads the entity a selection identifies, nil when there is none.
func staOne(ctx context.Context, set staSet, sel staSel) (one staEntity, err error) {
	err = staReadPage(ctx, set, sel, staAll, func(e staEntity) error {
		if one == nil {
			one = e
		}
		return nil
	})
	return one, err
}

// staPageOf is the page of a set the options ask for, and whether a next page may
// follow it: a $top states the size of a page, as one the service chooses is, and
// the answer leads to the entities it leaves out (Listing 40 and abstract test
// A.37 of OGC 23-019). A page of no entity leads nowhere.
func staPageOf(set staSet, o staOptions) (page staPage, served bool, err error) {
	page.limit = defaultLimit
	if o.top != nil {
		page.limit = min(*o.top, maxLimit)
	}
	served = page.limit > 0
	if o.ordered() {
		if o.token != "" {
			o.skip, err = staNumber("$skiptoken", o.token)
		}
		if err == nil && o.skip != nil {
			page.skip = *o.skip
		}
		return page, served, err
	}
	if o.token != "" {
		after, ok := set.key(o.token)
		if !ok {
			return page, served, fmt.Errorf("$skiptoken is not one a nextLink carries")
		}
		page.after = &after
	} else if o.skip != nil {
		page.skip = *o.skip
	}
	return page, served, nil
}

// staNextLink is the URL of the page of a set after an entity: the options the
// request states, with the identifier of that entity in the place of $skip, which
// has already counted. Under an order it is the position of the next entity. A space
// is written %20, which reads the same over MQTT, where a plus sign is one.
func staNextLink(path string, o staOptions, page staPage, size int, last string) string {
	if o.ordered() {
		last = itoa(page.skip + size)
	}
	var kept []string
	for _, pair := range o.stated {
		name, value, _ := strings.Cut(strings.TrimSpace(pair), "=")
		if name != "$skip" && name != "$skiptoken" {
			kept = append(kept, name+"="+strings.ReplaceAll(url.QueryEscape(value), "+", "%20"))
		}
	}
	return path + "?" + strings.Join(append(kept, "$skiptoken="+url.QueryEscape(last)), "&")
}

// expanded is an entity as the options ask for it: projected, and with each
// relation $expand names represented inline, whose nested options apply to it. A
// set states its count and its next page beside it, as clause 9.9.3.8 has it, and
// a relation to one entity is null when it leads to none.
func (o staOptions) expanded(ctx context.Context, set string, e staEntity) (staEntity, error) {
	out := o.project(e)
	if o.expand == nil {
		return out, nil
	}
	id, _ := e.attribute("id").(string)
	sel, _ := staSets[set].key(id)
	for _, x := range o.expand {
		name, target, own := x.relation.name, staSets[x.relation.target], x.options
		own.metadata = o.metadata
		related := staRelate[set+"/"+name]
		if related == nil {
			related, target = staSame, staSet{key: staNoKey, parts: staNone}
		}
		if own.count {
			total, err := own.counted(ctx, x.relation.target, target, related(sel))
			if err != nil {
				return nil, err
			}
			out = append(out, staAttr{name + "@count", total})
		}
		read, next, err := staCollect(ctx, x.relation.target, target, related(sel), own, staLink(set, id)+"/"+name)
		if err != nil {
			return nil, err
		}
		switch {
		case x.relation.many:
			out = append(out, staAttr{name, read})
		case len(read) > 0:
			out = append(out, staAttr{name, read[0]})
		default:
			out = append(out, staAttr{name, nil})
		}
		if x.relation.many && next != "" {
			out = append(out, staAttr{name + "@nextLink", next})
		}
	}
	return out, nil
}

// staCollect reads a page of a set into memory, each entity expanded once the
// rows are read, so that no query runs while another holds a connection. It
// answers the link of the next page, "" when there is none.
func staCollect(ctx context.Context, name string, set staSet, sel staSel, o staOptions, path string) (read []staEntity, next string, err error) {
	page, served, err := staPageOf(set, o)
	if err != nil {
		return nil, "", err
	}
	size := page.limit
	if served {
		page.limit++
	}
	read = []staEntity{}
	if err = o.read(ctx, name, set, sel, page, func(e staEntity) error { read = append(read, e); return nil }); err != nil {
		return nil, "", err
	}
	if served && len(read) > size {
		read = read[:size]
		last, _ := read[size-1].attribute("id").(string)
		next = staNextLink(path, o, page, size, last)
	}
	for i, e := range read {
		if read[i], err = o.expanded(ctx, name, e); err != nil {
			return nil, "", err
		}
	}
	return read, next, nil
}

// staWriteSet writes a page of the entities of a selection, each as a function
// projects it, as they are read, so memory is bounded whatever their number. One
// row more than a page the service limits is read, which tells whether a next
// page exists. An error before the first is answered with its status; one after
// it aborts the connection, since the status is sent and a document closed there
// would read as a complete set.
func staWriteSet(w http.ResponseWriter, r *http.Request, name string, set staSet, sel staSel, o staOptions, context string, as func(staEntity) staEntity) {
	page, served, err := staPageOf(set, o)
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	head := staEntity{}
	fail := func(err error) { httpErr(w, errStatus(err, 500), err.Error()) }
	if o.metadata != "none" {
		head = append(head, staAttr{"@context", context})
	}
	if o.count {
		total, err := o.counted(r.Context(), name, set, sel)
		if err != nil {
			fail(err)
			return
		}
		head = append(head, staAttr{"@count", total})
	}
	// The entities of a page are read before those related to them
	if o.expand != nil {
		read, next, err := staCollect(r.Context(), name, set, sel, o, r.URL.EscapedPath())
		if err != nil {
			fail(err)
			return
		}
		if head = append(head, staAttr{"value", read}); next != "" {
			head = append(head, staAttr{"@nextLink", next})
		}
		writeJSON(w, 200, head)
		return
	}
	size := page.limit
	if served {
		page.limit++
	}
	bw := bufio.NewWriterSize(w, 64*1024)
	n, last, next := 0, "", ""
	begin := func() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		b, _ := json.Marshal(head)
		if len(head) > 0 {
			bw.Write(b[:len(b)-1])
			bw.WriteString(`,"value":[`)
		} else {
			bw.WriteString(`{"value":[`)
		}
	}
	err = o.read(r.Context(), name, set, sel, page, func(e staEntity) error {
		if served && n == size {
			next = staNextLink(r.URL.EscapedPath(), o, page, size, last)
			return nil
		}
		b, err := json.Marshal(as(e))
		if err != nil {
			return err
		}
		if n == 0 {
			begin()
		} else {
			bw.WriteByte(',')
		}
		n++
		last, _ = e.attribute("id").(string)
		_, err = bw.Write(b)
		return err
	})
	if err != nil {
		if n == 0 {
			httpErr(w, errStatus(err, 500), err.Error())
			return
		}
		log.Printf("%s: aborted after %d entities: %v", r.URL.Path, n, err)
		panic(http.ErrAbortHandler)
	}
	if n == 0 {
		begin()
	}
	bw.WriteString("]")
	if next != "" {
		b, _ := json.Marshal(next)
		bw.WriteString(`,"@nextLink":` + string(b))
	}
	bw.WriteString("}")
	bw.Flush()
}

// attribute answers the value of a member of an entity.
func (e staEntity) attribute(name string) any {
	for _, a := range e {
		if a.name == name {
			return a.value
		}
	}
	return nil
}

// staContext is the context URL (clause 9.9.2.1): the metadata document, and in
// it what a document holds.
func staContext(of string) string { return staRoot + "$metadata#" + of }

// staWithin is an entity as a document of its own, which names its context.
func staWithin(context string, e staEntity) staEntity {
	return append(staEntity{{"@context", context}}, e...)
}

// staReference is the entity-id of an entity, as an association link is written.
func staReference(e staEntity) staEntity { return staEntity{{"@id", e.attribute("@id")}} }

// staRead answers a resource path: the service document, an entity set, an entity, the entities a
// relation leads to, 204 when it leads to at most one and there is none, their
// references ($ref), or an attribute of an entity, 204 when it has no value, in
// JSON or by its raw value ($value). A system query option the
// standard does not name is refused.
func staRead(w http.ResponseWriter, r *http.Request) {
	nothing := func() { httpErr(w, 404, "no such resource: "+r.PathValue("path")) }
	path := staSplit(r.PathValue("path"))
	if len(path) == 0 {
		staServiceDocument(w, r)
		return
	}
	t, err := staResolve(r.Context(), path)
	if none := errStaNothing(""); errors.As(err, &none) {
		httpErr(w, 404, err.Error())
		return
	} else if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	o, err := staQuery(t.set, r.URL.RawQuery)
	if err == nil {
		err = o.applies(t.many && len(t.rest) == 0 || len(t.rest) == 1 && t.rest[0] == "$ref" && t.many, len(t.rest) > 0)
	}
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	if o.metadata == "" && r.Context().Value(staBare{}) != nil {
		o.metadata = "none"
	}
	as, context := o.project, staContext(t.set)
	if !t.many {
		context += "/$entity"
	}
	// A reference is that of a relation, so it follows one
	if len(t.rest) == 1 && t.rest[0] == "$ref" && len(path) > 2 {
		as, t.rest, context = staReference, nil, staContext("$ref")
		if t.many {
			context = staContext("Collection($ref)")
		}
	}
	switch {
	case t.many && len(t.rest) == 0:
		staWriteSet(w, r, t.set, t.source, t.sel, o, context, as)
	case t.many:
		nothing()
	case len(t.rest) == 0 && t.one == nil:
		w.WriteHeader(204)
	case len(t.rest) == 0:
		one := as(t.one)
		if o.expand != nil {
			if one, err = o.expanded(r.Context(), t.set, t.one); err != nil {
				httpErr(w, errStatus(err, 500), err.Error())
				return
			}
		}
		if o.metadata != "none" {
			one = staWithin(context, one)
		}
		writeJSON(w, 200, one)
	default:
		staReadAttribute(w, t, nothing)
	}
}

// staReadAttribute answers an attribute of an entity (clauses 9.6.6 and 9.6.7).
func staReadAttribute(w http.ResponseWriter, t staTarget, nothing func()) {
	edm := ""
	for _, e := range staModel {
		for _, a := range e.attributes {
			if e.set == t.set && a.name == t.rest[0] {
				edm = staEdmType(a)
			}
		}
	}
	raw := len(t.rest) == 2 && t.rest[1] == "$value"
	if edm == "" || len(t.rest) > 1 && !raw {
		nothing()
		return
	}
	value := t.one.attribute(t.rest[0])
	if value == nil {
		w.WriteHeader(204)
		return
	}
	if !raw {
		writeJSON(w, 200, staEntity{{"@context", staContext(edm)}, {"value", value}})
		return
	}
	if text, ok := value.(string); ok {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte(text))
		return
	}
	b, err := json.Marshal(value)
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}
