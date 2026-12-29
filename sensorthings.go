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

// confSTADataModel is the conformance class A.4, the core data model.
const confSTADataModel = "http://www.opengis.net/spec/sensorthings/2.0/conf-class/datamodel/core"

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
}

// staEmit receives the entities a reader reads, one at a time.
type staEmit func(staEntity) error

// staEntityType is an entity type of the data model: the entity set that holds
// its entities, its attributes and its relations. #staModel states them all as
// tools/stamodel reads them from the standard.
type staEntityType struct {
	set, name  string
	attributes []staAttribute
	relations  []staRelation
}

// staAttribute is an attribute of an entity type, its data type as the standard
// names it, and whether every entity has it.
type staAttribute struct {
	name, typ string
	required  bool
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

// staSet is one entity set: how the identifier of an entity selects it, and how
// the entities of a selection are read.
type staSet struct {
	key  func(id string) (staSel, bool)
	read func(ctx context.Context, sel staSel, emit staEmit) error
}

// staSets are the entity sets of the core data model. A collection of moving
// features states no feature of interest, whose relations are all optional, so
// the sets of Features and of FeatureTypes are empty.
var staSets = map[string]staSet{
	"Things":              {staThingKey, staReadThings},
	"Locations":           {staInstantKey, staReadLocations},
	"HistoricalLocations": {staInstantKey, staReadHistoricalLocations},
	"Datastreams":         {staDatastreamKey, staReadDatastreams},
	"Sensors":             {staSensorKey, staReadSensors},
	"ObservedProperties":  {staObservedPropertyKey, staReadObservedProperties},
	"Observations":        {staObservationKey, staReadObservations},
	"Features":            {staNoKey, staReadNone},
	"FeatureTypes":        {staNoKey, staReadNone},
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
	var p struct {
		Name any `json:"name"`
	}
	if json.Unmarshal(props, &p) == nil {
		if s, ok := p.Name.(string); ok && s != "" {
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

// staReadThings reads the moving features of each collection as Things.
func staReadThings(ctx context.Context, sel staSel, emit staEmit) error {
	cols, err := staCollections(ctx, sel)
	if err != nil {
		return err
	}
	for _, c := range cols {
		generic := collectionGeneric(ctx, c.cid)
		var w staWhere
		if sel.fid != nil {
			w.add("id=$", *sel.fid)
		}
		if sel.last {
			w.add("getTimestamp(endInstant("+staObserved("trip")+"))=CAST($ AS timestamptz)", sel.at)
		}
		err := staEach(ctx, "SELECT id, "+propSel(generic)+" FROM "+ident(c.cid)+w.String()+" ORDER BY id", w.args,
			func(rows Rows) error {
				fid, props, err := staScanFeature(rows, generic)
				if err != nil {
					return err
				}
				return emit(staNew("Things", staThingID(c.cid, fid),
					staAttr{"name", staThingName(c, fid, props)}, staAttr{"properties", props}))
			})
		if err != nil {
			return err
		}
	}
	return nil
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

// staReadPositions reads the instants of the temporal geometry of each feature a
// selection takes, in time order, with the place of each when asked for it.
func staReadPositions(ctx context.Context, sel staSel, places bool,
	emit func(c staCollection, fid int64, props json.RawMessage, at, encoding, place string) error) error {
	cols, err := staCollections(ctx, sel)
	if err != nil {
		return err
	}
	for _, c := range cols {
		place, encoding, ok := staPlace(c)
		if !ok {
			continue
		}
		if !places {
			place, encoding = "''", "''"
		}
		generic := collectionGeneric(ctx, c.cid)
		instants := "unnest(instants(" + staObserved("trip") + "))"
		if sel.last {
			instants = "endInstant(" + staObserved("trip") + ")"
		}
		var w, wt staWhere
		if sel.fid != nil {
			w.add("id=$", *sel.fid)
		}
		wt.args = w.args
		if sel.at != "" {
			wt.add("getTimestamp(i)=CAST($ AS timestamptz)", sel.at)
		}
		sql := "SELECT id, " + propSel(generic) + ", CAST(getTimestamp(i) AS text), " + encoding + ", " + place +
			" FROM (SELECT " + featCols(generic) + ", " + instants + " AS i FROM " + ident(c.cid) + w.String() + ") s" +
			wt.String() + " ORDER BY id, getTimestamp(i)"
		err := staEach(ctx, sql, wt.args, func(rows Rows) error {
			var at, enc, p *string
			fid, props, err := staScanFeature(rows, generic, &at, &enc, &p)
			if err != nil || at == nil || enc == nil || p == nil {
				return err
			}
			return emit(c, fid, props, *at, *enc, *p)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// staReadLocations reads the place of each instant of the features as a Location.
func staReadLocations(ctx context.Context, sel staSel, emit staEmit) error {
	return staReadPositions(ctx, sel, true,
		func(c staCollection, fid int64, props json.RawMessage, at, encoding, place string) error {
			key, err := staInstantID(at)
			if err != nil {
				return err
			}
			return emit(staNew("Locations", staThingID(c.cid, fid)+":"+key,
				staAttr{"name", staThingName(c, fid, props) + " at " + rfc3339(at)},
				staAttr{"encodingType", encoding}, staAttr{"location", staLocation(encoding, place)}))
		})
}

// staReadHistoricalLocations reads each instant of the features as a
// HistoricalLocation. A collection whose values have no place (#staPlace) has
// none, since each links to at least one Location.
func staReadHistoricalLocations(ctx context.Context, sel staSel, emit staEmit) error {
	return staReadPositions(ctx, sel, false,
		func(c staCollection, fid int64, _ json.RawMessage, at, _, _ string) error {
			key, err := staInstantID(at)
			if err != nil {
				return err
			}
			return emit(staNew("HistoricalLocations", staThingID(c.cid, fid)+":"+key, staAttr{"time", rfc3339(at)}))
		})
}

// staReadSensors reads each collection as the one Sensor of its Datastreams: a
// Datastream links to exactly one (Table 11), and a collection of moving features
// names none.
func staReadSensors(ctx context.Context, sel staSel, emit staEmit) error {
	cols, err := staCollections(ctx, sel)
	if err != nil {
		return err
	}
	for _, c := range cols {
		members := []staAttr{{"name", c.title}}
		if c.desc != "" {
			members = append(members, staAttr{"description", c.desc})
		}
		if err := emit(staNew("Sensors", c.cid, members...)); err != nil {
			return err
		}
	}
	return nil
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

// staReadObservedProperties reads each property name of a collection as an
// ObservedProperty, which the Datastreams of its features that carry it share.
// The store names no external definition of it, and the definition a resultType
// states is both that of the ObservedProperty and its entity-id (clause 8.6), so
// its definition is the URL of the entity.
func staReadObservedProperties(ctx context.Context, sel staSel, emit staEmit) error {
	if !tpropertyStored(ctx) {
		return nil
	}
	w := staProperties(sel)
	return staEach(ctx, "SELECT cid, name FROM mf_tproperty"+w.String()+" GROUP BY cid, name ORDER BY cid, name", w.args,
		func(rows Rows) error {
			var cid, name string
			if err := rows.Scan(&cid, &name); err != nil {
				return err
			}
			id := cid + ":" + name
			return emit(staNew("ObservedProperties", id,
				staAttr{"name", name}, staAttr{"definition", staLink("ObservedProperties", id)}))
		})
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
	var out []staColumn
	for _, c := range tPropValueColumnNames() {
		rows, err := db.Query(ctx, "SELECT "+c.name+" FROM mf_tproperty LIMIT 0")
		if err != nil {
			continue
		}
		rows.Close()
		out = append(out, staColumn{c.name, c.typ})
	}
	return out
}

// staUnit is the uom of a Quantity: a reference to the unit the store states, the
// URI itself, or for a common code of UN/CEFACT its entry in the vocabulary
// UN/CEFACT publishes. A property stating no unit has one that is not known,
// which SWE Common writes as the nil value of that meaning.
func staUnit(uom string) map[string]string {
	switch {
	case uom == "":
		return map[string]string{"href": "http://www.opengis.net/def/nil/OGC/0/unknown"}
	case len(uom) == 3:
		return map[string]string{"href": "https://vocabulary.uncefact.org/UnitMeasureCode#" + uom, "label": uom}
	}
	return map[string]string{"href": uom}
}

// staReadDatastreams reads each stored temporal property as a Datastream.
func staReadDatastreams(ctx context.Context, sel staSel, emit staEmit) error {
	if !tpropertyStored(ctx) {
		return nil
	}
	typ := "CASE"
	for _, c := range staColumns(ctx) {
		typ += " WHEN " + c.col + " IS NOT NULL THEN '" + c.typ + "'"
	}
	typ += " ELSE '' END"
	w := staProperties(sel)
	return staEach(ctx, "SELECT cid, fid, name, coalesce(uom,''), coalesce(description,''), "+typ+
		" FROM mf_tproperty"+w.String()+" ORDER BY cid, fid, name", w.args,
		func(rows Rows) error {
			var cid, name, uom, desc, typ string
			var fid int64
			if err := rows.Scan(&cid, &fid, &name, &uom, &desc, &typ); err != nil {
				return err
			}
			t := temporalTypeByName[typ]
			if t == nil {
				return nil
			}
			result := staEntity{{"type", staResults[t.Base]}, {"label", name},
				{"definition", staLink("ObservedProperties", cid+":"+name)}}
			members := []staAttr{{"name", name}}
			if desc != "" {
				members = append(members, staAttr{"description", desc})
			}
			if staResults[t.Base] == "Quantity" {
				result = append(result, staAttr{"uom", staUnit(uom)})
			}
			members = append(members, staAttr{"resultType", result})
			// A Count carries no unit, so one the store states is kept beside it
			if staResults[t.Base] != "Quantity" && uom != "" {
				members = append(members, staAttr{"properties", map[string]string{"unitOfMeasure": uom}})
			}
			return emit(staNew("Datastreams", staThingID(cid, fid)+":"+name, members...))
		})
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

// staReadObservations reads each instant of the stored temporal properties as an
// Observation, in the order of their Datastreams and of time.
func staReadObservations(ctx context.Context, sel staSel, emit staEmit) error {
	if !tpropertyStored(ctx) {
		return nil
	}
	w := staProperties(sel)
	var parts []string
	for _, c := range staColumns(ctx) {
		conds := strings.Join(append([]string{c.col + " IS NOT NULL"}, w.conds...), " AND ")
		parts = append(parts, "SELECT cid, fid, name, '"+temporalTypeByName[c.typ].Base+"' AS base, getTimestamp(i) AS t, "+
			"CAST(getValue(i) AS text) AS v FROM (SELECT cid, fid, name, unnest(instants("+staObserved(c.col)+")) AS i "+
			"FROM mf_tproperty WHERE "+conds+") "+c.col)
	}
	if len(parts) == 0 {
		return nil
	}
	at := staWhere{args: w.args}
	if sel.at != "" {
		at.add("t=CAST($ AS timestamptz)", sel.at)
	}
	return staEach(ctx, "SELECT cid, fid, name, base, CAST(t AS text), v FROM ("+strings.Join(parts, " UNION ALL ")+") o"+
		at.String()+" ORDER BY cid, fid, name, t", at.args,
		func(rows Rows) error {
			var cid, name, base, t, v string
			var fid int64
			if err := rows.Scan(&cid, &fid, &name, &base, &t, &v); err != nil {
				return err
			}
			key, err := staInstantID(t)
			if err != nil {
				return err
			}
			return emit(staNew("Observations", staThingID(cid, fid)+":"+name+":"+key,
				staAttr{"phenomenonTime", map[string]string{"start": rfc3339(t)}},
				staAttr{"result", staResult(base, v)}))
		})
}

// staReadNone reads the sets of the entity types the store holds none of.
func staReadNone(context.Context, staSel, staEmit) error { return nil }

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
			t.source, t.sel = staSet{key: staNoKey, read: staReadNone}, staSel{}
		}
	}
}

// staOne reads the entity a selection identifies, nil when there is none.
func staOne(ctx context.Context, set staSet, sel staSel) (one staEntity, err error) {
	err = set.read(ctx, sel, func(e staEntity) error {
		if one == nil {
			one = e
		}
		return nil
	})
	return one, err
}

// staWriteSet writes the entities of a selection, each as a function projects it, as they are read, so memory is
// bounded whatever their number. An error before the first is answered with its
// status; one after it aborts the connection, since the status is sent and a
// document closed there would read as a complete set.
func staWriteSet(w http.ResponseWriter, r *http.Request, set staSet, sel staSel, context string, as func(staEntity) staEntity) {
	bw := bufio.NewWriterSize(w, 64*1024)
	n := 0
	begin := func() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		c, _ := json.Marshal(context)
		bw.WriteString(`{"@context":` + string(c) + `,"value":[`)
	}
	err := set.read(r.Context(), sel, func(e staEntity) error {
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
	bw.WriteString("]}")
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

func staWhole(e staEntity) staEntity { return e }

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
// JSON or by its raw value ($value). A system query option is refused, since this
// tier evaluates none: an answer that ignored a $filter would not be the one asked.
func staRead(w http.ResponseWriter, r *http.Request) {
	for k := range r.URL.Query() {
		if strings.HasPrefix(k, "$") {
			httpErr(w, 501, "the query option "+k+" is not implemented")
			return
		}
	}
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
	as, context := staWhole, staContext(t.set)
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
		staWriteSet(w, r, t.source, t.sel, context, as)
	case t.many:
		nothing()
	case len(t.rest) == 0 && t.one == nil:
		w.WriteHeader(204)
	case len(t.rest) == 0:
		writeJSON(w, 200, staWithin(context, as(t.one)))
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
