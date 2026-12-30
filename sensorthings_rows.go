// The rows of the entity sets of the SensorThings service: each set is read by
// one or more SQL relations, which are counted and paged in the database.
package main

import (
	"context"
	"encoding/json"
	"strings"
)

// staPart is a SQL relation holding rows of an entity set, one for each entity,
// as #staSets selects them. keys are its columns that identify a row and order
// them, project what scan reads of a row, computed for the rows of a page alone.
// A relation of one collection names it in cid. id is the identifier of the entity
// of a row and attrs its attributes, in SQL over those columns: an instant as one,
// which its name with # after it marks as time, and any other as JSON. result# is
// the value of a result that is a number.
type staPart struct {
	id      string
	attrs   map[string]string
	cid     string
	rows    string
	args    []any
	keys    []string
	project string
	scan    func(Rows) (staEntity, error)
}

// staPage is the part of a set a request reads: the rows after an entity, less
// the first skip, limit of them, or all when limit is negative.
type staPage struct {
	after       *staSel
	skip, limit int
}

// staAll is the page that holds every row.
var staAll = staPage{limit: -1}

// statement is the SQL that reads a page of a part, and its arguments. The rows
// of a feature are read in the order of its identifier, so the condition on it
// alone, which the instants of the earlier features do not meet, is stated beside
// the one on the whole key.
func (p staPart) statement(page staPage) (string, []any) {
	order := " ORDER BY " + strings.Join(p.keys, ", ")
	if page.after == nil && page.limit < 0 && page.skip == 0 {
		return "SELECT " + p.project + " FROM (" + p.rows + ") r" + order, p.args
	}
	w := staWhere{args: append([]any{}, p.args...)}
	if a := page.after; a != nil {
		var marks []string
		for _, k := range p.keys {
			var v any
			mark := "$"
			switch k {
			case "cid":
				v = a.cid
			case "id", "fid":
				v = *a.fid
			case "name":
				v = *a.name
			case "t":
				v, mark = a.at, "CAST($ AS timestamptz)"
			}
			w.args = append(w.args, v)
			marks = append(marks, strings.ReplaceAll(mark, "$", "$"+itoa(len(w.args))))
		}
		w.conds = append(w.conds, p.keys[0]+" >= "+marks[0],
			"("+strings.Join(p.keys, ", ")+") > ("+strings.Join(marks, ", ")+")")
	}
	limit := ""
	if page.limit >= 0 {
		limit = " LIMIT " + itoa(page.limit)
	}
	if page.skip > 0 {
		limit += " OFFSET " + itoa(page.skip)
	}
	return "SELECT " + p.project + " FROM (SELECT * FROM (" + p.rows + ") k" + w.String() + order + limit + ") r" + order, w.args
}

// staCountRows is the number of rows of a part.
func staCountRows(ctx context.Context, p staPart) (n int, err error) {
	err = staEach(ctx, "SELECT count(*) FROM ("+p.rows+") r", p.args, func(rows Rows) error { return rows.Scan(&n) })
	return n, err
}

// staCount is the number of entities of a selection, whatever the page read.
func staCount(ctx context.Context, set staSet, sel staSel) (total int, err error) {
	parts, err := set.parts(ctx, sel)
	for i := 0; err == nil && i < len(parts); i++ {
		var n int
		n, err = staCountRows(ctx, parts[i])
		total += n
	}
	return total, err
}

// staReadPage reads a page of the entities of a selection, one part after
// another, in the order of the keys. A part is counted only when rows are
// skipped, to know how many the next one skips.
func staReadPage(ctx context.Context, set staSet, sel staSel, page staPage, emit staEmit) error {
	parts, err := set.parts(ctx, sel)
	if err != nil {
		return err
	}
	if page.after != nil {
		for i, p := range parts {
			if p.cid == page.after.cid {
				parts = parts[i:]
				break
			}
		}
	}
	for _, p := range parts {
		if page.limit == 0 {
			return nil
		}
		own := page
		if p.cid != "" && page.after != nil && p.cid != page.after.cid {
			own.after = nil
		}
		if page.skip > 0 && len(parts) > 1 {
			n, err := staCountRows(ctx, p)
			if err != nil {
				return err
			}
			if page.skip >= n {
				page.skip -= n
				continue
			}
			page.skip = 0
		}
		sql, args := p.statement(own)
		err := staEach(ctx, sql, args, func(rows Rows) error {
			e, err := p.scan(rows)
			if err != nil {
				return err
			}
			page.limit--
			if e == nil {
				return nil
			}
			return emit(e)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// staFeatureParts is a part for each collection of a selection, whose rows build
// makes from the collection, its columns as #featCols lists them, and the
// condition on its feature. It leaves out a collection build answers false for.
func staFeatureParts(ctx context.Context, sel staSel,
	build func(c staCollection, generic bool, w *staWhere) (staPart, bool)) (parts []staPart, err error) {
	cols, err := staCollections(ctx, sel)
	if err != nil {
		return nil, err
	}
	for _, c := range cols {
		w := &staWhere{}
		if sel.fid != nil {
			w.add("id=$", *sel.fid)
		}
		if p, ok := build(c, collectionGeneric(ctx, c.cid), w); ok {
			p.cid, p.args = c.cid, w.args
			parts = append(parts, p)
		}
	}
	return parts, nil
}

// staThings are the moving features of each collection, as Things.
func staThings(ctx context.Context, sel staSel) ([]staPart, error) {
	return staFeatureParts(ctx, sel, func(c staCollection, generic bool, w *staWhere) (staPart, bool) {
		if sel.last {
			w.add("getTimestamp(endInstant("+staObserved("trip")+"))=CAST($ AS timestamptz)", sel.at)
		}
		return staPart{
			rows: "SELECT " + featCols(generic) + ", trip FROM " + ident(c.cid) + w.String(),
			keys: []string{"id"}, project: "id, " + propSel(generic) + ", " + staInterpolation("trip"),
			id: staLit(c.cid+":") + " || id",
			attrs: map[string]string{"id": staText(staLit(c.cid+":") + " || id"),
				"name": staText(staThingNameSQL(c, generic)), "properties": staPropertiesSQL(generic),
				"interpolation": staText(staInterpolation("trip"))},
			scan: func(rows Rows) (staEntity, error) {
				var interpolation string
				fid, props, err := staScanFeature(rows, generic, &interpolation)
				return staNew("Things", staThingID(c.cid, fid), staAttr{"name", staThingName(c, fid, props)},
					staAttr{"properties", props}, staAttr{"interpolation", interpolation}), err
			}}, true
	})
}

// staPositions are the instants i of the temporal geometry of each feature, in
// time order, the last one alone when the selection asks for it. A collection
// whose values have no place (#staPlace) has none, since a HistoricalLocation
// links to at least one Location.
func staPositions(ctx context.Context, sel staSel,
	entity func(c staCollection, generic bool, p *staPart, place, encoding string)) ([]staPart, error) {
	return staFeatureParts(ctx, sel, func(c staCollection, generic bool, w *staWhere) (staPart, bool) {
		place, encoding, ok := staPlace(c)
		if !ok {
			return staPart{}, false
		}
		instants := "endInstant(" + staObserved("whole") + ")"
		if !sel.last {
			instants = "unnest(instants(" + staObservedIn("whole", c.typ, sel.window, w) + "))"
		}
		rows := "SELECT " + featCols(generic) + ", i, getTimestamp(i) AS t, ends FROM (SELECT " + featCols(generic) + ", ends, " +
			instants + " AS i FROM " + ident(c.cid) + staWhole("trip") + w.String() + ") s"
		at := &staWhere{args: w.args, conds: []string{"i IS NOT NULL"}}
		if sel.at != "" {
			at.add("getTimestamp(i)=CAST($ AS timestamptz)", sel.at)
		}
		w.args = at.args
		id := staLit(c.cid+":") + " || id || ':' || " + staKeyStamp("t")
		p := staPart{rows: rows + at.String(), keys: []string{"id", "t"}, id: id, attrs: map[string]string{"id": staText(id)}}
		entity(c, generic, &p, place, encoding)
		return p, true
	})
}

// staLocations are the places of those instants, as Locations.
func staLocations(ctx context.Context, sel staSel) ([]staPart, error) {
	return staPositions(ctx, sel, func(c staCollection, generic bool, p *staPart, place, encoding string) {
		p.project = "id, " + propSel(generic) + ", CAST(t AS text), " + encoding + ", " + place
		p.attrs["name"] = staText(staThingNameSQL(c, generic) + " || ' at ' || " + staStamp("t"))
		p.attrs["encodingType"] = staText(encoding)
		p.attrs["location"] = "CASE WHEN " + encoding + " = " + staLit(staWKT) + " THEN to_jsonb(CAST(" + place +
			" AS text)) ELSE CAST(" + place + " AS jsonb) END"
		p.scan = func(rows Rows) (staEntity, error) {
			var at string
			var enc, text *string
			fid, props, err := staScanFeature(rows, generic, &at, &enc, &text)
			if err != nil || enc == nil || text == nil {
				return nil, err
			}
			key, err := staInstantID(at)
			return staNew("Locations", staThingID(c.cid, fid)+":"+key,
				staAttr{"name", staThingName(c, fid, props) + " at " + rfc3339(at)},
				staAttr{"encodingType", *enc}, staAttr{"location", staLocation(*enc, *text)}), err
		}
	})
}

// staInterrupted is the SQL of whether the value of a row is interrupted after its
// instant, and staInterruptedSQL of the attribute that states it, which
// staUntilNext adds to those of an instant when it is.
const (
	staInterrupted    = "coalesce(t = ANY(ends), false)"
	staInterruptedSQL = "CASE WHEN t = ANY(ends) THEN to_jsonb(true) END"
)

func staUntilNext(interrupted bool, members ...staAttr) []staAttr {
	if interrupted {
		members = append(members, staAttr{"interruptedAfter", true})
	}
	return members
}

// staHistoricalLocations are those instants, as HistoricalLocations.
func staHistoricalLocations(ctx context.Context, sel staSel) ([]staPart, error) {
	return staPositions(ctx, sel, func(c staCollection, _ bool, p *staPart, _, _ string) {
		p.project = "id, CAST(t AS text), " + staInterrupted
		p.attrs["time"], p.attrs["time#"], p.attrs["interruptedAfter"] = "t", "time", staInterruptedSQL
		p.scan = func(rows Rows) (staEntity, error) {
			var fid int64
			var at string
			var interrupted bool
			if err := rows.Scan(&fid, &at, &interrupted); err != nil {
				return nil, err
			}
			key, err := staInstantID(at)
			return staNew("HistoricalLocations", staThingID(c.cid, fid)+":"+key, staUntilNext(interrupted, staAttr{"time", rfc3339(at)})...), err
		}
	})
}

// staSensors are the collections, each as the one Sensor of its Datastreams: a
// Datastream links to exactly one (Table 11), and a collection of moving features
// names none.
func staSensors(ctx context.Context, sel staSel) ([]staPart, error) {
	w := &staWhere{}
	w.add("coalesce(item_type,'')<>$", coverageItems)
	if sel.cid != "" {
		w.add("id=$", sel.cid)
	}
	return []staPart{{
		rows: "SELECT id AS cid, title, description FROM collections" + w.String(), args: w.args,
		keys: []string{"cid"}, project: "cid, coalesce(title,''), coalesce(description,'')", id: "cid",
		attrs: map[string]string{"id": staText("cid"), "name": staText("coalesce(NULLIF(title, ''), cid)"),
			"description": staText("description")},
		scan: func(rows Rows) (staEntity, error) {
			var cid, title, desc string
			if err := rows.Scan(&cid, &title, &desc); err != nil {
				return nil, err
			}
			if title == "" {
				title = cid
			}
			members := []staAttr{{"name", title}}
			if desc != "" {
				members = append(members, staAttr{"description", desc})
			}
			return staNew("Sensors", cid, members...), nil
		}}}, nil
}

// staObservedProperties are the property names of each collection, as the
// ObservedProperties the Datastreams of its features that carry them share. The
// store names no external definition of one, and the definition a resultType
// states is both that of the ObservedProperty and its entity-id (clause 8.6), so
// its definition is the URL of the entity.
func staObservedProperties(ctx context.Context, sel staSel) ([]staPart, error) {
	if !tpropertyStored(ctx) {
		return nil, nil
	}
	w := staProperties(sel)
	return []staPart{{
		rows: "SELECT cid, name FROM mf_tproperty" + w.String() + " GROUP BY cid, name", args: w.args,
		keys: []string{"cid", "name"}, project: "cid, name", id: "cid || ':' || name",
		attrs: map[string]string{"id": staText("cid || ':' || name"), "name": staText("name"),
			"definition": staText(staDefinition("cid || ':' || name"))},
		scan: func(rows Rows) (staEntity, error) {
			var cid, name string
			err := rows.Scan(&cid, &name)
			id := cid + ":" + name
			return staNew("ObservedProperties", id,
				staAttr{"name", name}, staAttr{"definition", staLink("ObservedProperties", id)}), err
		}}}, nil
}

// staDatastreams are the stored temporal properties, as Datastreams.
func staDatastreams(ctx context.Context, sel staSel) ([]staPart, error) {
	if !tpropertyStored(ctx) {
		return nil, nil
	}
	typ, w, columns := "CASE", staProperties(sel), staColumns(ctx)
	interpolation, first, last := "CASE", "CASE", "CASE"
	var held, values []string
	for _, c := range columns {
		interpolation += " WHEN " + c.col + " IS NOT NULL THEN " + staInterpolation(c.col)
		from, to := staPeriod(c.col)
		first += " WHEN " + c.col + " IS NOT NULL THEN " + from
		last += " WHEN " + c.col + " IS NOT NULL THEN " + to
		values = append(values, c.col)
		typ += " WHEN " + c.col + " IS NOT NULL THEN '" + c.typ + "'"
		held = append(held, c.col+" IS NOT NULL")
	}
	if held == nil {
		return nil, nil
	}
	interpolation, first, last = interpolation+" END", first+" END", last+" END"
	w.conds = append(w.conds, "("+strings.Join(held, " OR ")+")")
	component := "CASE typ"
	for _, c := range columns {
		component += " WHEN '" + c.typ + "' THEN '" + staResults[temporalTypeByName[c.typ].Base] + "'"
	}
	component = "(" + component + " END)"
	quantity, unit := component+" = 'Quantity'", "coalesce(uom, '')"
	id := "cid || ':' || fid || ':' || name"
	return []staPart{{
		rows: "SELECT cid, fid, name, uom, description, " + typ + " ELSE '' END AS typ, " +
			strings.Join(values, ", ") + " FROM mf_tproperty" + w.String(),
		args: w.args, keys: []string{"cid", "fid", "name"},
		project: "cid, fid, name, coalesce(uom,''), coalesce(description,''), typ, " + interpolation + ", CAST(" + first + " AS text), CAST(" + last + " AS text)", id: id,
		attrs: map[string]string{"id": staText(id), "name": staText("name"), "description": staText("description"),
			"interpolation":        staText(interpolation),
			"phenomenonTime":       "jsonb_build_object('start', " + staStamp(first) + ", 'end', " + staStamp(last) + ")",
			"phenomenonTime/start": first, "phenomenonTime/end": last,
			"properties": "CASE WHEN NOT " + quantity + " AND " + unit + " <> '' THEN jsonb_build_object('unitOfMeasure', uom) END",
			"resultType": "jsonb_build_object('type', " + component + ", 'label', name, 'definition', " +
				staDefinition("cid || ':' || name") + ") || CASE WHEN " + quantity + " THEN jsonb_build_object('uom', CASE " +
				"WHEN " + unit + " = '' THEN jsonb_build_object('href', " + staLit(staUnit("")["href"]) + ") " +
				"WHEN octet_length(uom) = 3 THEN jsonb_build_object('href', " + staLit(staUnitCode) + " || uom, 'label', uom) " +
				"ELSE jsonb_build_object('href', uom) END) ELSE '{}' END"},
		scan: func(rows Rows) (staEntity, error) {
			var cid, name, uom, desc, typ, interpolation string
			var first, last *string
			var fid int64
			if err := rows.Scan(&cid, &fid, &name, &uom, &desc, &typ, &interpolation, &first, &last); err != nil {
				return nil, err
			}
			component := staResults[temporalTypeByName[typ].Base]
			result := staEntity{{"type", component}, {"label", name},
				{"definition", staLink("ObservedProperties", cid+":"+name)}}
			members := []staAttr{{"name", name}}
			if desc != "" {
				members = append(members, staAttr{"description", desc})
			}
			if component == "Quantity" {
				result = append(result, staAttr{"uom", staUnit(uom)})
			}
			members = append(members, staAttr{"resultType", result})
			if first != nil && last != nil {
				members = append(members, staAttr{"phenomenonTime", map[string]string{"start": rfc3339(*first), "end": rfc3339(*last)}})
			}
			// A Count carries no unit, so one the store states is kept beside it
			if component != "Quantity" && uom != "" {
				members = append(members, staAttr{"properties", map[string]string{"unitOfMeasure": uom}})
			}
			members = append(members, staAttr{"interpolation", interpolation})
			return staNew("Datastreams", staThingID(cid, fid)+":"+name, members...), nil
		}}}, nil
}

// staObservations are the instants of the stored temporal properties, as
// Observations, in the order of their Datastreams and of time.
func staObservations(ctx context.Context, sel staSel) ([]staPart, error) {
	if !tpropertyStored(ctx) {
		return nil, nil
	}
	w := staProperties(sel)
	stored := len(w.conds)
	if sel.at != "" {
		w.add("getTimestamp(i)=CAST($ AS timestamptz)", sel.at)
	}
	at := staWhere{conds: w.conds[stored:]}
	var each []string
	for _, c := range staColumns(ctx) {
		conds := strings.Join(append([]string{c.col + " IS NOT NULL"}, w.conds[:stored]...), " AND ")
		each = append(each, "SELECT cid, fid, name, '"+temporalTypeByName[c.typ].Base+"' AS base, getTimestamp(i) AS t, "+
			"CAST(getValue(i) AS text) AS v, ends FROM (SELECT cid, fid, name, ends, unnest(instants("+staObservedIn("whole", c.typ, sel.window, w)+")) AS i "+
			"FROM mf_tproperty"+staWhole(c.col)+" WHERE "+conds+") "+c.col+at.String())
	}
	if each == nil {
		return nil, nil
	}
	id := "cid || ':' || fid || ':' || name || ':' || " + staKeyStamp("t")
	number := "CASE WHEN base IN ('int4', 'int8', 'float8') THEN CAST(v AS numeric) END"
	return []staPart{{
		id: id, attrs: map[string]string{"id": staText(id), "phenomenonTime": "t", "phenomenonTime#": "time", "result#": number,
			"result": "CASE WHEN base = 'bool' THEN CAST(v AS jsonb) ELSE to_jsonb(v) END", "interruptedAfter": staInterruptedSQL},
		rows: strings.Join(each, " UNION ALL "), args: w.args,
		keys: []string{"cid", "fid", "name", "t"}, project: "cid, fid, name, base, CAST(t AS text), v, " + staInterrupted,
		scan: func(rows Rows) (staEntity, error) {
			var cid, name, base, t, v string
			var fid int64
			var interrupted bool
			if err := rows.Scan(&cid, &fid, &name, &base, &t, &v, &interrupted); err != nil {
				return nil, err
			}
			key, err := staInstantID(t)
			return staNew("Observations", staThingID(cid, fid)+":"+name+":"+key,
				staUntilNext(interrupted, staAttr{"phenomenonTime", map[string]string{"start": rfc3339(t)}},
					staAttr{"result", staResult(base, v)})...), err
		}}}, nil
}

// staNone are the rows of the sets of the entity types the store holds none of.
func staNone(context.Context, staSel) ([]staPart, error) { return nil, nil }

// project keeps of an entity what $select names, in the order of the model,
// and writes the metadata $format asks for: full keeps the entity-id and every
// navigation link, minimal and none leave out what a client computes from the
// data model.
func (o staOptions) project(e staEntity) staEntity {
	if o.paths == nil && (o.metadata == "" || o.metadata == "full") {
		return e
	}
	chosen := map[string][][]string{}
	for _, p := range o.paths {
		chosen[p[0]] = append(chosen[p[0]], p[1:])
	}
	var out staEntity
	for _, a := range e {
		name, link := strings.CutSuffix(a.name, "@navigationLink")
		computed := link || a.name == "@id"
		if computed && (o.metadata == "minimal" || o.metadata == "none") {
			continue
		}
		subs, stated := chosen[name]
		switch {
		case o.distinct && computed:
		case o.paths == nil || a.name == "@id":
			out = append(out, a)
		case stated && link:
			out = append(out, a)
		case stated:
			if v, ok := staMembers(a.value, subs); ok {
				out = append(out, staAttr{a.name, v})
			}
		}
	}
	return out
}

// staMembers keeps of a JSON value the members the paths lead to, all of it when
// one path ends there, and answers false when it has none of them.
func staMembers(value any, paths [][]string) (any, bool) {
	next := map[string][][]string{}
	for _, p := range paths {
		if len(p) == 0 {
			return value, true
		}
		next[p[0]] = append(next[p[0]], p[1:])
	}
	b, err := json.Marshal(value)
	var object map[string]json.RawMessage
	if err != nil || json.Unmarshal(b, &object) != nil {
		return nil, false
	}
	out := map[string]any{}
	for name, rest := range next {
		if member, ok := object[name]; ok {
			if v, ok := staMembers(member, rest); ok {
				out[name] = v
			}
		}
	}
	return out, len(out) > 0
}
