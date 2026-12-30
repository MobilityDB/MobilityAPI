// MobilityAPI-go — a thin, compiled OGC API – Moving Features tier over
// MobilityDB, built for very large databases and the lakehouse direction:
//   - streaming responses (the FeatureCollection is written row-by-row from a
//     server-side cursor, so memory is bounded regardless of result size);
//   - keyset pagination (WHERE id > :after) with OGC next links — no OFFSET;
//   - index-using spatial/temporal filters (bbox, datetime) pushed to the
//     MobilityDB GiST index by the functions behind the && operator;
//   - a streaming NDJSON bulk-export endpoint the lake (DuckDB / MobilityDuck /
//     Spark) can ingest directly.
//
// All temporal work and (de)serialization run in MobilityDB (asMFJSON,
// atTime, tgeompointFromMFJSON); the tier holds no MEOS (no cgo, no PyMEOS).
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/parquet-go/parquet-go"
)

var (
	db           Backend
	defaultLimit = envInt("MFAPI_DEFAULT_LIMIT", 100)
	maxLimit     = envInt("MFAPI_MAX_LIMIT", 10000)
	exportBatch  = envInt("MFAPI_EXPORT_LIMIT", 0)        // 0 = unbounded stream
	parquetRG    = envInt("MFAPI_PARQUET_ROWGROUP", 1024) // rows per Parquet row group (bounds export memory)
)

// OGC <-> MobilityDB conventions (assessed against live MobilityDB):
// crs is "EPSG:<n>" vs the URN.
//
// The step function is "Step" on both sides. OGC API - Moving Features Part 1
// names it so in each of the two places it constrains an interpolation —
// `motionCurve` (Discrete/Step/Linear/Quadratic/Cubic, what a temporal geometry
// takes) and `temporalPrimitiveValue` (Discrete/Step/Linear/Regression).
//
// ⛔ THE ADMITTED SET IS THE STANDARD'S, AND IT IS CLOSED. "Stepwise" is the
// older MF-JSON encoding extension's word for the step function and appears
// nowhere in Part 1, so it is not a name a conformant client writes and the tier
// does not answer to it.
var ogc2mdbInterp = map[string]string{"Linear": "Linear", "Step": "Step", "Discrete": "Discrete"}

// ogcOnlyInterp is what the standard names and MobilityDB does not carry: the
// two curve fits a temporal geometry may ask for and the regression a temporal
// property may. A request for one is a request the tier understands and cannot
// serve, which is a different answer from one it does not understand.
var ogcOnlyInterp = map[string]bool{"Quadratic": true, "Cubic": true, "Regression": true}

// statusErr is an error that names the status a client is owed for it, so a
// refusal keeps its meaning through the call that reports it.
type statusErr struct {
	code int
	msg  string
}

func (e statusErr) Error() string { return e.msg }

// errStatus answers the status an error names, or def when it names none.
func errStatus(err error, def int) int {
	var se statusErr
	if errors.As(err, &se) {
		return se.code
	}
	return def
}

// mdbInterp answers the MobilityDB token for an OGC interpolation. A name the
// standard admits and this tier does not carry is 501; a name the standard does
// not admit at all is 400. The two are different answers and a client can act on
// the difference.
func mdbInterp(s string) (string, error) {
	if m, ok := ogc2mdbInterp[s]; ok {
		return m, nil
	}
	if ogcOnlyInterp[s] {
		return "", statusErr{501, fmt.Sprintf("interpolation %q is not carried by MobilityDB; "+
			"this tier serves Discrete, Step and Linear", s)}
	}
	return "", statusErr{400, fmt.Sprintf("interpolation %q is not one the standard names; "+
		"a temporal geometry takes Discrete, Step, Linear, Quadratic or Cubic, "+
		"and a temporal property value takes Discrete, Step, Linear or Regression", s)}
}

var epsgName = regexp.MustCompile(`"name":\s*"EPSG:(\d+)"`)

// ogcify turns what MobilityDB writes into what the standard names. The
// interpolation needs nothing: MobilityDB's "Step" is already the token both
// `motionCurve` and `temporalPrimitiveValue` enumerate.
func ogcify(s string) string {
	s = rfc3339In(s)
	return epsgName.ReplaceAllString(s, `"name":"urn:ogc:def:crs:EPSG::$1"`)
}

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, e := strconv.Atoi(v); e == nil {
			return n
		}
	}
	return def
}

func main() {
	emit := flag.String("emit", "", "write one sample document per resource into this directory, then exit")
	flag.Parse()

	dsn := os.Getenv("MFAPI_DSN")
	if dsn == "" {
		dsn = "postgres:///mfapi_demo?host=/tmp&port=5432&user=esteban"
	}
	var err error
	db, err = openBackend(dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if err := db.Ping(context.Background()); err != nil {
		log.Fatal("db ping: ", err)
	}

	// The samples are written by the service, through the routing table it
	// serves, so they are what the code answers rather than an illustration of
	// it. See samples.go.
	if *emit != "" {
		if err := emitSamples(*emit); err != nil {
			log.Fatal("emitting samples: ", err)
		}
		log.Printf("sample documents written to %s", *emit)
		return
	}

	if broker := os.Getenv("MFAPI_MQTT_BROKER"); broker != "" {
		if _, err := startMQTTIngest(broker, "mfapi-"+strconv.Itoa(os.Getpid())); err != nil {
			log.Printf("MQTT ingestion disabled: %v", err)
		} else {
			log.Printf("MQTT ingestion on %s (topic mfapi/<cid>/<fid>/<pname>)", broker)
		}
	}

	if address := os.Getenv("MFAPI_MQTT_LISTEN"); address != "" {
		broker, err := startStaMQTT(address)
		if err != nil {
			log.Fatal("SensorThings API over MQTT: ", err)
		}
		defer broker.stop()
		log.Printf("SensorThings API over MQTT on %s", broker.listener.Address())
	}

	mux := newMux()

	addr := ":" + strconv.Itoa(envInt("MFAPI_PORT", 8088))
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second}
	// streaming/export responses can be long-lived: no WriteTimeout (use ctx).
	go func() {
		log.Printf("MobilityAPI-go on %s (pool max=%d, default/max limit=%d/%d) — streaming, keyset-paged, lakehouse-ready", addr, envInt("MFAPI_MAXCONNS", 16), defaultLimit, maxLimit)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
	log.Println("shut down")
}

// The conformance classes the tier declares at /conformance, beside
// #coverageConformance and #edrConformance.
const (
	confMFCommon          = "http://www.opengis.net/spec/ogcapi-movingfeatures-1/1.0/conf/common"
	confMFCollection      = "http://www.opengis.net/spec/ogcapi-movingfeatures-1/1.0/conf/mf-collection"
	confMovingFeatures    = "http://www.opengis.net/spec/ogcapi-movingfeatures-1/1.0/conf/movingfeatures"
	confCommonCore        = "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/core"
	confCommonLanding     = "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/landing-page"
	confCommonCollections = "https://www.opengis.net/spec/ogcapi-common-2/1.0/conf/collections"
)

// relConformance is the relation type OGC API - Common - Part 1 gives the link
// from the landing page to the conformance declaration.
const relConformance = "http://www.opengis.net/def/rel/ogc/1.0/conformance"

// extension marks a route that is a requirement of no class the tier declares:
// a MobilityAPI extension, which the API definition names as one and which
// changes no answer a declared class defines.
const extension = ""

// route is one operation the service serves: the method and path it is routed
// by, its handler, and the declared conformance class it is a requirement of,
// or #extension.
type route struct {
	method, path string
	handler      http.HandlerFunc
	class        string
}

// routeTable is every operation the service serves. newMux routes by it and
// apiDoc marks each operation of the API definition by it, so what is served,
// what is described and what each route answers to are one list.
func routeTable() []route {
	rs := []route{
		{"GET", "/health", health, extension},
		{"GET", "/", landing, confCommonLanding},
		{"GET", "/api", apiDoc, confCommonLanding},
		{"GET", "/conformance", conformance, confCommonLanding},
		{"GET", "/collections", listCollections, confMFCollection},
		{"POST", "/collections", postCollection, confMFCollection},
		{"GET", "/collections/{cid}", getCollection, confMFCollection},
		{"PUT", "/collections/{cid}", putCollection, confMFCollection},
		{"DELETE", "/collections/{cid}", deleteCollection, confMFCollection},
		// The animated map and the fleet dashboard read these two.
		{"GET", "/collections/{cid}/trajectories", trajectories, extension},
		{"GET", "/collections/{cid}/timeseries", timeseries, extension},
		{"GET", "/collections/{cid}/items", streamItems, confMovingFeatures},
		{"POST", "/collections/{cid}/items", postItem, confMovingFeatures},
		{"GET", "/collections/{cid}/items/{fid}", getItem, confMovingFeatures},
		{"PUT", "/collections/{cid}/items/{fid}", putItem, extension},
		{"DELETE", "/collections/{cid}/items/{fid}", deleteItem, confMovingFeatures},
		// The lakehouse bulk feed (NDJSON | Parquet) and the bulk ingest of a
		// real-time fleet feed.
		{"GET", "/collections/{cid}/export", export, extension},
		{"POST", "/collections/{cid}/bulk", bulkIngest, extension},
		// OGC API - Coverages - Part 1: a raster collection's coverage and its fields.
		{"GET", "/collections/{cid}/coverage", getCoverage, coverageConfBase + "core"},
		{"GET", "/collections/{cid}/schema", coverageSchema, coverageConfBase + "core"},
		// The sub-resources of a moving feature.
		{"GET", "/collections/{cid}/items/{fid}/tgsequence", tgSequence, confMovingFeatures},
		{"POST", "/collections/{cid}/items/{fid}/tgsequence", postTgSequence, confMovingFeatures},
		{"DELETE", "/collections/{cid}/items/{fid}/tgsequence/{tgid}", deleteTgSequence, confMovingFeatures},
		{"GET", "/collections/{cid}/items/{fid}/tgsequence/{tgid}/{qtype}", tgSequenceQuery, confMovingFeatures},
		{"GET", "/collections/{cid}/items/{fid}/tproperties", listTProperties, confMovingFeatures},
		{"POST", "/collections/{cid}/items/{fid}/tproperties", postTProperties, confMovingFeatures},
		{"GET", "/collections/{cid}/items/{fid}/tproperties/{pname}", getTProperty, confMovingFeatures},
		{"POST", "/collections/{cid}/items/{fid}/tproperties/{pname}", postTPropertyValues, confMovingFeatures},
		{"DELETE", "/collections/{cid}/items/{fid}/tproperties/{pname}", deleteTProperty, confMovingFeatures},
		{"DELETE", "/collections/{cid}/items/{fid}/tproperties/{pname}/{tvid}", deleteTPropertyValue, confMovingFeatures},
		// Continuous queries on a temporal property, their results delivered
		// over Server-Sent Events: a MobilityAPI extension following the Stream
		// proposal for Moving Features (CONFORMANCE.md), which OGC holds no
		// draft of, so no class is claimed for them.
		{"POST", "/collections/{cid}/items/{fid}/tproperties/{pname}/queries", postQuery, extension},
		{"GET", "/collections/{cid}/items/{fid}/tproperties/{pname}/queries", listQueries, extension},
		{"GET", "/collections/{cid}/items/{fid}/tproperties/{pname}/queries/{qid}", getQuery, extension},
		{"GET", "/collections/{cid}/items/{fid}/tproperties/{pname}/queries/{qid}/stream", streamQuery, extension},
		// The results of a continuous query over a WebSocket, beside the
		// Server-Sent Events
		{"GET", "/collections/{cid}/items/{fid}/tproperties/{pname}/queries/{qid}/ws", websocketQuery, extension},
		{"DELETE", "/collections/{cid}/items/{fid}/tproperties/{pname}/queries/{qid}", deleteQuery, extension},
		// Live ingestion: a producer pushes records the live queries process.
		{"POST", "/collections/{cid}/items/{fid}/tproperties/{pname}/ingest", ingestProperty, extension},
		// A continuous query streaming the moving feature's position, the feed of
		// an animated map, which no requirement of the Stream proposal states.
		{"POST", "/collections/{cid}/items/{fid}/tgsequence/queries", postGeometryQuery, extension},
		{"GET", "/collections/{cid}/items/{fid}/tgsequence/queries", listGeometryQueries, extension},
		{"GET", "/collections/{cid}/items/{fid}/tgsequence/queries/{qid}", getQuery, extension},
		{"GET", "/collections/{cid}/items/{fid}/tgsequence/queries/{qid}/stream", streamQuery, extension},
		{"GET", "/collections/{cid}/items/{fid}/tgsequence/queries/{qid}/ws", websocketQuery, extension},
		{"DELETE", "/collections/{cid}/items/{fid}/tgsequence/queries/{qid}", deleteQuery, extension},
		// The same over every moving feature of a collection, each position
		// carrying the identifier of its feature: the feed of a map of a fleet.
		{"POST", "/collections/{cid}/tgsequence/queries", postCollectionGeometryQuery, extension},
		{"GET", "/collections/{cid}/tgsequence/queries", listCollectionGeometryQueries, extension},
		{"GET", "/collections/{cid}/tgsequence/queries/{qid}", getQuery, extension},
		{"GET", "/collections/{cid}/tgsequence/queries/{qid}/stream", streamQuery, extension},
		{"GET", "/collections/{cid}/tgsequence/queries/{qid}/ws", websocketQuery, extension},
		{"DELETE", "/collections/{cid}/tgsequence/queries/{qid}", deleteQuery, extension},
		// OGC SensorThings API: the data model, and every resource path over it
		{"GET", "/v2.0", staServiceDocument, confSTAHTTP},
		{"GET", "/v2.0/$metadata", staMetadataDocument, confSTARead},
		{"GET", "/v2.0/{path...}", staRead, confSTARead},
	}
	// OGC API - EDR: the queries of a collection (#edrCollectionQuery), the
	// instances of a raster collection, one per period, and the queries of each.
	for _, q := range edrQueries {
		rs = append(rs, route{"GET", "/collections/{cid}/" + q.name, edrCollectionQuery(q.name), edrConformance})
	}
	rs = append(rs, route{"GET", "/collections/{cid}/instances", listInstances, edrConformance},
		route{"GET", "/collections/{cid}/instances/{iid}", getInstance, edrConformance})
	for _, q := range edrQueries {
		rs = append(rs, route{"GET", "/collections/{cid}/instances/{iid}/" + q.name, edrQuery(q.name),
			edrConformance})
	}
	return rs
}

// The OpenAPI specification extensions by which the API definition marks an
// operation: the declared conformance class it is a requirement of, or that it
// is a MobilityAPI extension.
const (
	xConformanceClass = "x-conformance-class"
	xExtension        = "x-mobilityapi-extension"
)

// markOperations marks every operation of the API definition's paths with the
// class #routeTable gives its route, or as an extension.
func markOperations(paths map[string]any) {
	for _, r := range routeTable() {
		item, _ := paths[r.path].(map[string]any)
		op, _ := item[strings.ToLower(r.method)].(map[string]any)
		if op == nil {
			continue
		}
		if r.class == extension {
			op[xExtension] = true
		} else {
			op[xConformanceClass] = r.class
		}
	}
}

// health answers that the service is up.
func health(w http.ResponseWriter, r *http.Request) { writeRaw(w, 200, `{"status":"ok"}`) }

// newMux is the routing table of the tier, built from #routeTable. main and the
// conformance tests share it, so a test exercises the routing the service runs.
func newMux() *http.ServeMux {
	mux := http.NewServeMux()
	for _, r := range routeTable() {
		mux.HandleFunc(r.method+" "+r.path, staNotifying(r.method+" "+r.path, r.handler))
	}
	return mux
}

func writeRaw(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write([]byte(body))
}
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
func httpErr(w http.ResponseWriter, code int, desc string) {
	writeJSON(w, code, map[string]any{"code": strconv.Itoa(code), "description": desc})
}

// collectionMeta validates the collection id against the registry and returns
// the feature table name and crs (whitelist — no interpolation of user input),
// or the error #registryErr answers.
func collectionMeta(ctx context.Context, cid string) (table string, srid int, err error) {
	err = db.QueryRow(ctx, `SELECT id, crs FROM collections WHERE id=$1`, cid).Scan(&table, &srid)
	return table, srid, registryErr(err)
}

// registryErr answers the error a client is owed when the registry gives no row
// for a collection: 404 when it holds none, and 500 with the engine's own message
// when the engine fails, which says nothing of the collection.
func registryErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrNoRows) {
		return statusErr{404, "collection not found"}
	}
	return statusErr{500, err.Error()}
}

// collectionGeneric reports whether a collection's feature table carries a
// generic `properties jsonb` column (collections created through POST
// /collections) rather than the typed ships columns (mmsi, name).
func collectionGeneric(ctx context.Context, table string) bool {
	// Portable column probe: selecting the generic `properties` column succeeds
	// only when it exists, on PostgreSQL, DuckDB and Spark alike (Spark Connect
	// has no information_schema).
	rows, err := db.Query(ctx, "SELECT properties FROM "+ident(table)+" LIMIT 0")
	if err != nil {
		return false
	}
	rows.Close()
	return true
}

// tpropertyStored reports whether the table of the stored temporal
// properties, mf_tproperty, exists, by the portable probe of
// #collectionGeneric: a SELECT of it with LIMIT 0 succeeds only when it does.
func tpropertyStored(ctx context.Context) bool {
	rows, err := db.Query(ctx, "SELECT 1 FROM mf_tproperty LIMIT 0")
	if err != nil {
		return false
	}
	rows.Close()
	return true
}

// featCols lists the non-geometry feature columns carried through the inner
// selects so the projection can read them.
func featCols(generic bool) string {
	if generic {
		return "id, properties"
	}
	return "id, mmsi, name"
}

func ident(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// validID guards identifiers interpolated into CREATE/DROP TABLE (which cannot
// be parameterised): a collection id must be a plain SQL identifier.
var validID = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// landing writes the landing page. The conformance declaration is linked under
// both relation types the standards require of it: conformance, as OGC API -
// Features - Part 1 requires (/req/core/root-success), on which Moving Features
// builds, and relConformance, as OGC API - Common - Part 1 requires
// (/req/landing-page/root-success). A client compares a relation type as a
// string, so each finds the link it looks for.
func landing(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{
		"title": "MobilityAPI-go", "description": "OGC API – Moving Features over MobilityDB",
		"links": []map[string]string{
			{"rel": "self", "href": "/", "type": "application/json"},
			{"rel": "service-desc", "href": "/api", "type": "application/vnd.oai.openapi+json;version=3.0"},
			{"rel": "conformance", "href": "/conformance", "type": "application/json"},
			{"rel": relConformance, "href": "/conformance", "type": "application/json"},
			{"rel": "data", "href": "/collections", "type": "application/json"},
		}})
}

// conformance writes the conformance declaration, beside #landing: the classes
// of OGC API - Moving Features and Common the tier implements, the
// #coverageConformance classes of OGC API - Coverages its raster collections do,
// and the data model, the reads and the HTTP binding of OGC SensorThings API.
//
// Each class is named as its standard publishes it. OGC API - Common - Part 2
// and the Coverages draft publish their identifiers under https:// in their
// text, while their OpenAPI documents and OGC's test suite (ets-ogcapi-
// coverages10) write them under http://, the scheme OGC's naming policy (OGC
// 10-103r1) roots specification elements at. A reader compares identifiers as
// strings, so a class published under https:// is declared under both.
func conformance(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"conformsTo": conformsTo()})
}

// conformsTo answers the identifiers the conformance declaration lists.
func conformsTo() []string {
	classes := append([]string{
		confMFCommon, confMFCollection, confMovingFeatures, confCommonCore, confCommonLanding,
		confCommonCollections,
	}, append(coverageConformance, edrConformance, edrCollectionsConformance, edrQueriesConformance,
		edrCovJSONConformance, confSTADataModel, confSTAAPI, confSTARead, confSTAHTTP)...)
	var out []string
	for _, c := range classes {
		out = append(out, c)
		if rest, ok := strings.CutPrefix(c, "https://"); ok {
			out = append(out, "http://"+rest)
		}
	}
	return out
}
func listCollections(w http.ResponseWriter, r *http.Request) {
	rows, err := db.Query(r.Context(), `SELECT id, item_type FROM collections ORDER BY id`)
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	defer rows.Close()
	type entry struct {
		id     string
		raster bool
	}
	var entries []entry
	for rows.Next() {
		var id string
		var itemType *string
		if err := rows.Scan(&id, &itemType); err != nil {
			httpErr(w, 500, err.Error())
			return
		}
		entries = append(entries, entry{id, itemType != nil && *itemType == coverageItems})
	}
	rows.Close()
	// Each collection is listed with the description /collections/{cid} answers,
	// #coverageDescription's or #featureCollectionDescription's, read once the
	// registry's rows are closed.
	cols := []map[string]any{}
	for _, e := range entries {
		var col map[string]any
		var err error
		if src, ok := coverageMeta(r.Context(), e.id); e.raster && ok {
			col, err = coverageDescription(r.Context(), e.id, src, nil)
		} else {
			col, err = featureCollectionDescription(r.Context(), e.id)
		}
		if err != nil {
			httpErr(w, errStatus(err, 500), err.Error())
			return
		}
		cols = append(cols, col)
	}
	writeJSON(w, 200, map[string]any{
		"collections": cols,
		"links":       []map[string]string{{"rel": "self", "href": "/collections", "type": "application/json"}},
	})
}

// getCollection writes the description of one collection, as #listCollections
// writes them all: a raster collection's through coverageCollection, a
// collection of moving features's by #featureCollectionDescription.
func getCollection(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("cid")
	if src, ok := coverageMeta(r.Context(), cid); ok {
		coverageCollection(w, r, cid, src)
		return
	}
	col, err := featureCollectionDescription(r.Context(), cid)
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	writeJSON(w, 200, col)
}

// featureCollectionDescription answers the description of a collection of
// moving features, which /collections and /collections/{cid} both write. Beside
// what OGC API - Moving Features states of a collection, it is the description
// /req/edr/rc-collection-info requires of every collection: keywords, a type on
// every link and a data link per EDR query the collection answers, its
// data_queries (#edrFeatureDataQueries), output_formats, parameter_names, which
// is empty as the collection answers features and no parameter value, and the
// distanceunits of its radius.
func featureCollectionDescription(ctx context.Context, cid string) (map[string]any, error) {
	tbl, srid, err := collectionMeta(ctx, cid)
	if err != nil {
		return nil, err
	}
	var title, desc, itemType *string
	if err := db.QueryRow(ctx, `SELECT title,description,item_type FROM collections WHERE id=$1`, cid).
		Scan(&title, &desc, &itemType); err != nil {
		return nil, registryErr(err)
	}
	crsURI := "http://www.opengis.net/def/crs/EPSG/0/" + itoa(srid)
	// The one system the Core admits for a collection's spatial extent.
	const crs84URI = "http://www.opengis.net/def/crs/OGC/1.3/CRS84"
	typ := collectionType(ctx, cid)
	links := []map[string]string{
		{"rel": "self", "href": "/collections/" + cid, "type": "application/json"},
		{"rel": "items", "href": "/collections/" + cid + "/items", "type": "application/json"},
		{"rel": "enclosure", "href": "/collections/" + cid + "/export", "type": "application/x-ndjson"},
	}
	queries := edrFeatureDataQueries(cid, typ)
	for _, q := range edrFeatureQueries {
		if _, ok := queries[q.name]; ok {
			links = append(links, map[string]string{"rel": "data", "href": "/collections/" + cid + "/" + q.name,
				"type": "application/json", "title": "The " + q.name + " query"})
		}
	}
	keywords := []string{typ}
	if itemType != nil && *itemType != "" {
		keywords = []string{*itemType, typ}
	}
	col := map[string]any{
		"id": cid, "title": title, "description": desc, "itemType": itemType,
		"crs": []string{crsURI}, "temporalGeometryType": typ, "keywords": keywords,
		"links":           links,
		"data_queries":    queries,
		"output_formats":  edrFeatureFormats,
		"parameter_names": map[string]any{},
	}
	if _, ok := queries["radius"]; ok {
		col["distanceunits"] = edrDistanceUnits
	}
	// extent: spatial bbox and temporal interval from the collection's STBOX.
	//
	// The bbox is in CRS84 whatever the collection stores. The Core schema gives
	// extent.spatial.crs an enum of CRS84 and CRS84h alone, so a reader is entitled to
	// take these coordinates as WGS 84 longitude/latitude; a collection held in a
	// projected system would otherwise publish metres under that reading. The box is
	// transformed rather than the trajectories, which is one STBOX rather than a table
	// scan, and transform is a no-op for a collection already in 4326.
	//
	// A collection whose SRID is unknown has no box statable in CRS84, and extent is
	// not among the properties the schema requires, so it carries none.
	// A box that cannot be transformed (a point cloud's tpcbox, whose system its
	// schema fixes) is stated only where it is in WGS 84 already.
	box := "extent(trip)"
	if boxHas(typ, "transform") {
		box = sqlFn("transform", "stbox") + "(extent(trip), 4326)"
	} else if srid != 4326 {
		srid = 0
	}
	if srid != 0 {
		var xmin, ymin, xmax, ymax *float64
		var tmin, tmax *string
		if err := db.QueryRow(ctx, "SELECT Xmin(e),Ymin(e),Xmax(e),Ymax(e),CAST(Tmin(e) AS text),CAST(Tmax(e) AS text) "+
			"FROM (SELECT "+box+" e FROM "+ident(tbl)+") s").Scan(&xmin, &ymin, &xmax, &ymax, &tmin, &tmax); err == nil &&
			xmin != nil && tmin != nil {
			col["extent"] = map[string]any{
				"spatial":  map[string]any{"bbox": [][]float64{{*xmin, *ymin, *xmax, *ymax}}, "crs": crs84URI},
				"temporal": map[string]any{"interval": [][]string{{rfc3339(*tmin), rfc3339(*tmax)}}, "trs": "http://www.opengis.net/def/uom/ISO-8601/0/Gregorian"},
			}
		}
	}
	return col, nil
}

// srsSRID answers the SRID of the coordinate reference system a name names,
// read by MEOS, which reads each spelling the published OGC standards write
// and refuses every other with its own message. A refused name is the
// client's error, 400, as #mdbInterp answers a name the standard does not
// admit.
func srsSRID(ctx context.Context, name string) (int, error) {
	var srid int
	if err := db.QueryRow(ctx, `SELECT srsSRID($1)`, name).Scan(&srid); err != nil {
		return 0, statusErr{400, err.Error()}
	}
	return srid, nil
}

// crsCode answers the SRID of the crs member of a Collection body, a name or
// an array of names whose first is the system the features are stored in,
// each name read by #srsSRID, or a JSON number, which is an SRID. An absent
// member is CRS84, SRID 4326, the default the standard states.
func crsCode(ctx context.Context, raw json.RawMessage) (int, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 4326, nil
	}
	var srid int
	if err := json.Unmarshal(raw, &srid); err == nil {
		return srid, nil
	}
	var names []string
	var name string
	if err := json.Unmarshal(raw, &name); err == nil {
		names = []string{name}
	} else if err := json.Unmarshal(raw, &names); err != nil || len(names) == 0 {
		return 0, statusErr{400, "crs " + string(raw) + " is neither the name of a " +
			"coordinate reference system nor an array of such names"}
	}
	for i, n := range names {
		s, err := srsSRID(ctx, n)
		if err != nil {
			return 0, err
		}
		if i == 0 {
			srid = s
		}
	}
	return srid, nil
}

// featureCRS answers the SRID of the crs member of a Feature, the name its
// properties state, as MF-JSON and GeoJSON name a system, read by #srsSRID
// as #crsCode reads the crs of a Collection; an absent member is the SRID of
// the collection.
func featureCRS(ctx context.Context, raw json.RawMessage, collection int) (int, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return collection, nil
	}
	var c struct {
		Properties struct {
			Name *string `json:"name"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &c); err != nil || c.Properties.Name == nil {
		return 0, statusErr{400, "crs " + string(raw) + " states no name of a " +
			"coordinate reference system in its properties"}
	}
	return srsSRID(ctx, *c.Properties.Name)
}

// postCollection registers a new collection: it creates the feature table with
// the generic (id, properties, trip) schema and a GiST index, then records the
// collection metadata in the registry the tier reads.
func postCollection(w http.ResponseWriter, r *http.Request) {
	var c struct {
		ID          string          `json:"id"`
		Title       string          `json:"title"`
		Description string          `json:"description"`
		ItemType    string          `json:"itemType"`
		CRS         json.RawMessage `json:"crs"`
		// GeometryType is the temporal type the collection holds its moving
		// features' temporal geometry in, named as MEOS names its SQL type.
		GeometryType string `json:"temporalGeometryType"`
		// Coverage registers a raster collection over an existing table
		// instead, which registerCoverage reads and never creates.
		Coverage *coverageBody `json:"coverage"`
	}
	if err := json.NewDecoder(r.Body).Decode(&c); err != nil || c.ID == "" {
		httpErr(w, 400, "invalid Collection / missing id")
		return
	}
	if !validID.MatchString(c.ID) {
		httpErr(w, 400, "collection id must match [a-z_][a-z0-9_]* (a plain SQL identifier)")
		return
	}
	if _, _, err := collectionMeta(r.Context(), c.ID); err == nil {
		httpErr(w, 409, "collection already exists")
		return
	} else if errStatus(err, 500) != 404 {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	if c.Coverage != nil {
		tx, err := db.Begin(r.Context())
		if err != nil {
			httpErr(w, 500, err.Error())
			return
		}
		defer tx.Rollback(r.Context())
		if err := ensureRegistry(r.Context(), tx); err != nil {
			httpErr(w, 500, err.Error())
			return
		}
		if err := registerCoverage(r.Context(), tx, c.ID, c.Title, c.Description, *c.Coverage); err != nil {
			httpErr(w, errStatus(err, 400), err.Error())
			return
		}
		if err := tx.Commit(r.Context()); err != nil {
			httpErr(w, 500, err.Error())
			return
		}
		w.Header().Set("Location", "/collections/"+c.ID)
		writeJSON(w, 201, map[string]any{"message": "registered", "id": c.ID})
		return
	}
	if c.ItemType == "" {
		c.ItemType = "movingfeature"
	}
	if c.GeometryType == "" {
		c.GeometryType = defaultGeometryType
	}
	if geometryTypes[c.GeometryType] == nil {
		httpErr(w, 400, "temporalGeometryType "+c.GeometryType+" is not a temporal type a "+
			"collection can hold its moving features in; it is one of "+geometryTypeNames())
		return
	}
	srid, err := crsCode(r.Context(), c.CRS)
	if err != nil {
		httpErr(w, errStatus(err, 400), err.Error())
		return
	}
	tx, err := db.Begin(r.Context())
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	defer tx.Rollback(r.Context())
	if err := ensureRegistry(r.Context(), tx); err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	if _, err := tx.Exec(r.Context(),
		"CREATE TABLE "+ident(c.ID)+" (id integer PRIMARY KEY, properties jsonb, trip "+c.GeometryType+")"); err != nil {
		httpErr(w, 400, "create collection failed: "+err.Error())
		return
	}
	if _, err := tx.Exec(r.Context(),
		"CREATE INDEX ON "+ident(c.ID)+" USING gist (trip)"); err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	if _, err := tx.Exec(r.Context(),
		`INSERT INTO collections (id,title,description,item_type,crs,geometry_type) VALUES ($1,$2,$3,$4,$5,$6)`,
		c.ID, c.Title, c.Description, c.ItemType, srid, c.GeometryType); err != nil {
		httpErr(w, 400, "register collection failed: "+err.Error())
		return
	}
	if err := tx.Commit(r.Context()); err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	w.Header().Set("Location", "/collections/"+c.ID)
	writeJSON(w, 201, map[string]any{"message": "created", "id": c.ID})
}

// putCollection replaces a collection's metadata (title, description, crs).
func putCollection(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("cid")
	var c struct {
		Title       string          `json:"title"`
		Description string          `json:"description"`
		CRS         json.RawMessage `json:"crs"`
	}
	if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
		httpErr(w, 400, "invalid Collection body")
		return
	}
	srid, err := crsCode(r.Context(), c.CRS)
	if err != nil {
		httpErr(w, errStatus(err, 400), err.Error())
		return
	}
	ct, err := db.Exec(r.Context(),
		`UPDATE collections SET title=$2, description=$3, crs=$4 WHERE id=$1`,
		cid, c.Title, c.Description, srid)
	if err != nil {
		httpErr(w, 400, "update failed: "+err.Error())
		return
	}
	if ct == 0 {
		httpErr(w, 404, "collection not found")
		return
	}
	writeJSON(w, 200, map[string]any{"message": "replaced", "id": cid})
}

// deleteCollection removes a registered collection: it drops the feature table
// and deletes the registry row in one transaction.
func deleteCollection(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("cid")
	tbl, _, err := collectionMeta(r.Context(), cid)
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	tx, err := db.Begin(r.Context())
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	defer tx.Rollback(r.Context())
	// A raster collection's table is the deployment's, registered and never
	// created by the tier, so removing the collection removes its registration
	// alone.
	if _, isCoverage := coverageMeta(r.Context(), cid); !isCoverage {
		if _, err := tx.Exec(r.Context(), "DROP TABLE IF EXISTS "+ident(tbl)); err != nil {
			httpErr(w, 500, err.Error())
			return
		}
	}
	if _, err := tx.Exec(r.Context(), "DELETE FROM collections WHERE id=$1", cid); err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	if err := tx.Commit(r.Context()); err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	purgeTProps(r.Context(), "cid=$1", cid)
	w.WriteHeader(204)
}

// itemFilters builds the index-using WHERE clause and the temporalGeometry
// expression (clipped when subTrajectory=true) from the OGC query parameters.
func itemFilters(tbl, typ string, srid int, q map[string][]string) (where string, tgExpr string, args []any, err error) {
	conds := []string{}
	add := func(c string, a ...any) { conds = append(conds, c); args = append(args, a...) }
	// keyset cursor: ?after=<id>
	if v := first(q, "after"); v != "" {
		id, e := strconv.ParseInt(v, 10, 64)
		if e != nil {
			return "", "", nil, errors.New("invalid 'after'")
		}
		add("id > $"+strconv.Itoa(len(args)+1), id)
	}
	// bbox: minx,miny,maxx,maxy in the collection CRS. The overlap of the
	// inline STBOX (stboxOverlaps, the function behind &&) prefilters on the
	// GiST index; eintersects then refines to the
	// trajectories whose path actually crosses the envelope (exact, not the
	// bounding-box superset), so the result is "vessels that cross the box".
	if v := first(q, "bbox"); v != "" {
		p := strings.Split(v, ",")
		if len(p) != 4 {
			return "", "", nil, errors.New("bbox must be minx,miny,maxx,maxy")
		}
		f := make([]any, 4)
		for i := range p {
			if f[i], err = strconv.ParseFloat(strings.TrimSpace(p[i]), 64); err != nil {
				return "", "", nil, errors.New("invalid bbox number")
			}
		}
		// A collection of geographies reads the bbox as a longitude and
		// latitude box on the spheroid (#lonLatBoxTest)
		if geographic(typ) {
			if !typeHas(typ, "eOverlaps") {
				return "", "", nil, errors.New("bbox is not defined for a collection of " + typ +
					": MobilityDB states no eOverlaps over it")
			}
			box := []float64{f[0].(float64), f[1].(float64), f[2].(float64), f[3].(float64)}
			test, a, e := lonLatBoxTest("trip", typ, box, args)
			if e != nil {
				return "", "", nil, e
			}
			conds, args = append(conds, test), a
		} else if !typeHas(typ, "eIntersects") {
			// The box test alone would answer an approximation the filter does
			// not mean, so a type MobilityDB states no eIntersects for refuses it
			return "", "", nil, errors.New("bbox is not defined for a collection of " + typ +
				": MobilityDB states no eIntersects over it")
		} else {
			n := len(args)
			// The bbox as the stbox of MEOS, which every engine constructs alike,
			// and as its polygon where the predicate reads a geometry. The SRID is
			// cast to the integer the constructor declares, since database/sql
			// hands DuckDB every Go integer as a BIGINT, which DuckDB narrows to
			// no INTEGER parameter on its own
			box := "stboxX($" + itoa(n+1) + ",$" + itoa(n+2) + ",$" + itoa(n+3) + ",$" + itoa(n+4) +
				",CAST($" + itoa(n+5) + " AS integer))"
			// The box test on the index applies where the type's box is an stbox;
			// a type boxed otherwise (a point cloud's tpcbox) is tested exactly alone
			test := "eintersects(trip, " + castCall(box, "stbox", "geometry") + ")"
			if t := temporalTypeByName[typ]; t == nil || t.Box == "stbox" {
				test = operatorCall("&&", typ, "stbox", "trip", box) + " AND " + test
			}
			add(test, f[0], f[1], f[2], f[3], srid)
		}
	}
	// OGC uses lowercase "subtrajectory"; accept the camelCase form too.
	sub := first(q, "subtrajectory")
	if sub == "" {
		sub = first(q, "subTrajectory")
	}
	if sub == "true" && first(q, "datetime") == "" {
		return "", "", nil, errors.New("subtrajectory requires a bounded datetime interval")
	}
	// datetime: start/end (RFC3339 interval) -> && on the time dimension
	dt := first(q, "datetime")
	if dt != "" {
		s, e, ok := splitInterval(dt)
		if !ok {
			return "", "", nil, errors.New("datetime must be start/end (RFC3339)")
		}
		n := len(args)
		span := castCall("$"+itoa(n+1), "text", "tstzspan")
		add(operatorCall("&&", typ, "tstzspan", "trip", span), "["+s+", "+e+"]")
		if sub == "true" {
			// clip each trajectory to the window; drop rows whose values fall in
			// a temporal gap (the time box overlaps but atTime is empty)
			tgExpr = "atTime(trip, " + span + ")"
			conds = append(conds, "atTime(trip, "+span+") IS NOT NULL")
		}
	}
	if tgExpr == "" {
		tgExpr = "trip"
	}
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	return where, tgExpr, args, nil
}

// excludesGeometry reads the exclude-properties parameter, a comma-separated
// list of the members a feature is answered without. The geometry is the one
// member that can be left out; any other name is refused, since an answer that
// still holds the member would not be what the request asks for.
func excludesGeometry(q map[string][]string) (bool, error) {
	v := first(q, "exclude-properties")
	if v == "" {
		return false, nil
	}
	for _, name := range strings.Split(v, ",") {
		if strings.TrimSpace(name) != "geometry" {
			return false, errors.New("exclude-properties admits geometry alone")
		}
	}
	return true, nil
}

// streamItems writes the FeatureCollection incrementally from a server-side
// cursor: bounded memory for any result size; keyset next link for paging.
func streamItems(w http.ResponseWriter, r *http.Request) {
	tbl, srid, err := collectionMeta(r.Context(), r.PathValue("cid"))
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	q := r.URL.Query()
	limit := defaultLimit
	if l := q.Get("limit"); l != "" {
		if n, e := strconv.Atoi(l); e == nil && n > 0 {
			limit = n
		}
	}
	if limit > maxLimit {
		limit = maxLimit
	}
	typ := collectionType(r.Context(), r.PathValue("cid"))
	where, tgExpr, args, ferr := itemFilters(tbl, typ, srid, q)
	if ferr != nil {
		httpErr(w, 400, ferr.Error())
		return
	}
	noGeometry, ferr := excludesGeometry(q)
	if ferr != nil {
		httpErr(w, 400, ferr.Error())
		return
	}
	args = append(args, limit)
	lp := "$" + itoa(len(args))
	generic := collectionGeneric(r.Context(), tbl)
	fc := featCols(generic)
	// A page without the geometry never asks the engine to write one
	mfjson := "asMFJSON(g)"
	if noGeometry {
		mfjson = "CAST('' AS text)"
	}
	sql := "SELECT id, " + propSel(generic) + ", Xmin(b),Ymin(b),Xmax(b),Ymax(b),CAST(Tmin(b) AS text),CAST(Tmax(b) AS text), " + mfjson + " FROM (" +
		"SELECT " + fc + ", g, " + boxOf(typ, "g") + " AS b FROM (" +
		"SELECT " + fc + ", " + tgExpr + " AS g FROM " + ident(tbl) + " " + where +
		" ORDER BY id LIMIT " + lp + ") i) s ORDER BY id"
	rows, err := db.Query(r.Context(), sql, args...)
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	defer rows.Close()
	// The first row is read before the answer is begun, so a query MobilityDB
	// refuses is answered as refused and not as a page of no feature, as
	// #edrWriteFeatures reads it
	more := rows.Next()
	if !more && rows.Err() != nil {
		httpErr(w, 400, "the items cannot be read: "+rows.Err().Error())
		return
	}

	cid := r.PathValue("cid")
	w.Header().Set("Content-Type", "application/json")
	bw := bufio.NewWriterSize(w, 64*1024)
	defer bw.Flush()
	bw.WriteString(`{"type":"FeatureCollection","features":[`)
	var lastID int64
	n := 0
	for ; more; more = rows.Next() {
		id, props, bx, tmin, tmax, tgeom, serr := scanFeatureRow(rows, generic)
		if serr != nil {
			break
		}
		feat, ferr := buildFeature(id, props, srid, bx, tmin, tmax, tgeom, nil, cid)
		if ferr != nil {
			break
		}
		if n > 0 {
			bw.WriteByte(',')
		}
		bw.Write(feat)
		lastID = id
		n++
		if n%256 == 0 {
			bw.Flush()
		}
	}
	bw.WriteString(`],"numberReturned":` + itoa(n))
	if n == limit { // a full page -> there may be more; emit a keyset next link
		nq := cloneQuery(q)
		nq.Set("after", strconv.FormatInt(lastID, 10))
		nq.Set("limit", itoa(limit))
		bw.WriteString(`,"links":[{"rel":"next","href":"/collections/` + r.PathValue("cid") + `/items?` + nq.Encode() + `"}]`)
	}
	bw.WriteString(`}`)
}

func getItem(w http.ResponseWriter, r *http.Request) {
	tbl, srid, err := collectionMeta(r.Context(), r.PathValue("cid"))
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	generic := collectionGeneric(r.Context(), tbl)
	fc := featCols(generic)
	typ := collectionType(r.Context(), r.PathValue("cid"))
	sql := "SELECT id, " + propSel(generic) + ", Xmin(b),Ymin(b),Xmax(b),Ymax(b),CAST(Tmin(b) AS text),CAST(Tmax(b) AS text), asMFJSON(g), " + staticGeometry(typ, "g") + " FROM (" +
		"SELECT " + fc + ", g, " + boxOf(typ, "g") + " AS b FROM (" +
		"SELECT " + fc + ", trip AS g FROM " + ident(tbl) + " WHERE id=$1) i) s"
	var id int64
	bx := make([]float64, 4)
	var tmin, tmax, tgeom string
	var geom *string
	var props json.RawMessage
	var serr error
	if generic {
		var pt string
		serr = db.QueryRow(r.Context(), sql, fid).Scan(&id, &pt, &bx[0], &bx[1], &bx[2], &bx[3], &tmin, &tmax, &tgeom, &geom)
		props = json.RawMessage(pt)
	} else {
		var mmsi *int64
		var name *string
		serr = db.QueryRow(r.Context(), sql, fid).Scan(&id, &mmsi, &name, &bx[0], &bx[1], &bx[2], &bx[3], &tmin, &tmax, &tgeom, &geom)
		props = typedProps(mmsi, name)
	}
	if errors.Is(serr, ErrNoRows) {
		httpErr(w, 404, "feature not found")
		return
	}
	if serr != nil {
		httpErr(w, 500, serr.Error())
		return
	}
	var geomJSON []byte
	if geom != nil {
		geomJSON = []byte(*geom)
	}
	feat, ferr := buildFeature(id, props, srid, bx, tmin, tmax, []byte(tgeom), geomJSON, r.PathValue("cid"))
	if ferr != nil {
		httpErr(w, 500, ferr.Error())
		return
	}
	writeRaw(w, 200, string(feat))
}

// propSpec is a temporal property derived from the trajectory by an exact
// MobilityDB function (no resampling). speed/azimuth are piecewise-constant
// (Step) because the position is linearly interpolated between observations;
// cumulativeLength accumulates per segment (Linear). The handlers report each
// function's true interpolation — they do not coerce it.
type propSpec struct{ expr, uom, desc string }

// The unit is the OGC register URI for the UCUM code, which /components/schemas/
// temporalProperty admits under its URI branch alone: a URI holds a ':', which no
// UN/CEFACT common code (the three-character branch, KMH, MTR, MQS) does.
// It is also the shape the tier already names a temporal reference system by.
var tProps = map[string]propSpec{
	"velocity": {"speed(trip)", uomURI + "m_s-1", "Speed over ground (velocity magnitude), a piecewise-constant function of the trajectory."},
	"distance": {"cumulativeLength(trip)", uomURI + "m", "Cumulative distance travelled along the trajectory."},
}

// uomURI is the OGC unit-of-measure register, keyed by UCUM code.
const uomURI = "http://www.opengis.net/def/uom/UCUM/0/"

// propForm reads a temporal property body's unit of measure under either spelling.
func propForm(p map[string]any) string {
	if u := strOf(p["form"]); u != "" {
		return u
	}
	return strOf(p["unitOfMeasure"])
}

// conformantForm reports whether a unit of measure is one a temporalProperty document
// can carry: absent, an absolute URI, or a string of exactly three characters, which is
// the whole of what /components/schemas/temporalProperty admits for `form`.
//
// ⛔ IT IS CHECKED ON THE WAY IN, not only on the way out. A unit stored here that no
// conformant document can express would be published unconformantly or silently dropped,
// and either is worse than refusing it at the point where a caller can still fix it. A
// unit whose UCUM symbol is not three characters, such as the metre's m, is stated by the
// register at uomURI, or by its UN/CEFACT common code (MTR) in the three-character branch.
func conformantForm(uom string) bool {
	if uom == "" || len(uom) == 3 {
		return true
	}
	u, err := url.Parse(uom)
	return err == nil && u.IsAbs()
}

// tType describes how a scalar temporal property is carried: mf is the
// MobilityDB MF-JSON moving-type token, col its storage column, cast its type,
// ogc the canonical OGC type token, and defInterp the interpolation MobilityDB
// assumes when the body omits one.
type tType struct{ mf, col, cast, ogc, defInterp string }

// ogcScalar is the OGC vocabulary for a base type: the temporal property type
// token Part 1 defines for it, and the interpolation this tier assumes when a
// request body names none. Part 1 defines four tokens and no more, so a
// temporal type over any other base carries no OGC temporal-property form,
// which is why this is keyed by base type rather than listing temporal types:
// every temporal type MEOS builds over one of these bases is carried, and one
// it adds over a fifth base is a question for the standard, not a line here.
var ogcScalar = map[string]struct{ token, defInterp string }{
	"bool":   {"TBoolean", "Step"},
	"int4":   {"TInteger", "Step"},
	"int8":   {"TInteger", "Step"},
	"float8": {"TReal", "Linear"},
	"text":   {"TText", "Discrete"},
}

// tPropAlias resolves the spellings a request may use for a temporal property
// type to the MEOS type name. The OGC token and the MEOS name are accepted for
// every type through the table below; these are the further spellings the tier
// answers to, and the empty string is the default a body without a type gets.
var tPropAlias = map[string]string{
	"":        "tfloat",
	"measure": "tfloat",
	"real":    "tfloat",
	"float":   "tfloat",
	"double":  "tfloat",
	"number":  "tfloat",
	"integer": "tint",
	"int":     "tint",
	"bigint":  "tbigint",
	"long":    "tbigint",
	"tstring": "ttext",
	"text":    "ttext",
	"string":  "ttext",
	"boolean": "tbool",
	"bool":    "tbool",
}

// tPropType resolves a temporal property type token to the scalar temporal
// type MobilityDB carries it as. A token is the OGC name, the MEOS name, or
// one of the aliases above, in any case.
func tPropType(t string) (tType, bool) {
	tt, ok := tPropTokens[strings.ToLower(strings.TrimSpace(t))]
	return tt, ok
}

// stored is the token mf_tproperty keeps a type by: its OGC name, or its MEOS name
// where the OGC name resolves to another type, as TInteger does to tint for a
// tbigint. #tPropType answers the type itself for it, and so its column.
func (tt tType) stored() string {
	if owner, ok := tPropType(tt.ogc); ok && owner.cast == tt.cast {
		return tt.ogc
	}
	return tt.cast
}

// ogcCanonical names the type an OGC token resolves to where several carry it.
// Part 1's TInteger is a 32-bit integer, so it names tint; tbigint is the wider
// type MobilityDB adds over the same token, and a request naming TInteger asks
// for the narrower one. A token exactly one type carries needs no entry.
var ogcCanonical = map[string]string{
	"TInteger": "tint",
}

// tPropTokens is every token tPropType answers to. Each scalar type answers to
// its MEOS name and to the OGC token, both lowercased, and the aliases add the
// spellings a client may send instead. A token two types carry resolves through
// ogcCanonical, never through whichever the map happened to yield last.
var tPropTokens = func() map[string]tType {
	byToken := map[string][]string{}
	m := map[string]tType{}
	for name, tt := range scalarTemporalTypes {
		m[name] = tt
		byToken[tt.ogc] = append(byToken[tt.ogc], name)
	}
	for token, carriers := range byToken {
		owner := ""
		switch {
		case len(carriers) == 1:
			owner = carriers[0]
		default:
			owner = ogcCanonical[token]
		}
		if tt, ok := scalarTemporalTypes[owner]; ok {
			m[strings.ToLower(token)] = tt
		}
	}
	for alias, name := range tPropAlias {
		if tt, ok := scalarTemporalTypes[name]; ok {
			m[alias] = tt
		}
	}
	return m
}()

// scalarTemporalTypes is every MEOS temporal type this tier can carry as an
// OGC temporal property, projected from the generated catalog: not spatial, an
// MF-JSON form to write, and a base type Part 1 gives a token to. The storage
// column is the type's own name with the leading t as a v, so a type MEOS adds
// needs a column of that name and nothing else.
var scalarTemporalTypes = func() map[string]tType {
	m := map[string]tType{}
	for _, t := range temporalTypes {
		if t.Spatial || t.MFJSON == "" {
			continue
		}
		b, ok := ogcScalar[t.Base]
		if !ok {
			continue
		}
		m[t.Name] = tType{
			mf:        t.MFJSON,
			col:       tPropColumn(t.Name),
			cast:      t.Name,
			ogc:       b.token,
			defInterp: b.defInterp,
		}
	}
	return m
}()

// tPropColumn is the column mf_tproperty holds a temporal type in: its name
// with a v where the leading t stands, so tfloat is vfloat.
func tPropColumn(name string) string { return "v" + strings.TrimPrefix(name, "t") }

// orTrue returns the JSON boolean v, or true when v is absent — MF-JSON sequence
// bounds default to inclusive.
func orTrue(v any) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return true
}

// tPropMFJSON renders a MobilityDB MF-JSON document for one temporal property
// from its OGC body: either a flat {datetimes, values, interpolation} object or
// a valueSequence array (a sequence set when it holds more than one segment).
// The interpolation token is mapped from OGC to MobilityDB and defaults per type.
func tPropMFJSON(mfType, defInterp string, body map[string]any) (string, error) {
	mapInterp := func(v any) (string, error) {
		s, _ := v.(string)
		if s == "" {
			return defInterp, nil
		}
		return mdbInterp(s)
	}
	if vs, ok := body["valueSequence"].([]any); ok && len(vs) > 0 {
		if len(vs) == 1 {
			seq, _ := vs[0].(map[string]any)
			return tPropMFJSON(mfType, defInterp, seq)
		}
		seqs := make([]any, 0, len(vs))
		interp := ""
		for _, s := range vs {
			m, _ := s.(map[string]any)
			if interp == "" {
				var err error
				if interp, err = mapInterp(m["interpolation"]); err != nil {
					return "", err
				}
			}
			seqs = append(seqs, map[string]any{
				"values": m["values"], "datetimes": m["datetimes"],
				"lower_inc": orTrue(m["lower_inc"]), "upper_inc": orTrue(m["upper_inc"]),
			})
		}
		b, _ := json.Marshal(map[string]any{"type": mfType, "sequences": seqs, "interpolation": interp})
		return string(b), nil
	}
	if body["datetimes"] == nil || body["values"] == nil {
		return "", errors.New("temporal property requires datetimes and values (or a valueSequence)")
	}
	interp, err := mapInterp(body["interpolation"])
	if err != nil {
		return "", err
	}
	b, _ := json.Marshal(map[string]any{
		"type": mfType, "datetimes": body["datetimes"], "values": body["values"],
		"interpolation": interp,
		"lower_inc":     orTrue(body["lower_inc"]), "upper_inc": orTrue(body["upper_inc"]),
	})
	return string(b), nil
}

// ensureTPropTable creates the shared temporal-property store on first write: a
// row per (collection, feature, property) holding the value as a native
// MobilityDB temporal value in the column matching its type.
func ensureTPropTable(ctx context.Context, q interface {
	Exec(context.Context, string, ...any) (int64, error)
}) error {
	if _, err := q.Exec(ctx, `CREATE TABLE IF NOT EXISTS mf_tproperty (
	  cid text NOT NULL, fid bigint NOT NULL, name text NOT NULL,
	  ptype text NOT NULL, uom text, description text,
	  `+tPropValueColumns()+`,
	  PRIMARY KEY (cid, fid, name))`); err != nil {
		return err
	}
	// A store created before MEOS carried one of these types has the other
	// columns and not that one, and CREATE TABLE IF NOT EXISTS leaves such a
	// table as it stands.
	for _, col := range tPropValueColumnNames() {
		if _, err := q.Exec(ctx, "ALTER TABLE mf_tproperty ADD COLUMN IF NOT EXISTS "+col.name+" "+col.typ); err != nil {
			return err
		}
	}
	return nil
}

// tPropValueColumnNames is one column per scalar temporal type, ordered by
// type name so the DDL a run writes does not depend on map iteration.
func tPropValueColumnNames() []struct{ name, typ string } {
	names := make([]string, 0, len(scalarTemporalTypes))
	for name := range scalarTemporalTypes {
		names = append(names, name)
	}
	sort.Strings(names)
	cols := make([]struct{ name, typ string }, 0, len(names))
	for _, name := range names {
		cols = append(cols, struct{ name, typ string }{scalarTemporalTypes[name].col, name})
	}
	return cols
}

// tPropValueColumns is those columns as one DDL fragment.
func tPropValueColumns() string {
	cols := tPropValueColumnNames()
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = c.name + " " + c.typ
	}
	return strings.Join(parts, ", ")
}

// clip wraps a temporal expression with atTime for the OGC leaf (instant set)
// or datetime (interval) selector, binding the selector value as a parameter.
// clip restricts an expression to what the OGC time parameters select.
func clip(expr string, q url.Values, args []any) (string, []any, error) {
	return clipSub(expr, "", q, args)
}

// clipSub is clip under a sub-resource flag. Part 1 states the flag's effect for
// both of the pair it defines — `subTrajectory` for a temporal geometry and
// `subTemporalValue` for a temporal property — in the same words: "Only a
// subsequence … clipped to the datetime interval is returned. The datetime
// parameter is then a bounded interval and the leaf parameter is not used."
//
// So the flag is not a synonym for passing `datetime`. It makes the bounded
// interval REQUIRED, which is what lets a client rely on receiving a subsequence
// rather than whatever the parameters happened to select, and it takes `leaf` out
// of the selection. subParam empty means the caller's resource defines no such
// flag, and the parameter is then not one this route answers to.
//
// ⛔ OGC WRITES THE NAME IN LOWER CASE IN ITS OWN EXAMPLES, so both spellings are
// read, as the temporal-geometry side already does.
func clipSub(expr, subParam string, q url.Values, args []any) (string, []any, error) {
	if subParam != "" {
		sub := first(q, strings.ToLower(subParam))
		if sub == "" {
			sub = first(q, subParam)
		}
		if sub == "true" {
			dt := q.Get("datetime")
			s, e, ok := splitInterval(dt)
			if !ok || strings.TrimSpace(s) == "" || strings.TrimSpace(e) == "" ||
				strings.Contains(dt, "..") {
				return "", nil, errors.New(subParam +
					" requires the datetime parameter to be a bounded interval")
			}
			args = append(args, "["+strings.TrimSpace(s)+", "+strings.TrimSpace(e)+"]")
			return "atTime(" + expr + ", " + castCall("$"+itoa(len(args)), "text", "tstzspan") + ")", args, nil
		}
	}
	if lf := q.Get("leaf"); lf != "" {
		set, err := tstzSet(lf)
		if err != nil {
			return "", nil, err
		}
		args = append(args, set)
		return "atTime(" + expr + ", " + castCall("$"+itoa(len(args)), "text", "tstzset") + ")", args, nil
	}
	if dt := q.Get("datetime"); dt != "" {
		if s, e, ok := splitInterval(dt); ok {
			args = append(args, "["+s+", "+e+"]")
			return "atTime(" + expr + ", " + castCall("$"+itoa(len(args)), "text", "tstzspan") + ")", args, nil
		}
		args = append(args, "{"+strings.TrimSpace(dt)+"}") // a single instant
		return "atTime(" + expr + ", " + castCall("$"+itoa(len(args)), "text", "tstzset") + ")", args, nil
	}
	return expr, args, nil
}

// tgSequence returns the moving feature's temporal geometry (MF-JSON), optionally
// clipped to a datetime interval or to leaf instants.
func tgSequence(w http.ResponseWriter, r *http.Request) {
	tbl, _, err := collectionMeta(r.Context(), r.PathValue("cid"))
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	expr, args, cerr := clip("trip", r.URL.Query(), []any{fid})
	if cerr != nil {
		httpErr(w, 400, cerr.Error())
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
	if wantsBinary(r) {
		writeBinary(w, r, binaryOf(collectionType(r.Context(), tbl), expr), "FROM "+ident(tbl)+" WHERE id=$1", args)
		return
	}
	// The tgeompoint is a sequence set; each member sequence is one OGC temporal
	// primitive geometry, addressed by its 1-based index (sequenceN). The count
	// is iterated in the tier so the SQL stays portable (no generate_series).
	var nseq *int
	if err := db.QueryRow(r.Context(), "SELECT numSequences("+expr+") FROM "+ident(tbl)+" WHERE id=$1", args...).Scan(&nseq); err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	count := 0
	if nseq != nil {
		count = *nseq
	}
	var ns []int
	var mfjsons [][]byte
	for n := 1; n <= count; n++ {
		var mf string
		if err := db.QueryRow(r.Context(), "SELECT asMFJSON(sequenceN("+expr+", "+itoa(n)+")) FROM "+ident(tbl)+" WHERE id=$1", args...).Scan(&mf); err != nil {
			break
		}
		ns = append(ns, n)
		mfjsons = append(mfjsons, []byte(mf))
	}
	body, err := buildTGSequence(r.URL.Path, ns, mfjsons)
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	writeRaw(w, 200, ogcify(string(body)))
}

// accelerationNotDerivable states, per interpolation interp() answers, why a
// temporal primitive geometry of that interpolation has no acceleration curve:
// MobilityDB interpolates a position as Discrete, Step or Linear, and under none
// of them is the second derivative of position a curve. The standard's Quadratic
// and Cubic, the motion curves under which it is, are no interpolation MEOS
// carries (MEOS_INTERPTYPE_NAMES).
var accelerationNotDerivable = map[string]string{
	"Linear":   "acceleration is not derivable: linearly interpolated position gives a piecewise-constant (Step) speed, whose derivative is zero within each segment and undefined at the vertices",
	"Step":     "acceleration is not derivable: Step interpolated position is constant between its instants and jumps at each, so its velocity is zero between the instants and undefined at them",
	"Discrete": "acceleration is not derivable: Discrete interpolated position is defined at its instants alone, so it has no derivative between them",
	"None":     "acceleration is not derivable: a position at a single instant has no derivative",
}

// tgSequenceQuery serves the OGC TemporalGeometry derived queries. distance and
// velocity are exact MobilityDB functions; raster, a MobilityAPI query type, is
// the values the rasters of a raster collection give along it (#rasterQuery).
// acceleration is NOT_IMPLEMENTED for every interpolation MobilityDB carries, and
// the answer states why for the interpolation of the geometry asked for
// (#accelerationNotDerivable), once the geometry is found to exist.
func tgSequenceQuery(w http.ResponseWriter, r *http.Request) {
	q := strings.ToLower(r.PathValue("qtype"))
	if q != "velocity" && q != "distance" && q != "raster" && q != "acceleration" {
		httpErr(w, 404, "unknown query type: "+q)
		return
	}
	tbl, _, err := collectionMeta(r.Context(), r.PathValue("cid"))
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	tg, err := strconv.Atoi(r.PathValue("tgid"))
	if err != nil || tg < 1 {
		httpErr(w, 400, "invalid temporal geometry id (1-based index into the sequence)")
		return
	}
	var nseq *int
	err = db.QueryRow(r.Context(), "SELECT numSequences(trip) FROM "+ident(tbl)+" WHERE id=$1", fid).Scan(&nseq)
	if errors.Is(err, ErrNoRows) {
		httpErr(w, 404, "feature not found")
		return
	}
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	if nseq == nil || tg > *nseq {
		httpErr(w, 404, "no temporal geometry #"+itoa(tg)+" for this feature")
		return
	}
	if q == "raster" {
		writeRasterQuery(w, r, tbl, tg)
		return
	}
	if q == "acceleration" {
		if typ := collectionType(r.Context(), r.PathValue("cid")); !typeHas(typ, "interp") {
			httpErr(w, 400, "acceleration is not defined for a collection of "+typ+": MobilityDB states no interp over it")
			return
		}
		var interp string
		if err := db.QueryRow(r.Context(), "SELECT interp(sequenceN(trip, "+itoa(tg)+")) FROM "+ident(tbl)+" WHERE id=$1", fid).Scan(&interp); err != nil {
			httpErr(w, 400, err.Error())
			return
		}
		reason, ok := accelerationNotDerivable[interp]
		if !ok {
			httpErr(w, 500, "interp answered "+interp+", which is no interpolation MEOS names")
			return
		}
		httpErr(w, 501, reason)
		return
	}
	// The query is the function its expression applies to trip, defined for a
	// collection whose type MobilityDB states that function over.
	spec := tProps[q]
	fn := spec.expr[:strings.Index(spec.expr, "(")]
	typ := collectionType(r.Context(), r.PathValue("cid"))
	if !typeHas(typ, fn) {
		httpErr(w, 400, q+" is not defined for a collection of "+typ+": MobilityDB states no "+fn+" over it")
		return
	}
	// Address the temporal primitive geometry by its sequence index, calling the
	// function by the name the engine holds it under (#sqlFn).
	spec.expr = sqlFn(fn, typ) + strings.Replace(spec.expr[len(fn):], "trip", "sequenceN(trip, "+itoa(tg)+")", 1)
	writeTemporalProperty(w, r, tbl, q, spec)
}

// getTProperty serves one stored temporal property as an OGC temporalProperty,
// optionally clipped to a datetime interval or to leaf instants.
func getTProperty(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("cid")
	name := r.PathValue("pname")
	if _, _, err := collectionMeta(r.Context(), cid); err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	var ptype, uom, desc string
	err = db.QueryRow(r.Context(),
		"SELECT ptype, coalesce(uom,''), coalesce(description,'') FROM mf_tproperty WHERE cid=$1 AND fid=$2 AND name=$3",
		cid, fid, name).Scan(&ptype, &uom, &desc)
	if errors.Is(err, ErrNoRows) {
		httpErr(w, 404, "unknown temporal property: "+name)
		return
	}
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	tt, ok := tPropType(ptype)
	if !ok {
		httpErr(w, 500, "stored property has an unknown type: "+ptype)
		return
	}
	expr, args, cerr := clipSub(tt.col, "subTemporalValue", r.URL.Query(), []any{cid, fid, name})
	if cerr != nil {
		httpErr(w, 400, cerr.Error())
		return
	}
	if wantsBinary(r) {
		writeBinary(w, r, "asBinary("+expr+")", "FROM mf_tproperty WHERE cid=$1 AND fid=$2 AND name=$3", args)
		return
	}
	sql := "SELECT asMFJSON(" + expr + ") FROM mf_tproperty WHERE cid=$1 AND fid=$2 AND name=$3"
	var mfjson *string
	if err := db.QueryRow(r.Context(), sql, args...).Scan(&mfjson); err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	mf := []byte("null")
	if mfjson != nil {
		mf = []byte(*mfjson)
	}
	body, berr := reshapeTemporalProperty(name, tt.ogc, uom, desc, r.URL.Path, mf)
	if berr != nil {
		httpErr(w, 500, berr.Error())
		return
	}
	writeRaw(w, 200, ogcify(string(body)))
}

// writeTemporalProperty serves a derived measure as an OGC temporalProperty:
// the tfloat is serialised with asMFJSON and reshaped in the tier, carrying each
// segment's own interpolation verbatim from MobilityDB.
func writeTemporalProperty(w http.ResponseWriter, r *http.Request, tbl, name string, spec propSpec) {
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	expr, args, cerr := clip(spec.expr, r.URL.Query(), []any{fid})
	if cerr != nil {
		httpErr(w, 400, cerr.Error())
		return
	}
	if wantsBinary(r) {
		writeBinary(w, r, "asBinary("+expr+")", "FROM "+ident(tbl)+" WHERE id=$1", args)
		return
	}
	sql := "SELECT asMFJSON(" + expr + ") FROM " + ident(tbl) + " WHERE id=$1"
	var mfjson *string
	err = db.QueryRow(r.Context(), sql, args...).Scan(&mfjson)
	if errors.Is(err, ErrNoRows) {
		httpErr(w, 404, "feature not found")
		return
	}
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	mf := []byte("null")
	if mfjson != nil {
		mf = []byte(*mfjson)
	}
	body, berr := reshapeTemporalProperty(name, "TReal", spec.uom, spec.desc, r.URL.Path, mf)
	if berr != nil {
		httpErr(w, 500, berr.Error())
		return
	}
	writeRaw(w, 200, ogcify(string(body)))
}

// listTProperties lists the stored temporal properties of a feature.
func listTProperties(w http.ResponseWriter, r *http.Request) {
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
	base := r.URL.Path
	list := make([]map[string]any, 0)
	if tpropertyStored(r.Context()) {
		rows, err := db.Query(r.Context(),
			"SELECT name, ptype, coalesce(uom,''), coalesce(description,'') FROM mf_tproperty WHERE cid=$1 AND fid=$2 ORDER BY name",
			cid, fid)
		if err != nil {
			httpErr(w, 500, err.Error())
			return
		}
		defer rows.Close()
		for rows.Next() {
			var name, ptype, uom, desc string
			if err := rows.Scan(&name, &ptype, &uom, &desc); err != nil {
				break
			}
			if tt, ok := tPropType(ptype); ok {
				ptype = tt.ogc
			}
			entry := map[string]any{"name": name, "type": ptype, "description": desc,
				"links": []map[string]string{{"rel": "self", "href": base + "/" + name}}}
			if uom != "" {
				entry["form"] = uom
			}
			list = append(list, entry)
		}
	}
	writeJSON(w, 200, map[string]any{
		"temporalProperties": list, "numberReturned": len(list), "numberMatched": len(list),
		"timeStamp": time.Now().UTC().Format(rfc3339Layout),
		"links":     []map[string]string{{"rel": "self", "href": base}},
	})
}

func tstzSet(csv string) (string, error) {
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return "", errors.New("empty leaf selector")
	}
	return "{" + strings.Join(out, ", ") + "}", nil
}

// apiDoc serves a minimal OpenAPI definition (the OGC service-desc resource).
func apiDoc(w http.ResponseWriter, r *http.Request) {
	op := func(summary string) map[string]any {
		return map[string]any{"summary": summary, "responses": map[string]any{"200": map[string]any{"description": "OK"}}}
	}
	get := func(summary string) map[string]any { return map[string]any{"get": op(summary)} }
	// valueOp is #op for an operation answering one temporal value, which a
	// request naming the binary media type receives as #writeBinary writes it
	// (#wantsBinary) in place of its JSON document.
	valueOp := func(summary string) map[string]any {
		return map[string]any{"summary": summary, "responses": map[string]any{"200": map[string]any{
			"description": "OK",
			"content": map[string]any{
				"application/json": map[string]any{},
				binaryMedia:        map[string]any{"schema": map[string]any{"type": "string", "format": "binary"}},
			}}}}
	}
	// The query parameters OGC API - Moving Features - Part 1 specifies, in the
	// form its parameter requirements give them. getWith attaches them to the
	// operation that accepts them.
	param := func(name, in, desc string, schema map[string]any) map[string]any {
		return map[string]any{"name": name, "in": in, "description": desc, "required": false,
			"style": "form", "explode": false, "schema": schema}
	}
	limitParam := param("limit", "query",
		"The optional limit parameter limits the number of items presented in the response document.",
		map[string]any{"type": "integer", "minimum": 1, "maximum": maxLimit, "default": defaultLimit})
	bboxParam := param("bbox", "query",
		"Only features whose geometry intersects the bounding box are selected.",
		map[string]any{"type": "array", "minItems": 4, "maxItems": 6, "items": map[string]any{"type": "number"}})
	datetimeParam := param("datetime", "query",
		"Either a date-time or an interval. Only features that have a temporal geometry or temporal property that intersects the value are selected.",
		map[string]any{"type": "string"})
	leafParam := param("leaf", "query",
		"Only features with a temporal geometry or temporal property that intersect the given date-times are selected. The date-times are given as a comma-separated list.",
		map[string]any{"type": "array", "items": map[string]any{"type": "string", "format": "date-time"}})
	subTrajectoryParam := param("subTrajectory", "query",
		"Only a subsequence of the temporal geometry clipped to the datetime interval is returned. The datetime parameter is then a bounded interval and the leaf parameter is not used.",
		map[string]any{"type": "boolean", "default": false})
	subTemporalValueParam := param("subTemporalValue", "query",
		"Only a subsequence of the temporal property clipped to the datetime interval is returned. The datetime parameter is then a bounded interval and the leaf parameter is not used.",
		map[string]any{"type": "boolean", "default": false})
	excludePropertiesParam := param("exclude-properties", "query",
		"The members the features are answered without. geometry leaves out the temporal geometry and answers a null geometry; the identifier, properties, bbox and time of each feature stay.",
		map[string]any{"type": "array", "items": map[string]any{"type": "string", "enum": []string{"geometry"}}})
	withParams := func(o map[string]any, params ...map[string]any) map[string]any {
		o["parameters"] = params
		return o
	}
	doc := map[string]any{
		"openapi": "3.0.3",
		"info":    map[string]any{"title": "MobilityAPI-go", "version": "1.0.0", "description": "OGC API – Moving Features over MobilityDB"},
		"paths": map[string]any{
			"/health":                         get("Liveness: answers {\"status\":\"ok\"} while the service is up"),
			"/collections/{cid}/trajectories": get("Every feature's trajectory for animated rendering, sampled to ~sample seconds (180 by default), in WGS84, as {trips, tmin, tmax}"),
			"/collections/{cid}/timeseries":   get("The fleet-wide average of the speed property, grouped by ship type, over step-second buckets"),
			"/":                               get("Landing page"),
			"/api":                            get("API definition"),
			"/conformance":                    get("Conformance declaration"),
			"/collections": map[string]any{
				"get":  withParams(op("Moving feature collections"), limitParam),
				"post": op("Register a new collection"),
			},
			"/collections/{cid}": map[string]any{
				"get":    op("Collection metadata"),
				"put":    op("Replace collection metadata"),
				"delete": op("Delete a collection"),
			},
			"/collections/{cid}/items": map[string]any{
				"get": withParams(op("Moving features (streamed, keyset-paged; bbox/datetime/subtrajectory filters)"),
					limitParam, bboxParam, datetimeParam, subTrajectoryParam, excludePropertiesParam),
				"post": op("Insert a moving feature"),
			},
			"/collections/{cid}/items/{fid}": map[string]any{
				"get":    op("A moving feature as a Feature"),
				"put":    op("Replace a moving feature"),
				"delete": op("Delete a moving feature"),
			},
			"/collections/{cid}/items/{fid}/tgsequence": map[string]any{
				"get": withParams(valueOp("Temporal geometry sequence (TemporalGeometrySequence; members addressable by their 1-based id)"),
					limitParam, bboxParam, datetimeParam, leafParam, subTrajectoryParam),
				"post": op("Append a temporally-disjoint member sequence"),
			},
			"/collections/{cid}/items/{fid}/tgsequence/{tgid}": map[string]any{
				"delete": op("Delete a temporal primitive geometry (member sequence) by id"),
			},
			"/collections/{cid}/items/{fid}/tgsequence/{tgid}/{qtype}": map[string]any{"get": valueOp("Derived query on a member geometry: distance | velocity | raster (acceleration → 501, not derivable for this motion model); raster reads the rasters of the raster collection `collection` along it, from band `band` (1 by default), kept to the values in `valueRange=lo,hi` when given")},
			"/collections/{cid}/items/{fid}/tproperties": map[string]any{
				// The document this route answers carries each property's name, type,
				// unit and links, and no valueSequence — which `temporalProperty`
				// makes optional. A flag that clips values has nothing to clip here,
				// so this route does not advertise one.
				"get": withParams(op("Stored temporal properties of a feature"),
					limitParam, datetimeParam),
				"post": op("Add one or more temporal properties (TReal | TInteger | TText | TBoolean) to a feature"),
			},
			"/collections/{cid}/items/{fid}/tproperties/{pname}": map[string]any{
				"get": withParams(valueOp("A stored temporal property as an OGC temporalProperty"),
					datetimeParam, leafParam, subTemporalValueParam),
				"post":   op("Append values to a temporal property (temporally disjoint; overlap → 409)"),
				"delete": op("Delete a temporal property"),
			},
			"/collections/{cid}/items/{fid}/tproperties/{pname}/{tvid}": map[string]any{
				"delete": op("Delete a temporal primitive value (member value sequence) by its 1-based id"),
			},
			"/collections/{cid}/items/{fid}/tproperties/{pname}/queries": map[string]any{
				"get":  op("List the continuous queries on a temporal property"),
				"post": op("Register a continuous query (a MobilityAPI extension following the Stream proposal for Moving Features): a lifted transform (operation), or a windowed aggregation (aggregation + window: COUNT | TUMBLING | HOPPING). Set live:true to source from pushed records, and topic to publish the results to that Kafka topic of MFAPI_KAFKA_BROKERS"),
			},
			"/collections/{cid}/items/{fid}/tproperties/{pname}/queries/{qid}": map[string]any{
				"get":    op("Continuous-query status (the cquery link object)"),
				"delete": op("Stop a continuous query"),
			},
			"/collections/{cid}/items/{fid}/tproperties/{pname}/queries/{qid}/stream": get("Continuous-query results as Server-Sent Events (see api/streaming-asyncapi.yaml)"),
			"/collections/{cid}/items/{fid}/tproperties/{pname}/queries/{qid}/ws":     get("Continuous-query results over a WebSocket, one JSON message each (see api/streaming-asyncapi.yaml)"),
			"/collections/{cid}/items/{fid}/tproperties/{pname}/ingest":               map[string]any{"post": op("Push a live record ({datetime, value}) to the live queries on the property")},
			"/collections/{cid}/items/{fid}/tgsequence/queries": map[string]any{
				"get":  op("List the geometry (position) continuous queries of a feature"),
				"post": op("Register a geometry continuous query streaming the moving feature's position, on the stream engine that engine names (flink, kafka, nebula, or meos-local for the service itself; the default is that of the service), or, with aggregation + window, one aggregate per window of its temporal geometry; topic publishes the results to that Kafka topic of MFAPI_KAFKA_BROKERS"),
			},
			"/collections/{cid}/items/{fid}/tgsequence/queries/{qid}": map[string]any{
				"get":    op("Geometry continuous-query status (the cquery link object)"),
				"delete": op("Stop a geometry continuous query"),
			},
			"/collections/{cid}/items/{fid}/tgsequence/queries/{qid}/stream": get("Moving-feature positions, or a window aggregate of its temporal geometry, as Server-Sent Events (see api/streaming-asyncapi.yaml)"),
			"/collections/{cid}/items/{fid}/tgsequence/queries/{qid}/ws":     get("Moving-feature positions, or a window aggregate of its temporal geometry, over a WebSocket (see api/streaming-asyncapi.yaml)"),
			"/collections/{cid}/tgsequence/queries": map[string]any{
				"get":  op("List the position continuous queries of a collection"),
				"post": op("Register a continuous query streaming the positions of every moving feature of the collection in timestamp order, each carrying the identifier of its feature; sample (seconds) samples each trajectory, speed plays the positions on the clock of their timestamps that many seconds in a second (sending every intervalMs the positions the clock has reached; without it, one position every intervalMs), engine names the stream engine that runs the query (flink, kafka, nebula, or meos-local for the service itself; the default is that of the service), and topic publishes the results to that Kafka topic of MFAPI_KAFKA_BROKERS"),
			},
			"/collections/{cid}/tgsequence/queries/{qid}": map[string]any{
				"get":    op("Collection position continuous-query status (the cquery link object)"),
				"delete": op("Stop a collection position continuous query"),
			},
			"/collections/{cid}/tgsequence/queries/{qid}/stream": get("The positions of the moving features of a collection, each with the identifier of its feature, as Server-Sent Events (see api/streaming-asyncapi.yaml)"),
			"/collections/{cid}/tgsequence/queries/{qid}/ws":     get("The positions of the moving features of a collection, each with the identifier of its feature, over a WebSocket (see api/streaming-asyncapi.yaml)"),
			"/collections/{cid}/export":                          get("Bulk lakehouse export: NDJSON, or ?format=parquet (WKB + bbox/time sidecar)"),
			"/collections/{cid}/coverage":                        get("OGC API - Coverages: the raster of one period of a raster collection, subset by bbox, datetime, subset and properties, as GeoTIFF or CoverageJSON"),
			"/v2.0":                                              get("OGC SensorThings API: the service document, its entity sets and the requirements the service implements"),
			"/v2.0/$metadata":                                    get("OGC SensorThings API: the data model, in the JSON representation of the OData Common Schema Definition Language"),
			"/v2.0/{path...}":                                    get("OGC SensorThings API: an entity set (Things, Locations, HistoricalLocations, Datastreams, Sensors, ObservedProperties, Observations, Features, FeatureTypes), an entity of it by its key, as Things('ships:1'), and from an entity its relations, its attributes, their raw value ($value) and the references of a relation ($ref), as Things('ships:1')/Datastreams"),
			"/collections/{cid}/schema":                          get("OGC API - Coverages: the fields of a raster collection, one per band"),
			"/collections/{cid}/bulk":                            map[string]any{"post": op("Bulk ingest (extension): a batch of (vehicleId, position, time) observations as GeoJSON Points or GeoParquet, optionally gzip/deflate/br/zstd-compressed; each is appended as one instant")},
		},
	}
	paths := doc["paths"].(map[string]any)
	for p, item := range edrPaths() {
		paths[p] = item
	}
	markOperations(paths)
	w.Header().Set("Content-Type", "application/vnd.oai.openapi+json;version=3.0")
	w.WriteHeader(200)
	json.NewEncoder(w).Encode(doc)
}

// export is the bulk lakehouse feed, streamed from a server-side cursor so
// memory is bounded for any size. Default is NDJSON (one Feature per line —
// DuckDB read_json_auto / Spark / pandas ingest it directly); ?format=parquet
// emits the columnar WKB + bbox/time sidecar form the lake can prune by space
// and time, and convert into the columnar temporal layout (MEOS-ARROW).
func export(w http.ResponseWriter, r *http.Request) {
	tbl, srid, err := collectionMeta(r.Context(), r.PathValue("cid"))
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	typ := collectionType(r.Context(), r.PathValue("cid"))
	where, tgExpr, args, ferr := itemFilters(tbl, typ, srid, r.URL.Query())
	if ferr != nil {
		httpErr(w, 400, ferr.Error())
		return
	}
	tail := ""
	if exportBatch > 0 {
		args = append(args, exportBatch)
		tail = " LIMIT $" + itoa(len(args))
	}
	generic := collectionGeneric(r.Context(), tbl)
	if r.URL.Query().Get("format") == "parquet" {
		streamParquet(w, r, tbl, typ, tgExpr, where, tail, args, generic)
		return
	}
	sql := "SELECT id, " + propSel(generic) + ", asMFJSON(" + tgExpr + ") " +
		"FROM " + ident(tbl) + " " + where + " ORDER BY id" + tail
	rows, err := db.Query(r.Context(), sql, args...)
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	defer rows.Close()
	w.Header().Set("Content-Type", "application/x-ndjson")
	bw := bufio.NewWriterSize(w, 64*1024)
	defer bw.Flush()
	n := 0
	for rows.Next() {
		id, props, tgeom, serr := scanExportRow(rows, generic)
		if serr != nil {
			break
		}
		feat, ferr := buildExportFeature(id, props, tgeom)
		if ferr != nil {
			break
		}
		bw.Write(feat)
		bw.WriteByte('\n')
		if n++; n%256 == 0 {
			bw.Flush()
		}
	}
}

// pqRow is the lakehouse Parquet schema: the trajectory WKB plus a bbox/time
// sidecar (xmin..tmax) so the lake prunes row groups by space and time.
type pqRow struct {
	ID   int64   `parquet:"id"`
	MMSI int64   `parquet:"mmsi"`
	Name string  `parquet:"name"`
	WKB  []byte  `parquet:"trajectory_wkb"`
	Xmin float64 `parquet:"xmin"`
	Ymin float64 `parquet:"ymin"`
	Xmax float64 `parquet:"xmax"`
	Ymax float64 `parquet:"ymax"`
	Tmin string  `parquet:"tmin"`
	Tmax string  `parquet:"tmax"`
}

// pqRowGeneric is the Parquet schema for collections with generic properties:
// the feature properties travel as one JSON column beside the WKB + sidecar.
type pqRowGeneric struct {
	ID         int64   `parquet:"id"`
	Properties string  `parquet:"properties"`
	WKB        []byte  `parquet:"trajectory_wkb"`
	Xmin       float64 `parquet:"xmin"`
	Ymin       float64 `parquet:"ymin"`
	Xmax       float64 `parquet:"xmax"`
	Ymax       float64 `parquet:"ymax"`
	Tmin       string  `parquet:"tmin"`
	Tmax       string  `parquet:"tmax"`
}

// streamParquet writes Parquet from a server-side cursor, flushing a row group
// every few thousand rows so memory stays bounded and each row group carries
// its own min/max statistics for predicate pushdown. The trajectory geometry
// materialises once per row (g) so the sidecar accessors do not re-clip.
func streamParquet(w http.ResponseWriter, r *http.Request, tbl, typ, tgExpr, where, tail string, args []any, generic bool) {
	b := boxOf(typ, "g")
	sidecar := " asBinary(g), Xmin(" + b + "), Ymin(" + b + "), Xmax(" + b + "), Ymax(" + b + ")," +
		" CAST(Tmin(" + b + ") AS text), CAST(Tmax(" + b + ") AS text) FROM (" +
		"SELECT id, %s " + tgExpr + " AS g FROM " + ident(tbl) + " " + where + " ORDER BY id" + tail + ") s"
	w.Header().Set("Content-Type", "application/vnd.apache.parquet")
	w.Header().Set("Content-Disposition", `attachment; filename="`+tbl+`.parquet"`)
	if generic {
		sql := "SELECT id, props," + fmt.Sprintf(sidecar, "CAST(coalesce(properties,CAST('{}' AS jsonb)) AS text) AS props,")
		rows, err := db.Query(r.Context(), sql, args...)
		if err != nil {
			httpErr(w, 500, err.Error())
			return
		}
		defer rows.Close()
		pw := parquet.NewGenericWriter[pqRowGeneric](w)
		defer pw.Close()
		batch := make([]pqRowGeneric, 0, parquetRG)
		emit := func() bool {
			if len(batch) == 0 {
				return true
			}
			if _, e := pw.Write(batch); e != nil {
				return false
			}
			pw.Flush()
			batch = batch[:0]
			return true
		}
		for rows.Next() {
			var x pqRowGeneric
			if err := rows.Scan(&x.ID, &x.Properties, &x.WKB, &x.Xmin, &x.Ymin, &x.Xmax, &x.Ymax, &x.Tmin, &x.Tmax); err != nil {
				break
			}
			batch = append(batch, x)
			if len(batch) == parquetRG && !emit() {
				break
			}
		}
		emit()
		return
	}
	sql := "SELECT id, mmsi, name," + fmt.Sprintf(sidecar, "coalesce(mmsi,0) AS mmsi, coalesce(name,'') AS name,")
	rows, err := db.Query(r.Context(), sql, args...)
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	defer rows.Close()
	pw := parquet.NewGenericWriter[pqRow](w)
	defer pw.Close()
	batch := make([]pqRow, 0, parquetRG)
	emit := func() bool { // one row group per batch: memory bounded by parquetRG, each group carries its own stats
		if len(batch) == 0 {
			return true
		}
		if _, e := pw.Write(batch); e != nil {
			return false
		}
		pw.Flush()
		batch = batch[:0]
		return true
	}
	for rows.Next() {
		var x pqRow
		if err := rows.Scan(&x.ID, &x.MMSI, &x.Name, &x.WKB, &x.Xmin, &x.Ymin, &x.Xmax, &x.Ymax, &x.Tmin, &x.Tmax); err != nil {
			break
		}
		batch = append(batch, x)
		if len(batch) == parquetRG && !emit() {
			break
		}
	}
	emit()
}

func postItem(w http.ResponseWriter, r *http.Request) {
	tbl, srid, err := collectionMeta(r.Context(), r.PathValue("cid"))
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	typ := collectionType(r.Context(), r.PathValue("cid"))
	var feat struct {
		ID         json.Number     `json:"id"`
		Properties map[string]any  `json:"properties"`
		CRS        json.RawMessage `json:"crs"`
		TG         map[string]any  `json:"temporalGeometry"`
	}
	if err := json.NewDecoder(r.Body).Decode(&feat); err != nil || feat.TG == nil {
		httpErr(w, 400, "invalid Feature / missing temporalGeometry")
		return
	}
	if interp, ok := feat.TG["interpolation"].(string); ok {
		m, err := mdbInterp(interp)
		if err != nil {
			httpErr(w, errStatus(err, 400), err.Error())
			return
		}
		feat.TG["interpolation"] = m
	}
	tgBytes, _ := json.Marshal(feat.TG)
	// default to the collection CRS; an explicit feature crs overrides it
	srid, err = featureCRS(r.Context(), feat.CRS, srid)
	if err != nil {
		httpErr(w, errStatus(err, 400), err.Error())
		return
	}
	id, _ := feat.ID.Int64()
	var execErr error
	if collectionGeneric(r.Context(), tbl) {
		read, usesSRID := tripReader(typ, 3, 4)
		_, execErr = db.Exec(r.Context(),
			"INSERT INTO "+ident(tbl)+"(id,properties,trip) VALUES ($1,CAST($2 AS jsonb), "+read+")",
			withSRID([]any{id, propsJSON(feat.Properties), string(tgBytes), srid}, usesSRID)...)
	} else {
		name, _ := feat.Properties["name"].(string)
		read, usesSRID := tripReader(typ, 4, 5)
		_, execErr = db.Exec(r.Context(),
			"INSERT INTO "+ident(tbl)+"(id,mmsi,name,trip) VALUES ($1,$2,$3, "+read+")",
			withSRID([]any{id, nil, name, string(tgBytes), srid}, usesSRID)...)
	}
	if execErr != nil {
		httpErr(w, 400, "ingest failed: "+execErr.Error())
		return
	}
	writeJSON(w, 201, map[string]any{"message": "created", "id": strconv.FormatInt(id, 10)})
}

// featureTG decodes the temporalGeometry and name from a posted Feature (or a
// bare temporalGeometry), mapping the OGC interpolation token to MobilityDB.
func featureTG(r *http.Request) (tgText string, props map[string]any, err error) {
	var raw map[string]any
	if e := json.NewDecoder(r.Body).Decode(&raw); e != nil {
		return "", nil, errors.New("invalid JSON body")
	}
	tg := raw
	if inner, ok := raw["temporalGeometry"].(map[string]any); ok {
		tg = inner
	}
	if tg["type"] == nil {
		return "", nil, errors.New("missing temporalGeometry")
	}
	if interp, ok := tg["interpolation"].(string); ok {
		m, err := mdbInterp(interp)
		if err != nil {
			return "", nil, err
		}
		tg["interpolation"] = m
	}
	if p, ok := raw["properties"].(map[string]any); ok {
		props = p
	}
	b, _ := json.Marshal(tg)
	return string(b), props, nil
}

// propsJSON serialises a feature's properties object for a generic collection's
// jsonb column ('{}' when absent).
func propsJSON(props map[string]any) string {
	if props == nil {
		return "{}"
	}
	b, _ := json.Marshal(props)
	return string(b)
}

// putItem replaces a moving feature's temporal geometry (and name).
func putItem(w http.ResponseWriter, r *http.Request) {
	tbl, srid, err := collectionMeta(r.Context(), r.PathValue("cid"))
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	typ := collectionType(r.Context(), r.PathValue("cid"))
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	tgText, props, derr := featureTG(r)
	if derr != nil {
		httpErr(w, 400, derr.Error())
		return
	}
	var ct int64
	if collectionGeneric(r.Context(), tbl) {
		read, usesSRID := tripReader(typ, 3, 4)
		ct, err = db.Exec(r.Context(),
			"UPDATE "+ident(tbl)+" SET properties=CAST($2 AS jsonb), trip="+read+" WHERE id=$1",
			withSRID([]any{fid, propsJSON(props), tgText, srid}, usesSRID)...)
	} else {
		name, _ := props["name"].(string)
		read, usesSRID := tripReader(typ, 3, 4)
		ct, err = db.Exec(r.Context(),
			"UPDATE "+ident(tbl)+" SET name=$2, trip="+read+" WHERE id=$1",
			withSRID([]any{fid, name, tgText, srid}, usesSRID)...)
	}
	if err != nil {
		httpErr(w, 400, "update failed: "+err.Error())
		return
	}
	if ct == 0 {
		httpErr(w, 404, "feature not found")
		return
	}
	writeJSON(w, 200, map[string]any{"message": "replaced", "id": strconv.Itoa(fid)})
}

// deleteItem removes a moving feature and any temporal properties stored on it.
func deleteItem(w http.ResponseWriter, r *http.Request) {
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
	ct, err := db.Exec(r.Context(), "DELETE FROM "+ident(tbl)+" WHERE id=$1", fid)
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	if ct == 0 {
		httpErr(w, 404, "feature not found")
		return
	}
	purgeTProps(r.Context(), "cid=$1 AND fid=$2", cid, fid)
	w.WriteHeader(204)
}

// purgeTProps deletes stored temporal properties matching the WHERE clause; it
// is a no-op when no property has ever been stored (the table is absent).
func purgeTProps(ctx context.Context, where string, args ...any) {
	if tpropertyStored(ctx) {
		db.Exec(ctx, "DELETE FROM mf_tproperty WHERE "+where, args...)
	}
}

// postTgSequence appends a temporally-disjoint sub-trajectory to the feature's
// temporal geometry. MobilityDB's merge rejects time overlap (mapped to 409).
func postTgSequence(w http.ResponseWriter, r *http.Request) {
	tbl, srid, err := collectionMeta(r.Context(), r.PathValue("cid"))
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	typ := collectionType(r.Context(), r.PathValue("cid"))
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	tgText, _, derr := featureTG(r)
	if derr != nil {
		httpErr(w, 400, derr.Error())
		return
	}
	read, usesSRID := tripReader(typ, 2, 3)
	ct, err := db.Exec(r.Context(),
		"UPDATE "+ident(tbl)+" SET trip="+sqlFn("merge", typ)+"(trip, "+read+") WHERE id=$1",
		withSRID([]any{fid, tgText, srid}, usesSRID)...)
	if err != nil {
		if strings.Contains(err.Error(), "overlap") {
			httpErr(w, 409, "the sub-trajectory overlaps the existing temporal geometry in time: "+err.Error())
			return
		}
		httpErr(w, 400, "append failed: "+err.Error())
		return
	}
	if ct == 0 {
		httpErr(w, 404, "feature not found")
		return
	}
	// Annex A requires 201 or 202 of this POST: appending a temporal primitive
	// geometry creates a member of the feature's temporal geometry.
	writeJSON(w, 201, map[string]any{"message": "appended", "id": strconv.Itoa(fid)})
}

// postTProperties registers one or more stored temporal properties on a feature
// (the body is a single temporalProperty object or an array of them). Each value
// is parsed by MobilityDB's type-specific *FromMFJSON and stored as a native
// temporal value, so it is queryable with the same operators as the trajectory.
func postTProperties(w http.ResponseWriter, r *http.Request) {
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
	var raw json.RawMessage
	if e := json.NewDecoder(r.Body).Decode(&raw); e != nil {
		httpErr(w, 400, "invalid JSON body")
		return
	}
	var list []map[string]any
	if e := json.Unmarshal(raw, &list); e != nil {
		var one map[string]any
		if e2 := json.Unmarshal(raw, &one); e2 != nil {
			httpErr(w, 400, "invalid temporal property body")
			return
		}
		list = []map[string]any{one}
	}
	if len(list) == 0 {
		httpErr(w, 400, "no temporal property supplied")
		return
	}
	// The body is checked before a transaction opens, so a request that cannot succeed
	// costs none.
	for _, p := range list {
		if uom := propForm(p); !conformantForm(uom) {
			httpErr(w, 400, "a unit of measure is an absolute URI or a string of exactly three "+
				"characters, which is what the temporalProperty schema admits: "+uom)
			return
		}
	}
	tx, err := db.Begin(r.Context())
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	defer tx.Rollback(r.Context())
	var one int
	if err := tx.QueryRow(r.Context(), "SELECT 1 FROM "+ident(tbl)+" WHERE id=$1", fid).Scan(&one); err != nil {
		httpErr(w, 404, "feature not found")
		return
	}
	if err := ensureTPropTable(r.Context(), tx); err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	names := make([]string, 0, len(list))
	for _, p := range list {
		name, _ := p["name"].(string)
		if name == "" {
			httpErr(w, 400, "temporal property requires a name")
			return
		}
		typeTok, _ := p["type"].(string)
		tt, ok := tPropType(typeTok)
		if !ok {
			httpErr(w, 400, "unsupported temporal property type: "+typeTok)
			return
		}
		uom := propForm(p)
		mfjson, perr := tPropMFJSON(tt.mf, tt.defInterp, p)
		if perr != nil {
			httpErr(w, errStatus(perr, 400), perr.Error())
			return
		}
		if _, e := tx.Exec(r.Context(),
			"INSERT INTO mf_tproperty (cid,fid,name,ptype,uom,description,"+tt.col+") VALUES ($1,$2,$3,$4,$5,$6,"+tt.cast+"FromMFJSON($7))",
			cid, fid, name, tt.stored(), uom, strOf(p["description"]), mfjson); e != nil {
			if strings.Contains(e.Error(), "duplicate key") {
				httpErr(w, 409, "temporal property already exists: "+name)
				return
			}
			httpErr(w, 400, "store temporal property failed: "+e.Error())
			return
		}
		names = append(names, name)
	}
	if err := tx.Commit(r.Context()); err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 201, map[string]any{"message": "created", "temporalProperties": names})
}

// postTPropertyValues appends more values to a stored temporal property; the new
// values must be temporally disjoint from the existing ones (overlap → 409).
func postTPropertyValues(w http.ResponseWriter, r *http.Request) {
	cid, name := r.PathValue("cid"), r.PathValue("pname")
	if _, _, err := collectionMeta(r.Context(), cid); err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	var ptype string
	err = db.QueryRow(r.Context(), "SELECT ptype FROM mf_tproperty WHERE cid=$1 AND fid=$2 AND name=$3", cid, fid, name).Scan(&ptype)
	if errors.Is(err, ErrNoRows) {
		httpErr(w, 404, "unknown temporal property: "+name)
		return
	}
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	tt, ok := tPropType(ptype)
	if !ok {
		httpErr(w, 500, "stored property has an unknown type: "+ptype)
		return
	}
	var body map[string]any
	if e := json.NewDecoder(r.Body).Decode(&body); e != nil {
		httpErr(w, 400, "invalid JSON body")
		return
	}
	mfjson, perr := tPropMFJSON(tt.mf, tt.defInterp, body)
	if perr != nil {
		httpErr(w, errStatus(perr, 400), perr.Error())
		return
	}
	ct, e := db.Exec(r.Context(),
		"UPDATE mf_tproperty SET "+tt.col+"="+sqlFn("merge", tt.cast)+"("+tt.col+", "+tt.cast+"FromMFJSON($4)) WHERE cid=$1 AND fid=$2 AND name=$3",
		cid, fid, name, mfjson)
	if e != nil {
		if strings.Contains(e.Error(), "overlap") || strings.Contains(e.Error(), "common timestamp") {
			httpErr(w, 409, "the new values overlap the existing ones in time: "+e.Error())
			return
		}
		httpErr(w, 400, "append failed: "+e.Error())
		return
	}
	if ct == 0 {
		httpErr(w, 404, "unknown temporal property: "+name)
		return
	}
	// Annex A requires 201 or 202 of this POST: appending values creates temporal
	// primitive values of the property.
	writeJSON(w, 201, map[string]any{"message": "appended", "name": name})
}

// deleteTProperty removes a stored temporal property from a feature.
func deleteTProperty(w http.ResponseWriter, r *http.Request) {
	cid, name := r.PathValue("cid"), r.PathValue("pname")
	if _, _, err := collectionMeta(r.Context(), cid); err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	if !tpropertyStored(r.Context()) {
		httpErr(w, 404, "unknown temporal property: "+name)
		return
	}
	ct, e := db.Exec(r.Context(), "DELETE FROM mf_tproperty WHERE cid=$1 AND fid=$2 AND name=$3", cid, fid, name)
	if e != nil {
		httpErr(w, 500, e.Error())
		return
	}
	if ct == 0 {
		httpErr(w, 404, "unknown temporal property: "+name)
		return
	}
	w.WriteHeader(204)
}

// deleteTPropertyValue removes one temporal primitive value from a stored
// temporal property, addressed by its 1-based index into the property's
// composing sequences. SIBLING-FROM deleteTgSequence, which addresses a
// temporal primitive geometry of the same feature the same way.
func deleteTPropertyValue(w http.ResponseWriter, r *http.Request) {
	cid, name := r.PathValue("cid"), r.PathValue("pname")
	if _, _, err := collectionMeta(r.Context(), cid); err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	tv, err := strconv.Atoi(r.PathValue("tvid"))
	if err != nil || tv < 1 {
		httpErr(w, 400, "invalid temporal value id (1-based index into the property's values)")
		return
	}
	var ptype string
	err = db.QueryRow(r.Context(), "SELECT ptype FROM mf_tproperty WHERE cid=$1 AND fid=$2 AND name=$3", cid, fid, name).Scan(&ptype)
	if errors.Is(err, ErrNoRows) {
		httpErr(w, 404, "unknown temporal property: "+name)
		return
	}
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	tt, ok := tPropType(ptype)
	if !ok {
		httpErr(w, 500, "stored property has an unknown type: "+ptype)
		return
	}
	var nseq *int
	err = db.QueryRow(r.Context(),
		"SELECT numSequences("+tt.col+") FROM mf_tproperty WHERE cid=$1 AND fid=$2 AND name=$3", cid, fid, name).Scan(&nseq)
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	if nseq == nil || tv > *nseq {
		httpErr(w, 404, "no temporal value #"+itoa(tv)+" for this property")
		return
	}
	if *nseq == 1 {
		httpErr(w, 409, "the property has a single temporal value; delete the property (DELETE .../tproperties/{pname}) to remove it")
		return
	}
	// Remove the value by deleting its time span; deleteTime drops a whole
	// composing sequence and keeps the other values distinct.
	_, err = db.Exec(r.Context(),
		"UPDATE mf_tproperty SET "+tt.col+" = deleteTime("+tt.col+", getTime(sequenceN("+tt.col+", $4))) WHERE cid=$1 AND fid=$2 AND name=$3",
		cid, fid, name, tv)
	if err != nil {
		httpErr(w, 400, "delete failed: "+err.Error())
		return
	}
	w.WriteHeader(204)
}

// deleteTgSequence: the feature carries a single inseparable temporal geometry.
// deleteTgSequence removes one temporal primitive geometry (a member sequence)
// from the feature's tgeompoint sequence set, addressed by its 1-based index.
func deleteTgSequence(w http.ResponseWriter, r *http.Request) {
	tbl, _, err := collectionMeta(r.Context(), r.PathValue("cid"))
	if err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	tg, err := strconv.Atoi(r.PathValue("tgid"))
	if err != nil || tg < 1 {
		httpErr(w, 400, "invalid temporal geometry id (1-based index into the sequence)")
		return
	}
	var nseq *int
	err = db.QueryRow(r.Context(), "SELECT numSequences(trip) FROM "+ident(tbl)+" WHERE id=$1", fid).Scan(&nseq)
	if errors.Is(err, ErrNoRows) {
		httpErr(w, 404, "feature not found")
		return
	}
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	if nseq == nil || tg > *nseq {
		httpErr(w, 404, "no temporal geometry #"+itoa(tg)+" for this feature")
		return
	}
	if *nseq == 1 {
		httpErr(w, 409, "the feature has a single temporal geometry; delete the feature (DELETE .../items/{fid}) to remove it")
		return
	}
	// Remove the member by deleting its time span; deleteTime drops a whole
	// composing sequence and keeps the other members distinct.
	_, err = db.Exec(r.Context(),
		"UPDATE "+ident(tbl)+" SET trip = deleteTime(trip, getTime(sequenceN(trip, $2))) WHERE id = $1", fid, tg)
	if err != nil {
		httpErr(w, 400, "delete failed: "+err.Error())
		return
	}
	w.WriteHeader(204)
}

// small helpers
func itoa(n int) string  { return strconv.Itoa(n) }
func strOf(v any) string { s, _ := v.(string); return s }
func first(q map[string][]string, k string) string {
	if v := q[k]; len(v) > 0 {
		return v[0]
	}
	return ""
}
func splitInterval(s string) (string, string, bool) {
	if i := strings.IndexByte(s, '/'); i > 0 {
		return s[:i], s[i+1:], true
	}
	return "", "", false
}
func cloneQuery(q map[string][]string) url.Values {
	v := url.Values{}
	for k, vs := range q {
		v[k] = append([]string(nil), vs...)
	}
	return v
}
