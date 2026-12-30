// The metadata document of the SensorThings service (OGC 23-019, clause 9.4): the
// data model it serves, in the JSON representation of the OData Common Schema
// Definition Language 4.01. It is #staModel written in that language, so it
// states what the tables of the standard do.
package main

import (
	"net/http"
	"strings"
)

// staNamespace and staContainer are the names Annex C gives the schema and the
// container of the entity sets.
const (
	staNamespace = "org.OGC.STA"
	staContainer = "SensorThingsV2"
)

// staCoreVocabulary is where OASIS publishes the OData vocabulary whose term
// Description states the meaning of an attribute the standard does not have.
const staCoreVocabulary = "https://oasis-tcs.github.io/odata-vocabularies/vocabularies/Org.OData.Core.V1.json"

// staEdmTypes are the OData types of the data types the tables of the model name:
// those of Table 24 and the complex types of clause 9.3.
var staEdmTypes = map[string]string{
	"ANY":            "Edm.Untyped",
	"String":         "Edm.String",
	"URI":            "Edm.String",
	"IANA-MediaType": "Edm.String",
	"Geometry":       "Edm.Geometry",
	"TM_Instant":     "Edm.DateTimeOffset",
	"TM_Interval":    staNamespace + ".TM_Interval",
	"TM_Period":      staNamespace + ".TM_Period",
	"Boolean":        "Edm.Boolean",
	"TM_Object":      staNamespace + ".TM_Object",
	"JSON_Object":    staNamespace + ".Object",
}

// staEdmType is the OData type of an attribute. The key of an entity type is a
// primitive type in OData, and an id of this service is a string.
func staEdmType(a staAttribute) string {
	if a.name == "id" {
		return "Edm.String"
	}
	// JSON_Object (SWE-Common AbstractDataComponent) is a JSON_Object
	name, _, _ := strings.Cut(a.typ, " ")
	return staEdmTypes[name]
}

// staMetadata is the metadata document. A property is not nullable unless it says
// so, and an Edm.String unless it names another type.
func staMetadata() map[string]any {
	instant := map[string]any{"$Type": "Edm.DateTimeOffset"}
	schema := map[string]any{
		"Object":      map[string]any{"$Kind": "ComplexType", "$OpenType": true},
		"TM_Interval": map[string]any{"$Kind": "ComplexType", "start": instant, "end": instant},
		"TM_Period": map[string]any{"$Kind": "ComplexType", "start": instant, "end": instant,
			"@Core.Description": "The extent of a set of times, from the first to the last, both inclusive"},
		"TM_Object": map[string]any{"$Kind": "ComplexType", "start": instant,
			"end": map[string]any{"$Type": "Edm.DateTimeOffset", "$Nullable": true}},
	}
	typeOf := map[string]string{}
	for _, e := range staModel {
		typeOf[e.set] = staNamespace + "." + e.name
	}
	container := map[string]any{"$Kind": "EntityContainer"}
	for _, e := range staModel {
		typ := map[string]any{"$Kind": "EntityType", "$Key": []string{"id"}}
		for _, a := range e.attributes {
			p := map[string]any{}
			if t := staEdmType(a); t != "Edm.String" {
				p["$Type"] = t
			}
			if t := staEdmType(a); t == "Edm.Geometry" {
				p["$SRID"] = 4326
			}
			if !a.required {
				p["$Nullable"] = true
			}
			if a.meaning != "" {
				p["@Core.Description"] = a.meaning
			}
			typ[a.name] = p
		}
		bindings := map[string]any{}
		for _, r := range e.relations {
			p := map[string]any{"$Kind": "NavigationProperty", "$Type": typeOf[r.target]}
			if r.many {
				p["$Collection"] = true
			} else if !r.required {
				p["$Nullable"] = true
			}
			typ[r.name] = p
			bindings[r.name] = r.target
		}
		schema[e.name] = typ
		container[e.set] = map[string]any{"$Collection": true, "$Type": typeOf[e.set],
			"$NavigationPropertyBinding": bindings}
	}
	schema[staContainer] = container
	return map[string]any{"$Version": "4.01", "$EntityContainer": staNamespace + "." + staContainer,
		"$Reference": map[string]any{staCoreVocabulary: map[string]any{"$Include": []map[string]string{
			{"$Namespace": "Org.OData.Core.V1", "$Alias": "Core"}}}},
		staNamespace: schema}
}

// staMetadataDocument answers GET /v2.0/$metadata.
func staMetadataDocument(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, staMetadata())
}

// staRequirements are the requirements classes the service implements and the
// requirements of its reads and of their binding, as its service document lists
// them.
var staRequirements = []string{
	"http://www.opengis.net/spec/sensorthings/2.0/req-class/datamodel/core",
	"http://www.opengis.net/spec/sensorthings/2.0/req-class/api/abstract",
	"http://www.opengis.net/spec/sensorthings/2.0/req-class/api/read",
	"http://www.opengis.net/spec/sensorthings/2.0/req-class/binding/http",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/paths",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/precedence",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/select",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/select_distinct",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/format",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/expand",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/top",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/skip",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/pagination",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/orderby",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/filter",
	"http://www.opengis.net/spec/sensorthings/2.0/req/api/read/options/count",
	"http://www.opengis.net/spec/sensorthings/2.0/req/binding/http/advertisement",
	"http://www.opengis.net/spec/sensorthings/2.0/req/binding/http/request_response",
}

// staServiceDocument answers the service root (clause 9.9.2.2): the entity sets,
// what the service implements, the address it is reached at over HTTP (clause
// 10.2), and the links that make it a landing page of OGC API - Common (clause
// 12.2). It names the functions $filter and $orderby evaluate, and the broker of the
// MQTT binding while it runs (clause 11.2).
func staServiceDocument(w http.ResponseWriter, r *http.Request) {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	sets := []map[string]string{}
	for _, e := range staModel {
		sets = append(sets, map[string]string{"name": e.set, "url": staRoot + e.set})
	}
	settings := map[string]any{
		"conformance": staRequirements,
		"functions":   staFunctionNames(),
		"http://www.opengis.net/spec/sensorthings/2.0/req/binding/http": map[string]any{
			"endpoints": []string{scheme + "://" + r.Host + strings.TrimSuffix(staRoot, "/")}},
	}
	if broker := staBroker.Load(); broker != nil {
		settings["conformance"] = append(append([]string(nil), staRequirements...), staMQTTRequirements...)
		settings[staBinding] = map[string]any{"endpoints": broker.endpoints(r.Host)}
	}
	writeJSON(w, 200, map[string]any{
		"@context":       staRoot + "$metadata",
		"value":          sets,
		"serverSettings": settings,
		"title":          "MobilityAPI-go",
		"description":    "OGC SensorThings API over MobilityDB",
		"links": []map[string]string{
			{"rel": relConformance, "href": "/conformance", "type": "application/json"},
			{"rel": "service-desc", "href": "/api", "type": "application/vnd.oai.openapi+json;version=3.0"},
			{"rel": "service-desc", "href": staRoot + "$metadata", "type": "application/json"},
		}})
}
