//go:build duckdb

package main

// The temporal properties of a feature over DuckDB, as #TestATSTPropertiesGetSuccess
// reads them over MobilityDB: #tpropertyStored probes mf_tproperty by a
// SELECT that DuckDB answers as PostgreSQL does. The listing reads the names,
// types and units alone, so plain DuckDB tables stand for the conformance
// fixture and no MobilityDuck is loaded.

import (
	"context"
	"encoding/json"
	"testing"
)

func TestDuckListsTheTemporalProperties(t *testing.T) {
	t.Setenv("MFAPI_DUCKDB_EXTS", "")
	b, err := openDuck("duckdb://")
	if err != nil {
		t.Fatal(err)
	}
	prev := db
	db = b
	defer func() { db = prev; b.Close() }()
	for _, q := range []string{
		"CREATE TABLE collections (id text PRIMARY KEY, title text, description text, item_type text, crs integer)",
		"INSERT INTO collections VALUES ('conformance', 'conformance', '', 'movingfeature', 25832)",
		"CREATE TABLE conformance (id integer PRIMARY KEY)",
		"INSERT INTO conformance VALUES (1), (2)",
		"CREATE TABLE mf_tproperty (cid text, fid bigint, name text, ptype text, uom text, description text)",
		"INSERT INTO mf_tproperty VALUES ('conformance', 1, 'speed', 'TReal', 'km_h-1', 'Speed'), " +
			"('conformance', 1, 'status', 'TText', '', 'Status'), ('conformance', 2, 'speed', 'TReal', '', '')",
	} {
		if _, err := db.Exec(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rec := atsDo(t, newMux(), "GET", "/collections/conformance/items/1/tproperties", "")
	if rec.Code != 200 {
		t.Fatalf("GET tproperties = %d (%s)", rec.Code, rec.Body.String())
	}
	var got struct {
		Props []struct {
			Name string `json:"name"`
			Type string `json:"type"`
		} `json:"temporalProperties"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Props) != 2 || got.Props[0].Name != "speed" || got.Props[1].Name != "status" {
		t.Errorf("temporal properties = %+v, want speed and status", got.Props)
	}
	if rec := atsDo(t, newMux(), "GET", "/collections/conformance/items/1/tproperties/heading", ""); rec.Code != 404 {
		t.Errorf("GET an absent property = %d, want 404", rec.Code)
	}
}
