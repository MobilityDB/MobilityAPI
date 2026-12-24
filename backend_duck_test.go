//go:build duckdb

package main

// Every DuckDB connection of #openDuck answers in UTC, as #openBackend pins
// each PostgreSQL one, so asMFJSON writes the same datetimes over either
// engine whatever the zone of the machine the tier runs on.

import (
	"context"
	"testing"
)

func TestDuckConnectionsAreInUTC(t *testing.T) {
	t.Setenv("MFAPI_DUCKDB_EXTS", "")
	t.Setenv("TZ", "Europe/Brussels")
	b, err := openDuck("duckdb://")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	var zone, ts string
	if err := b.QueryRow(context.Background(), "SELECT current_setting('TimeZone'), "+
		"CAST(CAST('2026-01-01 08:00:00+00' AS TIMESTAMPTZ) AS VARCHAR)").Scan(&zone, &ts); err != nil {
		t.Fatal(err)
	}
	if zone != "UTC" || ts != "2026-01-01 08:00:00+00" {
		t.Errorf("zone %q writes %q, want UTC writing 2026-01-01 08:00:00+00", zone, ts)
	}
}
