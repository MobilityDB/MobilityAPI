package main

// The conformance fixture's feature table has no ship_type column, so every
// feature is of type Other (#collectionShipTyped). Alpha's speed is 12.5 at
// 08:00, 14 at 08:10, 11.25 at 08:25 and 13.75 at 08:45; Bravo's 9 at 09:00
// and 10.5 at 09:30, both linear. Sampled every 10 minutes, the buckets run
// from 08:00 to 09:30, the one of 08:50 without a sample.

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func TestLiveTimeseriesWithoutShipType(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	rec := atsDo(t, mux, "GET", "/collections/conformance/timeseries", "")
	if rec.Code != 200 {
		t.Fatalf("GET timeseries = %d (%s), want 200", rec.Code, rec.Body.String())
	}
	var got struct {
		Buckets []int64               `json:"buckets"`
		Series  map[string][]*float64 `json:"series"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	first := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC).Unix()
	if len(got.Buckets) != 10 || got.Buckets[0] != first || got.Buckets[9] != first+9*600 {
		t.Fatalf("buckets = %v, want 10 from %d every 600 s", got.Buckets, first)
	}
	if len(got.Series) != 1 || got.Series["Other"] == nil {
		t.Fatalf("series = %v, want the one of type Other", got.Series)
	}
	want := []float64{12.5, 14, 14 - 2.75*10/15, 11.25 + 2.5*5/20, 11.25 + 2.5*15/20,
		math.NaN(), 9, 9.5, 10, 10.5}
	for i, v := range got.Series["Other"] {
		switch {
		case math.IsNaN(want[i]):
			if v != nil {
				t.Errorf("bucket %d = %v, want none", i, *v)
			}
		case v == nil:
			t.Errorf("bucket %d is empty, want %v", i, want[i])
		case math.Abs(*v-want[i]) > 1e-9:
			t.Errorf("bucket %d = %v, want %v", i, *v, want[i])
		}
	}
}
