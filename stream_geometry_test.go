package main

import "testing"

// parsePositionsMFJSON reads (timestamp, coordinates) positions from both the
// flat and the sequence-set MovingPoint MF-JSON forms, each with the number of
// its sequence.
func TestParsePositionsMFJSON(t *testing.T) {
	flat := `{"type":"MovingPoint","datetimes":["2026-02-26T08:00:00Z","2026-02-26T08:00:20Z"],
	          "coordinates":[[12.50,55.70],[12.52,55.71]]}`
	got, err := parsePositionsMFJSON([]byte(flat))
	if err != nil || len(got) != 2 {
		t.Fatalf("flat parse = %v, %v", got, err)
	}
	c0, _ := got[0]["coordinates"].([]any)
	if len(c0) != 2 || c0[0] != 12.50 || c0[1] != 55.70 {
		t.Errorf("first position coordinates wrong: %v", got[0]["coordinates"])
	}

	for i, p := range got {
		if p["sequence"] != 1 {
			t.Errorf("flat position %d is in sequence %v, want 1", i, p["sequence"])
		}
	}

	seqset := `{"type":"MovingPoint","sequences":[
	  {"datetimes":["2026-02-26T08:00:00Z","2026-02-26T08:00:10Z"],"coordinates":[[12.50,55.70],[12.51,55.70]]},
	  {"datetimes":["2026-02-26T08:00:20Z"],"coordinates":[[12.52,55.71]]}]}`
	got, err = parsePositionsMFJSON([]byte(seqset))
	if err != nil || len(got) != 3 {
		t.Fatalf("sequence-set parse = %v, %v", got, err)
	}
	for i, want := range []int{1, 1, 2} {
		if got[i]["sequence"] != want {
			t.Errorf("position %d is in sequence %v, want %d", i, got[i]["sequence"], want)
		}
	}

	if _, err := parsePositionsMFJSON([]byte(`{"type":"MovingPoint"}`)); err == nil {
		t.Error("expected an error for a document with no positions")
	}
}
