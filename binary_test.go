package main

// The binary response (binary.go): a request naming application/octet-stream
// ahead of JSON receives the value asBinary writes, and the bytes read back by
// <type>FromBinary are the value the MF-JSON document states.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
)

// atsDoAccept is #atsDo for a GET carrying an Accept header.
func atsDoAccept(t *testing.T, mux *http.ServeMux, path, accept string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest("GET", path, nil)
	r.Header.Set("Accept", accept)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, r)
	return rec
}

// The media type named first wins, and naming none of the binary one keeps JSON.
func TestWantsBinary(t *testing.T) {
	for accept, want := range map[string]bool{
		"":                         false,
		"*/*":                      false,
		"application/json":         false,
		"application/octet-stream": true,
		"application/octet-stream, application/json": true,
		"application/json, application/octet-stream": false,
		"image/png": false,
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("Accept", accept)
		if got := wantsBinary(r); got != want {
			t.Errorf("wantsBinary(Accept: %q) = %v, want %v", accept, got, want)
		}
	}
}

// sameValue reports whether the bytes, read by the SQL expression `read` of $1,
// state the MF-JSON the SQL `want` gives, failing the test when either does not
// run.
func sameValue(t *testing.T, read string, body []byte, want string, args ...any) {
	t.Helper()
	ctx := context.Background()
	var got, exp string
	if err := db.QueryRow(ctx, "SELECT asMFJSON("+read+")", body).Scan(&got); err != nil {
		t.Fatalf("%s does not read the response: %v", read, err)
	}
	if err := db.QueryRow(ctx, want, args...).Scan(&exp); err != nil {
		t.Fatalf("%s: %v", want, err)
	}
	if got != exp {
		t.Errorf("the binary response reads as\n%s\nthe stored value is\n%s", got, exp)
	}
}

// binaryOK fails the test unless the response is the binary answer.
func binaryOK(t *testing.T, what string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != 200 || rec.Header().Get("Content-Type") != binaryMedia || rec.Body.Len() == 0 {
		t.Fatalf("%s in binary = %d, Content-Type %q, %d bytes (%s)", what, rec.Code,
			rec.Header().Get("Content-Type"), rec.Body.Len(), rec.Body.String())
	}
}

// Every kind of temporal geometry a collection holds answers its tgsequence in
// binary, the bytes reading back as the stored value, and in JSON when the
// request names JSON first.
func TestLiveBinaryOfEveryGeometryType(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	defer typedPrerequisites(t)()
	for _, g := range typedGeometries {
		t.Run(g.typ, func(t *testing.T) {
			cid := "binary_" + g.typ
			atsDo(t, mux, "DELETE", "/collections/"+cid, "")
			defer atsDo(t, mux, "DELETE", "/collections/"+cid, "")
			rec := atsDo(t, mux, "POST", "/collections",
				`{"id":"`+cid+`","title":"`+g.typ+`","temporalGeometryType":"`+g.typ+`","crs":4326}`)
			if rec.Code != 201 {
				t.Fatalf("POST /collections of %s = %d (%s)", g.typ, rec.Code, rec.Body.String())
			}
			items := "/collections/" + cid + "/items"
			rec = atsDo(t, mux, "POST", items, `{"properties":{"name":"one"},"temporalGeometry":`+g.mfjson+`}`)
			if !oneOf(rec.Code, 201, 202) {
				t.Fatalf("POST %s = %d (%s)", items, rec.Code, rec.Body.String())
			}
			fid := atsCreatedID(t, rec)
			path := items + "/" + fid + "/tgsequence"
			rec = atsDoAccept(t, mux, path, binaryMedia)
			binaryOK(t, path, rec)
			tbl, srid, ok := collectionMeta(context.Background(), cid)
			if !ok {
				t.Fatalf("no table for collection %s", cid)
			}
			// The binary format states no SRID, so the value takes the
			// collection's where its type carries one.
			read := g.typ + "FromBinary($1)"
			if typeHas(g.typ, "setSRID") {
				read = "setSRID(" + read + ", " + itoa(srid) + ")"
			}
			id, _ := strconv.Atoi(fid)
			sameValue(t, read, rec.Body.Bytes(), "SELECT asMFJSON(trip) FROM "+ident(tbl)+" WHERE id=$1", id)
			rec = atsDoAccept(t, mux, path, "application/json, "+binaryMedia)
			if rec.Code != 200 || rec.Header().Get("Content-Type") != "application/json" {
				t.Errorf("JSON named first = %d, Content-Type %q, want the JSON document", rec.Code, rec.Header().Get("Content-Type"))
			}
		})
	}
}

// A stored temporal property and a derived one answer in binary, the bytes
// reading back as the value the property holds.
func TestLiveBinaryTemporalProperty(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	const prop = "/collections/conformance/items/1/tproperties/speed"
	rec := atsDoAccept(t, mux, prop, binaryMedia)
	binaryOK(t, prop, rec)
	sameValue(t, "tfloatFromBinary($1)", rec.Body.Bytes(),
		"SELECT asMFJSON(vfloat) FROM mf_tproperty WHERE cid='conformance' AND fid=1 AND name='speed'")
	const vel = "/collections/conformance/items/1/tgsequence/1/velocity"
	rec = atsDoAccept(t, mux, vel, binaryMedia)
	binaryOK(t, vel, rec)
	tbl, _, ok := collectionMeta(context.Background(), "conformance")
	if !ok {
		t.Fatal("no table for collection conformance")
	}
	sameValue(t, "tfloatFromBinary($1)", rec.Body.Bytes(), "SELECT asMFJSON(speed(sequenceN(trip, 1))) FROM "+ident(tbl)+" WHERE id=1")
}
