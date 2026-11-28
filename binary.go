package main

// The binary response. A temporal value travels between an engine and a viewer
// in the binary format MEOS gives every type, written by asBinary and read back
// by <type>FromBinary (section 3.1 of MobilityDB's doc/specs/meos-io.md), and in
// no other: a request naming that format's media type ahead of JSON is answered
// with the value's bytes in place of its MF-JSON document.

import (
	"errors"
	"net/http"
	"strings"
)

// binaryMedia is the media type of a value asBinary writes.
const binaryMedia = "application/octet-stream"

// wantsBinary reports whether the Accept header of the request names the binary
// media type, and names it ahead of JSON when it names both: the media type
// named first wins, as #negotiateCoverage reads an Accept header.
func wantsBinary(r *http.Request) bool {
	accept := r.Header.Get("Accept")
	at := strings.Index(accept, binaryMedia)
	if at < 0 {
		return false
	}
	js := strings.Index(accept, "application/json")
	return js < 0 || at < js
}

// writeBinary answers the one value `SELECT asBinary(expr) <from>` gives, as
// #writeRaw answers a JSON body: its bytes, 404 when no row holds it, and 204
// when the row's value is empty, as a clip outside its time gives.
func writeBinary(w http.ResponseWriter, r *http.Request, expr, from string, args []any) {
	var b []byte
	err := db.QueryRow(r.Context(), "SELECT asBinary("+expr+") "+from, args...).Scan(&b)
	if errors.Is(err, ErrNoRows) {
		httpErr(w, 404, "feature not found")
		return
	}
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	if b == nil {
		w.WriteHeader(204)
		return
	}
	w.Header().Set("Content-Type", binaryMedia)
	w.WriteHeader(200)
	w.Write(b)
}
