package main

// The binary response. A temporal value travels between an engine and a viewer
// in the binary format MEOS gives every type (section 3.1 of MobilityDB's
// doc/specs/meos-io.md), and in no other: a request naming that format's media
// type ahead of JSON is answered with the value's bytes in place of its MF-JSON
// document. A temporal geometry is written by asEWKB, whose bytes state the SRID
// as the JSON document states the crs, and <type>FromBinary and <type>FromEWKB
// both read it; a value of another type is written by asBinary.

import (
	"errors"
	"net/http"
	"strings"
)

// binaryMedia is the media type of a value in the binary format.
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

// binaryOf is the SQL writing expr, a value of the temporal type typ, in the
// binary format: asEWKB where MobilityDB declares it over the type, which is
// every type with an SRID, else asBinary.
func binaryOf(typ, expr string) string {
	if typeHas(typ, "asEWKB") {
		return "asEWKB(" + expr + ")"
	}
	return "asBinary(" + expr + ")"
}

// writeBinary answers the one binary value `SELECT <written> <from>` gives, as
// #writeRaw answers a JSON body: its bytes, 404 when no row holds it, and 204
// when the row's value is empty, as a clip outside its time gives.
func writeBinary(w http.ResponseWriter, r *http.Request, written, from string, args []any) {
	var b []byte
	err := db.QueryRow(r.Context(), "SELECT "+written+" "+from, args...).Scan(&b)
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
