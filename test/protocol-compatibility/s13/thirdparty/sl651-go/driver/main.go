// Driver for the SL651 third-party interop evidence. NOT built inside our repo
// (our repo is not a Go module and this file imports the upstream module path).
// `run.sh` clones the real github.com/comger/sl651 at a pinned commit into a
// local, git-ignored .upstream/ checkout and copies this file to
// <checkout>/zz_evidence/main.go so it can import the upstream `internal/sl651`
// codec (Go forbids importing another module's internal/ package from outside;
// placing the driver inside the module is the clean, source-unmodified way to
// drive the real codec -- analogous to `go get`, we clone rather than vendor).
//
// The upstream codec (internal/sl651/protocol.go) is used VERBATIM; we add only
// this driver file. Two directions are exercised:
//
//	(A) DECODE: the real library parses OUR committed golden timing_etx uplink
//	    frame; it must agree with our sl651_codec on station / function / body.
//	(B) ENCODE: the real library builds a fresh terminal->central timing report
//	    (function 0x31); our sl651_codec accepts it and publishes its body.
//
// Objectivity: the library's BuildMessage stamps the real send-time and a random
// serial INTO the opaque body, so byte-exact output varies run to run by design.
// This driver therefore emits only DETERMINISTIC fields (station/function/body
// length, and the decode of the fixed golden frame). run.sh diffs those; the CT
// case pins one captured sample whose body our codec must publish verbatim.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"

	"sl651-platform/internal/sl651"
)

func main() {
	p := sl651.NewProtocol()
	out := map[string]any{
		"library": "github.com/comger/sl651",
		"codec":   "sl651-platform/internal/sl651",
	}

	// (A) DECODE: real library parses our committed golden uplink frame.
	golden := "7E7E013031323334000032000302010203032C7A"
	msg, err := p.Parse(golden)
	if err != nil {
		fmt.Fprintln(os.Stderr, "golden parse failed:", err)
		os.Exit(1)
	}
	out["golden_hex"] = golden
	out["golden_parse"] = map[string]any{
		"station_id":    msg.StationID,
		"function_code": msg.FunctionCode,
		"payload_hex":   hex.EncodeToString(msg.Payload),
	}

	// (B) ENCODE: real library builds a fresh 0x31 timing report, then parses
	// its own output. Only deterministic structure is emitted.
	rand.Seed(20261207)
	var body []byte
	body = append(body, p.BuildTLV(0x22, 12.2, 1)...) // rainfall (mm)
	body = append(body, p.BuildTLV(0x39, 25.2, 1)...) // water level (m)
	frame, err := p.BuildMessage("3031323334", 0x31, body)
	if err != nil {
		fmt.Fprintln(os.Stderr, "build failed:", err)
		os.Exit(1)
	}
	built, err := p.Parse(hex.EncodeToString(frame))
	if err != nil {
		fmt.Fprintln(os.Stderr, "built parse failed:", err)
		os.Exit(1)
	}
	bodyLen := (int(frame[11])<<8 | int(frame[12])) & 0x0FFF
	out["built_structure"] = map[string]any{
		"station_id":     built.StationID,
		"function_code":  built.FunctionCode,
		"body_len_field": bodyLen,
		"frame_len_bytes": len(frame),
	}
	// Sample is informational only (non-deterministic by design); not diffed.
	fmt.Fprintln(os.Stderr, "sample_hex:", hex.EncodeToString(frame))

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
}
