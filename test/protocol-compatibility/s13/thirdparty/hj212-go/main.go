// Drive the REAL, public third-party library github.com/flash520/hj212 to (a)
// build a genuine HJ/T 212-2017 monitor upload and (b) decode/verify the reply a
// server sends back. This is the *provenance* of frame.json: it shows the exact
// third-party code that produced the bytes our server is asked to accept.
//
// Modes:
//   go run .                # encode a 2011 upload, print frame.json
//   go run . --decode HEX   # decode a server reply's header + verify its CRC,
//                           # exactly as a terminal does when it receives its
//                           # CN=9014 ack.
//
// Run via ./run.sh (needs Go >=1.21; on a fresh machine network to fetch the
// module, but this workspace's module cache already has it). The default-mode
// output is diffed against the committed frame.json so the pinned artifact stays
// in sync with what the third-party library actually emits.
//
// The upload is ST=32 CN=2011 Flag=5 (A-bit set -> the server must answer
// CN=9014) with the library's air-quality data body, MN/PW mirroring a device.
// Its 140-byte data segment is what our front end publishes to
// hj212/010000A8900016F000169DC0/2011.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/flash520/hj212/protocol"
)

func mustTime(s string) time.Time {
	t, err := time.ParseInLocation("20060102150405", s, time.Local)
	if err != nil {
		panic(err)
	}
	return t
}

func encode() map[string]any {
	qn := mustTime("20240101123045")
	// ST=32 (air pollution source), CN=2011 (upload real-time data), Flag=5
	// (bit0=1 -> server must reply). MN/PW mirror a real device.
	msg := &protocol.Message{
		Header: protocol.Header{
			QN:   qn,
			ST:   32,
			CN:   2011,
			PW:   "123456",
			MN:   "010000A8900016F000169DC0",
			Flag: 5,
		},
		Body: &protocol.MonitorAtmospheric{
			TimeBody: protocol.TimeBody{DataTime: mustTime("20240101123045")},
			Body: protocol.Body{
				"a21001": protocol.DataPoint{Avg: 25.4, Flag: 'N'},
			},
		},
	}
	frame, err := msg.Encode()
	if err != nil {
		fmt.Fprintf(os.Stderr, "encode failed: %v\n", err)
		os.Exit(1)
	}
	header, err := msg.Header.Encode()
	if err != nil {
		fmt.Fprintf(os.Stderr, "header encode failed: %v\n", err)
		os.Exit(1)
	}
	body, err := msg.Body.Encode()
	if err != nil {
		fmt.Fprintf(os.Stderr, "body encode failed: %v\n", err)
		os.Exit(1)
	}
	// The published payload is the whole data segment (header + CP body), i.e.
	// exactly what sits between the "##<len4>" prefix and the CRC. A subscriber
	// to hj212/<MN>/2011 receives these bytes.
	segment := append(append([]byte{}, header...), body...)
	return map[string]any{
		"library": "github.com/flash520/hj212",
		"version": "v0.0.6",
		"header_fields": map[string]any{
			"QN": qn.Format("20060102150405"), "ST": 32, "CN": 2011,
			"PW": "123456", "MN": "010000A8900016F000169DC0", "Flag": 5,
		},
		"inbound_hex":  hex.EncodeToString(frame),
		"segment_hex":  hex.EncodeToString(segment),
		"inbound_len":  len(frame),
		"segment_len":  len(segment),
		"dst_expect":   "hj212/010000A8900016F000169DC0/2011",
	}
}

// decode parses a server reply frame -- "##<len4><segment><crc4>\r\n" -- using
// the third-party library's own Header.Decode and CRCCheckout, so the CRC check
// is done by INDEPENDENT code (not ours). A terminal uses exactly these header
// fields (QN echoes its request, ST echoes its request, CN=9014 = data ack) to
// recognise the acknowledgement.
func decode(arg string) {
	raw, err := hex.DecodeString(arg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "bad hex: %v\n", err)
		os.Exit(1)
	}
	s := string(raw)
	if !strings.HasPrefix(s, "##") || len(s) < 12 {
		fmt.Fprintf(os.Stderr, "not an HJ212 frame: %q\n", s)
		os.Exit(1)
	}
	n, err := strconv.Atoi(s[2:6])
	if err != nil || 6+n+4 > len(s) {
		fmt.Fprintf(os.Stderr, "bad length field: %q\n", s[2:6])
		os.Exit(1)
	}
	segment := s[6 : 6+n]
	crcField := strings.ToUpper(s[6+n : 6+n+4])

	cpIdx := strings.Index(segment, "CP")
	if cpIdx < 0 {
		cpIdx = len(segment)
	}
	var h protocol.Header
	if err := h.Decode(segment[:cpIdx]); err != nil {
		fmt.Fprintf(os.Stderr, "header decode failed: %v\n", err)
		os.Exit(1)
	}
	computed := fmt.Sprintf("%04X", protocol.CRCCheckout(segment))
	out := map[string]any{
		"cn":            h.GetCN(),
		"st":            h.GetST(),
		"mn":            h.GetMN(),
		"pw":            h.GetPW(),
		"flag":          h.GetFlag(),
		"qn":            h.GetQN().Format("20060102150405"),
		"crc_field":     crcField,
		"crc_computed":  computed,
		"crc_ok":        computed == crcField,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
}

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "--decode" {
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "--decode needs a reply hex arg")
			os.Exit(2)
		}
		decode(os.Args[2])
		return
	}
	out := encode()
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
	fmt.Fprintf(os.Stderr, "OK: third-party HJ212 upload = %d bytes on the wire, segment %d bytes\n",
		out["inbound_len"], out["segment_len"])
}
