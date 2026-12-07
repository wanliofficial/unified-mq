// Encode a JT/T 808 0x0200 (location report) terminal message using the REAL,
// public third-party library github.com/flash520/jtt808, then print the wire
// bytes as JSON. This is the *provenance* of frame.json: it shows the exact
// third-party code that produced the bytes our server is asked to accept.
//
// Run via ./run.sh (needs Go >=1.21 and, on a fresh machine, network to fetch
// the module; the module cache in this workspace already has it). Output is
// diffed against the committed frame.json so the pinned artifact stays in sync
// with what the third-party library actually emits.
//
// Phone 13912345678 -> BCD 01 39 12 34 56 78 = destination
// jt808/013912345678/0200 in the unified-mq JT/T 808 front end.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/flash520/jtt808/protocol"
	"github.com/shopspring/decimal"
)

func main() {
	msg := &protocol.Message{
		Header: protocol.Header{
			MsgID:       protocol.MsgT808_0x0200,
			IccID:       13912345678,
			MsgSerialNo: 1,
		},
		Body: &protocol.T808_0x0200{
			Alarm:     0,
			Status:    0,
			Lat:       decimal.NewFromFloat(39.123456),
			Lng:       decimal.NewFromFloat(116.123456),
			Altitude:  100,
			Speed:     600, // 60.0 km/h in 1/10 km/h
			Direction: 90,
			Time:      time.Date(2026, 12, 7, 8, 30, 0, 0, time.UTC),
		},
	}
	frame, err := msg.Encode()
	if err != nil {
		fmt.Fprintf(os.Stderr, "encode failed: %v\n", err)
		os.Exit(1)
	}
	// Report the body alone too, so the CT assertion can compare the published
	// payload byte-for-byte (the front end treats the body as opaque bytes).
	body, err := msg.Body.Encode()
	if err != nil {
		fmt.Fprintf(os.Stderr, "body encode failed: %v\n", err)
		os.Exit(1)
	}

	out := map[string]any{
		"library":           "github.com/flash520/jtt808",
		"version":           "v0.0.1",
		"msg_id":            0x0200,
		"phone_bcd_hex":     "013912345678",
		"dst_expect":        "jt808/013912345678/0200",
		"inbound_hex":       hex.EncodeToString(frame),
		"body_hex":          hex.EncodeToString(body),
		"inbound_len_bytes": len(frame),
		"body_len_bytes":    len(body),
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
	fmt.Fprintf(os.Stderr, "OK: third-party 0x0200 = %d bytes on the wire, body %d bytes\n",
		len(frame), len(body))
}
