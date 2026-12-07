// Encode a JT/T 1078 (2016) realtime audio packet using the REAL, public
// third-party library github.com/cuteLittleDevil/go-jt808/protocol/jt1078, then
// print the wire bytes + media body as JSON. This is the *provenance* of
// frame.json: it shows the exact third-party code that produced the bytes our
// server is asked to accept.
//
// Run via ./run.sh (needs Go >=1.21; on a fresh machine network to fetch the
// module, but this workspace's module cache already has it). Output is diffed
// against the committed frame.json so the pinned artifact stays in sync with
// what the third-party library actually emits.
//
// The packet is a single atomic G.711A audio frame (data type 0011) from SIM
// 013912345678, logical channel 1. The media body (8 bytes) is what the unified-mq
// JT/T 1078 front end publishes opaquely to jt1078/013912345678/01.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"

	"github.com/cuteLittleDevil/go-jt808/protocol/jt1078"
)

func main() {
	// A genuine terminal audio RTP packet: SIM + logical channel 1, G711A.
	p := jt1078.NewCustomPacket("013912345678", 1)
	p.DataType = jt1078.DataTypeA          // 0011 audio frame
	p.SubcontractType = jt1078.SubcontractTypeAtomic
	p.Timestamp = 1717152000000 // ms
	p.Seq = 7
	p.Body = []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07}

	frame, err := p.Encode()
	if err != nil {
		fmt.Fprintf(os.Stderr, "encode failed: %v\n", err)
		os.Exit(1)
	}

	out := map[string]any{
		"library":           "github.com/cuteLittleDevil/go-jt808/protocol/jt1078",
		"version":           "v1.18.2",
		"data_type":         "audio_frame",
		"sim":               "013912345678",
		"channel":           1,
		"dst_expect":        "jt1078/013912345678/01",
		"inbound_hex":       hex.EncodeToString(frame),
		"body_hex":          hex.EncodeToString(p.Body),
		"inbound_len_bytes": len(frame),
		"body_len_bytes":    len(p.Body),
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
	fmt.Fprintf(os.Stderr, "OK: third-party JT/T 1078 audio = %d bytes on the wire, body %d bytes\n",
		len(frame), len(p.Body))
}
