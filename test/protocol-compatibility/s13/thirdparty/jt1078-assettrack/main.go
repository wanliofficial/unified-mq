// Independently DECODE four JT/T 1078-2016 media frames with the REAL, public
// third-party library github.com/assettrackhq/jt808/stream (Apache-2.0, no
// dependencies), and print the decoded header + payload as canonical JSON.
//
// Why this exists: the sibling ../jt1078-go/ harness is a third-party *encoder*
// (cuteLittleDevil/go-jt808/protocol/jt1078) whose output our front end accepts.
// That is the only JT/T 1078 evidence we had -- one library, one direction. This
// harness adds a SECOND, independent public implementation by a DIFFERENT author
// (assettrackhq, whose own conformance/ module cross-checks against
// cuteLittleDevil) that *decodes* the same bytes back into the header fields our
// front end parses to route media: SIM, logical channel, payload type, marker
// bit, sequence, data type and subpackage flag, plus the timestamp and payload.
//
// It decodes all THREE header layouts the standard defines and the library
// advertises -- audio (no intervals), video (timestamp + two intervals) and
// pass-through (no clock) -- so a single wrong header length would shift every
// field after it and be caught.
//
// Honest scope: this is a decode-side, third-party <-> third-party cross-check.
// Our JT/T 1078 front end treats the media payload as OPAQUE bytes but DOES parse
// the header (SIM/channel/data-type) to derive the destination topic; an
// independent decoder recovering the same header fields corroborates that parse.
// It adds no new server-level CT case (server evidence stays jt1078_thirdparty_go).
//
// Run via ./run.sh (needs Go >= 1.27 -- the library's go.mod floor; on an older
// Go, GOTOOLCHAIN downloads 1.27.x, which needs a reachable checksum DB/GOPROXY).
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"

	"github.com/assettrackhq/jt808/stream"
)

type headerOut struct {
	Seq          uint16 `json:"seq"`
	SimRawHex    string `json:"sim_raw_hex"`
	CameraDigits string `json:"camera_digits"`
	PT           uint8  `json:"pt"`
	Mark         bool   `json:"mark"`
	Channel      uint8  `json:"channel"`
	DataType     uint8  `json:"data_type"`
	Subpackage   uint8  `json:"subpackage"`
	Timestamp    uint64 `json:"timestamp"`
}

type frameOut struct {
	Name             string     `json:"name"`
	Source           string     `json:"source"`
	InboundHex       string     `json:"inbound_hex"`
	InboundLenBytes  int        `json:"inbound_len_bytes"`
	ConsumedBytes    int        `json:"consumed_bytes"`
	DecodeError      *string    `json:"decode_error"`
	Header           *headerOut `json:"header,omitempty"`
	PayloadHex       string     `json:"payload_hex"`
	PayloadLenBytes  int        `json:"payload_len_bytes"`
}

type input struct {
	Name   string
	Hex    string
	Source string
}

func decode(in input) frameOut {
	out := frameOut{Name: in.Name, Source: in.Source, InboundHex: in.Hex}
	raw, err := hex.DecodeString(in.Hex)
	if err != nil {
		msg := "hex: " + err.Error()
		out.DecodeError = &msg
		return out
	}
	out.InboundLenBytes = len(raw)
	p, n, err := stream.Parse(raw)
	if err != nil {
		msg := err.Error()
		out.DecodeError = &msg
		return out
	}
	out.ConsumedBytes = n
	out.Header = &headerOut{
		Seq:          p.Seq,
		SimRawHex:    hex.EncodeToString(p.SIM[:]),
		CameraDigits: p.Camera(),
		PT:           p.PT,
		Mark:         p.Mark,
		Channel:      p.Channel,
		DataType:     p.Type,
		Subpackage:   p.Subpacket,
		Timestamp:    p.Timestamp,
	}
	out.PayloadHex = hex.EncodeToString(p.Payload)
	out.PayloadLenBytes = len(p.Payload)
	return out
}

func main() {
	// All four inbound frames are byte-identical to what the conformance tree
	// pins: the third-party audio frame from ../jt1078-go/frame.json (the one the
	// live listener accepts -> jt1078/013912345678/01) and the three codec-suite
	// goldens from ../../conformance/results/golden_vectors.json (jt1078.*).
	inputs := []input{
		{
			Name:   "thirdparty_audio",
			Hex:    "303163648106000701391234567801300000018fce3c280000080001020304050607",
			Source: "../jt1078-go/frame.json (cuteLittleDevil encoder; our server accepts it)",
		},
		{
			Name:   "golden_audio",
			Hex:    "303163648186000501123456781001300000000000000BB8000401020304",
			Source: "conformance/results/golden_vectors.json jt1078.audio (header shape: audio)",
		},
		{
			Name:   "golden_video_p",
			Hex:    "3031636481E20001011234567810011000000000000003E8028000280005000001AABB",
			Source: "conformance/results/golden_vectors.json jt1078.video_p (header shape: video)",
		},
		{
			Name:   "golden_transparent",
			Hex:    "303163648180000601123456781001400003090909",
			Source: "conformance/results/golden_vectors.json jt1078.transparent (header shape: pass-through)",
		},
	}

	out := struct {
		Library string     `json:"library"`
		Version string     `json:"version"`
		Note    string     `json:"note"`
		Frames  []frameOut `json:"frames"`
	}{
		Library: "github.com/assettrackhq/jt808/stream",
		Version: "v0.3.0",
		Note:    "V/P/X/CC and (for video) the two frame intervals are not exposed by this library's Packet; only the fields below are compared. SIM is rendered both as raw hex (our front end's destination key) and as BCD digits (the library's Camera()).",
		Frames:  make([]frameOut, 0, len(inputs)),
	}
	for _, in := range inputs {
		out.Frames = append(out.Frames, decode(in))
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
	for _, f := range out.Frames {
		if f.DecodeError != nil {
			fmt.Fprintf(os.Stderr, "FAIL: %s decode error: %s\n", f.Name, *f.DecodeError)
			os.Exit(1)
		}
	}
	fmt.Fprintf(os.Stderr, "OK: assettrackhq independently decoded %d JT/T 1078 frames\n", len(out.Frames))
}
