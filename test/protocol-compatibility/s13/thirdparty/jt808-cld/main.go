// Independently DECODE three JT/T 808 0x0200 frames with the REAL, public
// third-party library github.com/cuteLittleDevil/go-jt808/protocol, and print
// the decoded header (and, where the body is a genuine 28-byte location body,
// every location field) as canonical JSON.
//
// Why this exists: the sibling ../jt808-go/ harness is a third-party *encoder*
// (github.com/flash520/jtt808) whose output our front end accepts. This harness
// is a second, independent public implementation that *decodes* the very same
// bytes back into the exact field values flash520 encoded. Agreement between two
// libraries by different authors -- with our server accepting those bytes --
// shows the wire format our front end handles is not idiosyncratic to one
// library. It is a third-party <-> third-party cross-check on top of the
// third-party -> our-server check in ../../conformance/.
//
// Run via ./run.sh (needs Go >=1.21 and, on a fresh machine, network to fetch
// the module; this workspace's module cache already has it). Output is diffed
// against the committed decoded.json so the pinned artifact stays in sync with
// what the third-party library actually decodes.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"

	"github.com/cuteLittleDevil/go-jt808/protocol/jt808"
	"github.com/cuteLittleDevil/go-jt808/protocol/model"
)

type headerOut struct {
	MsgID     uint16 `json:"msg_id"`
	Phone     string `json:"phone"`
	Serial    uint16 `json:"serial"`
	Version   string `json:"version"`
	BodyLen   int    `json:"body_len_bytes"`
	BodyHex   string `json:"body_hex"`
	VerifyHex string `json:"verify_code_hex"`
}

type locationOut struct {
	Alarm     uint32 `json:"alarm"`
	Status    uint32 `json:"status"`
	Latitude  uint32 `json:"latitude"`
	Longitude uint32 `json:"longitude"`
	Altitude  uint16 `json:"altitude"`
	Speed     uint16 `json:"speed"`
	Direction uint16 `json:"direction"`
	DateTime  string `json:"date_time"`
}

type result struct {
	Name        string       `json:"name"`
	InputHex    string       `json:"inbound_hex"`
	DecodeError *string      `json:"decode_error"`
	Header      *headerOut   `json:"header,omitempty"`
	Location    *locationOut `json:"location,omitempty"`
}

// decodeInput is one frame to decode. WithLocation=true requests a full
// model.T0x0200 body parse (only valid for a genuine >=28-byte location body).
type decodeInput struct {
	Name         string
	Hex          string
	WithLocation bool
}

func decode(in decodeInput) result {
	res := result{Name: in.Name, InputHex: in.Hex}
	raw, err := hex.DecodeString(in.Hex)
	if err != nil {
		msg := "hex: " + err.Error()
		res.DecodeError = &msg
		return res
	}
	m := jt808.NewJTMessage()
	if err := m.Decode(raw); err != nil {
		msg := err.Error()
		res.DecodeError = &msg
		return res
	}
	res.Header = &headerOut{
		MsgID:     m.Header.ID,
		Phone:     m.Header.TerminalPhoneNo,
		Serial:    m.Header.SerialNumber,
		Version:   m.Header.ProtocolVersion.String(),
		BodyLen:   len(m.Body),
		BodyHex:   hex.EncodeToString(m.Body),
		VerifyHex: fmt.Sprintf("%02x", m.VerifyCode),
	}
	if in.WithLocation {
		t := &model.T0x0200{}
		if err := t.Parse(m); err != nil {
			msg := "T0x0200.Parse: " + err.Error()
			res.DecodeError = &msg
			return res
		}
		res.Location = &locationOut{
			Alarm:     t.AlarmSign,
			Status:    t.StatusSign,
			Latitude:  t.Latitude,
			Longitude: t.Longitude,
			Altitude:  t.Altitude,
			Speed:     t.Speed,
			Direction: t.Direction,
			DateTime:  t.DateTime,
		}
	}
	return res
}

func main() {
	// Two golden vectors from ../conformance/results/golden_vectors.json. Their
	// bodies are 14-byte synthetic placeholders, so only the header envelope is
	// decodable (JT2013 phone vs JT2019 19-digit phone/version branch).
	golden2013 := "7E0200000E013912345678000100000000000000000000000000003D7E"
	golden2019 := "7E0200400E010860123456789012345600010000000000000000000000000000CC7E"
	// The genuine 28-byte 0x0200 location body encoded by github.com/flash520/jtt808
	// (pinned verbatim from ../jt808-go/frame.json inbound_hex). This is the frame
	// our front end accepts; here a second library decodes it field-by-field.
	flash520 := "7e0200001c013912345678000100000000000000000254fa0006ebe74000640258005a261207163000b87e"

	inputs := []decodeInput{
		{Name: "golden_loc_2013", Hex: golden2013, WithLocation: false},
		{Name: "golden_loc_2019", Hex: golden2019, WithLocation: false},
		{Name: "flash520_loc_28B", Hex: flash520, WithLocation: true},
	}

	out := struct {
		Library string   `json:"library"`
		Version string   `json:"version"`
		Frames  []result `json:"frames"`
	}{
		Library: "github.com/cuteLittleDevil/go-jt808/protocol",
		Version: "v1.18.2",
		Frames:  make([]result, 0, len(inputs)),
	}
	for _, in := range inputs {
		out.Frames = append(out.Frames, decode(in))
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
	for _, r := range out.Frames {
		if r.DecodeError != nil {
			fmt.Fprintf(os.Stderr, "FAIL: %s decode error: %s\n", r.Name, *r.DecodeError)
			os.Exit(1)
		}
	}
	fmt.Fprintf(os.Stderr, "OK: cuteLittleDevil independently decoded %d frames\n", len(out.Frames))
}
