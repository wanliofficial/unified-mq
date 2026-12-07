// Drive the REAL, public third-party library github.com/flash520/hj212 to (a)
// build a genuine HJ/T 212-2017 monitor upload and (b) decode/verify the reply a
// server sends back. This is the *provenance* of frame.json: it shows the exact
// third-party code that produced the bytes our server is asked to accept.
//
// Modes:
//
//	go run .                          # encode a 2011 upload, print frame.json
//	go run . --decode HEX             # decode a server reply's header + verify
//	                                  # its CRC, exactly as a terminal does when
//	                                  # it receives its CN=9014 ack
//	go run . --session HOST:PORT [N]  # open ONE TCP connection and send N
//	                                  # uploads (distinct QN), decoding each
//	                                  # CN=9014 ack with the library's own
//	                                  # decoder; prints a session transcript.
//	                                  # Driven by ./run_session.sh.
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
	"bufio"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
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
		"inbound_hex": hex.EncodeToString(frame),
		"segment_hex": hex.EncodeToString(segment),
		"inbound_len": len(frame),
		"segment_len": len(segment),
		"dst_expect":  "hj212/010000A8900016F000169DC0/2011",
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
		"cn":           h.GetCN(),
		"st":           h.GetST(),
		"mn":           h.GetMN(),
		"pw":           h.GetPW(),
		"flag":         h.GetFlag(),
		"qn":           h.GetQN().Format("20060102150405"),
		"crc_field":    crcField,
		"crc_computed": computed,
		"crc_ok":       computed == crcField,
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
	if len(os.Args) >= 2 && os.Args[1] == "--session" {
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "--session needs HOST:PORT")
			os.Exit(2)
		}
		n := 3
		if len(os.Args) >= 4 {
			v, err := strconv.Atoi(os.Args[3])
			if err != nil || v < 1 {
				fmt.Fprintf(os.Stderr, "bad frame count %q\n", os.Args[3])
				os.Exit(2)
			}
			n = v
		}
		session(os.Args[2], n)
		return
	}
	out := encode()
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
	fmt.Fprintf(os.Stderr, "OK: third-party HJ212 upload = %d bytes on the wire, segment %d bytes\n",
		out["inbound_len"], out["segment_len"])
}

// buildUpload encodes one ST=32 CN=2011 Flag=5 upload at QN `qn` (the library's
// air-quality body, MN/PW mirroring a device). It is the session-mode analogue
// of encode(), which pins a single QN.
func buildUpload(qn time.Time) ([]byte, protocol.Header) {
	msg := &protocol.Message{
		Header: protocol.Header{
			QN: qn, ST: 32, CN: 2011, PW: "123456",
			MN: "010000A8900016F000169DC0", Flag: 5,
		},
		Body: &protocol.MonitorAtmospheric{
			TimeBody: protocol.TimeBody{DataTime: qn},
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
	return frame, msg.Header
}

// readFrame reads one complete "##<len4><segment><crc4>\r\n" frame off the
// connection. HJ 212 has no in-band delimiter other than that length word, so a
// terminal must honour it; doing the same here keeps the read robust to TCP
// segmentation.
func readFrame(r *bufio.Reader) ([]byte, error) {
	head := make([]byte, 6)
	if _, err := io.ReadFull(r, head); err != nil {
		return nil, err
	}
	if string(head[:2]) != "##" {
		return nil, fmt.Errorf("not an HJ212 frame: prefix %q", head[:2])
	}
	n, err := strconv.Atoi(string(head[2:6]))
	if err != nil {
		return nil, fmt.Errorf("bad length field %q: %w", head[2:6], err)
	}
	tail := make([]byte, n+4+2)
	if _, err := io.ReadFull(r, tail); err != nil {
		return nil, err
	}
	return append(head, tail...), nil
}

// sessionAck is the library's independent reading of one reply.
type sessionAck struct {
	QN    string `json:"qn"`
	ST    uint16 `json:"st"`
	MN    string `json:"mn"`
	PW    string `json:"pw"`
	CN    uint16 `json:"cn"`
	Flag  byte   `json:"flag"`
	CRCOK bool   `json:"crc_ok"`
}

type sessionFrame struct {
	Index      int        `json:"index"`
	RequestQN  string     `json:"request_qn"`
	RequestHex string     `json:"request_hex"`
	ReplyHex   string     `json:"reply_hex"`
	Ack        sessionAck `json:"ack"`
}

type sessionOut struct {
	Library string         `json:"library"`
	Version string         `json:"version"`
	Frames  []sessionFrame `json:"frames"`
	Result  string         `json:"result"`
}

// session drives a REAL third-party terminal loop: one TCP connection, N
// uploads with distinct QN, and for each one the library's OWN Header.Decode +
// CRCCheckout must recover our CN=9014 ack and confirm it echoes that request's
// QN/ST/MN. This is the session axis the single-frame frame.json cannot show:
// connection reuse plus per-frame acknowledgement correlation.
func session(addr string, n int) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial %s failed: %v\n", addr, err)
		os.Exit(1)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)

	base := mustTime("20240101123045")
	out := sessionOut{
		Library: "github.com/flash520/hj212",
		Version: "v0.0.6",
		Frames:  make([]sessionFrame, 0, n),
	}

	for i := 0; i < n; i++ {
		qn := base.Add(time.Duration(i) * time.Second)
		qnStr := qn.Format("20060102150405")
		frame, hdr := buildUpload(qn)
		if _, err := conn.Write(frame); err != nil {
			fmt.Fprintf(os.Stderr, "write frame %d failed: %v\n", i, err)
			os.Exit(1)
		}
		raw, err := readFrame(r)
		if err != nil {
			fmt.Fprintf(os.Stderr, "read reply %d failed: %v\n", i, err)
			os.Exit(1)
		}
		seg, crcField := splitFrame(raw)
		cpIdx := strings.Index(string(seg), "CP")
		if cpIdx < 0 {
			cpIdx = len(seg)
		}
		var h protocol.Header
		if err := h.Decode(string(seg[:cpIdx])); err != nil {
			fmt.Fprintf(os.Stderr, "reply %d header decode failed: %v\n", i, err)
			os.Exit(1)
		}
		// NB: pass the segment as a string. The library's CRCCheckout has a
		// []byte branch that ranges over the slice's *indices* instead of its
		// values (`for bb := range msg.([]byte)`), so it computes a wrong CRC;
		// the string branch is correct. We use string here (the offline
		// --decode path does the same) and note the library bug in the README.
		computed := fmt.Sprintf("%04X", protocol.CRCCheckout(string(seg)))
		ack := sessionAck{
			QN:    h.GetQN().Format("20060102150405"),
			ST:    h.GetST(),
			MN:    h.GetMN(),
			PW:    h.GetPW(),
			CN:    h.GetCN(),
			Flag:  h.GetFlag(),
			CRCOK: computed == strings.ToUpper(string(crcField)),
		}
		if ack.CN != 9014 {
			fmt.Fprintf(os.Stderr, "reply %d is not a CN=9014 ack (got %d)\n", i, ack.CN)
			os.Exit(1)
		}
		if ack.QN != qnStr || ack.MN != hdr.MN || ack.ST != hdr.ST || !ack.CRCOK {
			fmt.Fprintf(os.Stderr,
				"reply %d did not echo request %s (qn=%s st=%d mn=%s crc_ok=%v)\n",
				i, qnStr, ack.QN, ack.ST, ack.MN, ack.CRCOK)
			os.Exit(1)
		}
		out.Frames = append(out.Frames, sessionFrame{
			Index:      i,
			RequestQN:  qnStr,
			RequestHex: hex.EncodeToString(frame),
			ReplyHex:   hex.EncodeToString(raw),
			Ack:        ack,
		})
	}

	out.Result = "PASS"
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
	fmt.Fprintf(os.Stderr,
		"OK: %d uploads on one connection, each CN=9014 ack decoded and QN-correlated by flash520/hj212\n", n)
}

// splitFrame returns the data segment and the CRC field of a raw HJ212 frame.
func splitFrame(raw []byte) ([]byte, []byte) {
	n, _ := strconv.Atoi(string(raw[2:6]))
	return raw[6 : 6+n], raw[6+n : 6+n+4]
}
