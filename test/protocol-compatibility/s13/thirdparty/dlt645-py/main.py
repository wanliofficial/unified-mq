#!/usr/bin/env python3
"""Provenance for the DL/T 645-2007 third-party interop evidence.

Uses the REAL, public PyPI library `dlt645` v3.2.0 (Apache-2.0,
https://gitee.com/chen-dongyu123/dlt645) -- not a client we wrote -- to:

  (A) build a genuine METER-SIDE response frame (control code 0x91, a
      "read data" answer). This is exactly the direction our collecting
      front end RECEIVES: a meter answering a master's read. We prove the
      library (a) byte-reproduces our committed golden `read_response`
      frame, and (b) emits a fresh, distinct 0x91 response whose wire bytes
      our dlt645_codec accepts field-for-field.

  (B) decode our committed golden response with the library's OWN
      `DLT645Protocol.deserialize` -- an independent decoder agreeing with
      ours on control code / address / data.

The bytes are pinned into s13_e2e_conformance_SUITE (dlt645_thirdparty_py);
run.sh re-runs this and diffs frame.json so the pinned artifact cannot drift
from what the third-party library actually emits.

Data-domain note: DL/T 645 adds 0x33 to every data byte on the wire and the
address is transmitted least-significant-byte first. `build_frame` takes the
DECODED address (wire order) and DECODED data, and applies both transforms.
"""
import json
import sys

from dlt645.protocol.protocol import DLT645Protocol

# The committed golden `read_response` we must be able to reproduce exactly.
GOLDEN_HEX = "6812107856341268910833333333ab8967454b16"

# Meter 123456781012 (BCD) reading 00 00 00 00 78 56 34 12 -- the golden case,
# given decoded (0x33 removed) and in wire address order.
GOLDEN_ADDR = bytes([0x12, 0x10, 0x78, 0x56, 0x34, 0x12])
GOLDEN_DATA = bytes([0x00, 0x00, 0x00, 0x00, 0x78, 0x56, 0x34, 0x12])

# A distinct meter response replayed through the real listener in CT: meter
# 010203040506 answering a read with energy value 34 12 00 00 (decoded).
INBOUND_ADDR = bytes([0x06, 0x05, 0x04, 0x03, 0x02, 0x01])
INBOUND_DATA = bytes([0x34, 0x12, 0x00, 0x00])


def build(addr_wire: bytes, ctrl: int, data_decoded: bytes) -> bytes:
    return bytes(DLT645Protocol.build_frame(addr_wire, ctrl, data_decoded,
                                            preamble_count=0))


def main() -> int:
    golden_built = build(GOLDEN_ADDR, 0x91, GOLDEN_DATA)
    if golden_built.hex() != GOLDEN_HEX:
        print(f"FATAL: library no longer reproduces golden frame\n"
              f"  built : {golden_built.hex()}\n  golden: {GOLDEN_HEX}",
              file=sys.stderr)
        return 1

    inbound = build(INBOUND_ADDR, 0x91, INBOUND_DATA)

    # Independent decode of our committed golden frame with the library's own
    # decoder. `Frame.addr` is wire order, `Frame.data` has 0x33 removed.
    gf = DLT645Protocol.deserialize(bytes.fromhex(GOLDEN_HEX))
    if gf is None:
        print("FATAL: library failed to deserialize the golden frame",
              file=sys.stderr)
        return 1

    out = {
        "library": "dlt645",
        "version": "3.2.0",
        "license": "Apache-2.0",
        "source": "https://gitee.com/chen-dongyu123/dlt645",
        "role": "meter-side response encoder + independent decoder "
                "(the direction our collecting front end receives)",
        "golden_reproduce_hex": golden_built.hex(),
        "golden_matches_committed": golden_built.hex() == GOLDEN_HEX,
        "inbound_hex": inbound.hex(),
        "inbound_len_bytes": len(inbound),
        "meter_addr_bcd": INBOUND_ADDR[::-1].hex(),
        "control": "0x91",
        "data_hex": INBOUND_DATA.hex(),
        "dst_expect": "dlt645/" + INBOUND_ADDR[::-1].hex(),
        "payload_expect_hex": INBOUND_DATA.hex(),
        "deserialize_golden": {
            "ctrl_code": f"0x{gf.ctrl_code:02x}",
            "addr_wire": bytes(gf.addr).hex(),
            "data_hex": bytes(gf.data).hex(),
        },
    }
    json.dump(out, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())