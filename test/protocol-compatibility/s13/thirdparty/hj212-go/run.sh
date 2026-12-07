#!/usr/bin/env bash
# Regenerate frame.json from the REAL third-party library github.com/flash520/hj212
# and diff it against the committed copy; then prove the BIDIRECTIONAL path by
# decoding (with the library's own decoder + CRCCheckout) the exact CN=9014 reply
# our server produces for this upload.
#
# Requires Go (>=1.21). First run needs network (or a populated module cache) to
# fetch github.com/flash520/hj212@v0.0.6 and its deps; after that it is offline.
#
#   usage: ./run.sh
#   exit 0 = PASS, non-zero = FAIL (drift, or reply CRC no longer verifies)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

if ! command -v go >/dev/null 2>&1; then
  echo "SKIP: go not installed; cannot regenerate third-party frame" >&2
  exit 2
fi

# The exact CN=9014 data-ack our broker_proto_hj212 front end sends back for the
# frame in frame.json (same QN/ST/MN echoed, Flag=4, empty CP, CRC 9241). Pinned
# so run.sh can re-check the reply with the third-party decoder offline.
REPLY_HEX="232330303837514e3d32303234303130313132333034353030303b53543d33323b434e3d393031343b50573d3132333435363b4d4e3d3031303030304138393030303136463030303136394443303b466c61673d343b43503d26262626393234310d0a"

tmp="$(mktemp)"
dtmp="$(mktemp)"
trap 'rm -f "$tmp" "$dtmp"' EXIT

# -mod=mod lets Go use/refresh go.sum; offline caches are fine once populated.
GOFLAGS="${GOFLAGS:--mod=mod}" go run . >"$tmp" 2>/dev/null

if diff -q "$tmp" frame.json >/dev/null; then
  echo "PASS: flash520/hj212 reproduces frame.json byte-for-byte"
else
  echo "FAIL: frame.json drifted from what the third-party library emits:" >&2
  diff -u frame.json "$tmp" >&2 || true
  exit 1
fi

# Bidirectional: the third-party library must decode OUR reply and its own
# CRCCheckout must reproduce our reply's CRC field.
GOFLAGS="${GOFLAGS:--mod=mod}" go run . --decode "$REPLY_HEX" >"$dtmp" 2>/dev/null
if grep -q '"crc_ok": true' "$dtmp" \
   && grep -q '"cn": 9014' "$dtmp" \
   && grep -q '"mn": "010000A8900016F000169DC0"' "$dtmp"; then
  echo "PASS: flash520/hj212 decodes our CN=9014 reply, crc_ok=true"
else
  echo "FAIL: third-party decoder did not accept our reply:" >&2
  cat "$dtmp" >&2
  exit 1
fi
