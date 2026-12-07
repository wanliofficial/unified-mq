#!/usr/bin/env bash
# Independently decode three JT/T 808 0x0200 frames with the REAL third-party
# library github.com/cuteLittleDevil/go-jt808/protocol and diff the result
# against the committed decoded.json. This proves the pinned decode artifact is
# genuinely what a second, independent public implementation produces.
#
# Requires Go (>=1.21). First run needs network (or a populated module cache) to
# fetch github.com/cuteLittleDevil/go-jt808/protocol@v1.18.2 and its deps; after
# that it is offline.
#
#   usage: ./run.sh
#   exit 0 = PASS (byte-identical), non-zero = FAIL (drift)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

if ! command -v go >/dev/null 2>&1; then
  echo "SKIP: go not installed; cannot regenerate third-party decode" >&2
  exit 2
fi

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT

# -mod=mod lets Go use/refresh go.sum; offline caches are fine once populated.
GOFLAGS="${GOFLAGS:--mod=mod}" go run . >"$tmp" 2>/dev/null

if diff -q "$tmp" decoded.json >/dev/null; then
  echo "PASS: cuteLittleDevil/go-jt808 reproduces decoded.json byte-for-byte"
else
  echo "FAIL: decoded.json drifted from what the third-party library decodes:" >&2
  diff -u decoded.json "$tmp" >&2 || true
  exit 1
fi
