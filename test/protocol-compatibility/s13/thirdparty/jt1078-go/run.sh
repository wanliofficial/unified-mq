#!/usr/bin/env bash
# Regenerate frame.json from the REAL third-party library
# github.com/cuteLittleDevil/go-jt808/protocol/jt1078 and diff it against the
# committed copy. This proves the pinned artifact in s13_e2e_conformance_SUITE
# (jt1078_thirdparty_go) is genuinely what the third-party library emits.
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
  echo "SKIP: go not installed; cannot regenerate third-party frame" >&2
  exit 2
fi

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT

# -mod=mod lets Go use/refresh go.sum; offline caches are fine once populated.
GOFLAGS="${GOFLAGS:--mod=mod}" go run . >"$tmp" 2>/dev/null

if diff -q "$tmp" frame.json >/dev/null; then
  echo "PASS: cuteLittleDevil/go-jt808 jt1078 reproduces frame.json byte-for-byte"
else
  echo "FAIL: frame.json drifted from what the third-party library emits:" >&2
  diff -u frame.json "$tmp" >&2 || true
  exit 1
fi
