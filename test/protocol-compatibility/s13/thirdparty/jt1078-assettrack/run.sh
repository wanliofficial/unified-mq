#!/usr/bin/env bash
# Independently decode four JT/T 1078-2016 frames with the REAL third-party
# library github.com/assettrackhq/jt808/stream and diff the result against the
# committed decoded.json. This proves the pinned artifact is genuinely what a
# second, independent public implementation (a different author from the
# cuteLittleDevil encoder used in ../jt1078-go/) produces.
#
# This harness needs Go >= 1.27 (github.com/assettrackhq/jt808 v0.3.0's go.mod
# floor). It prefers the `go` on PATH if new enough, otherwise falls back to a
# Go >= 1.27 toolchain already in the module cache (where GOTOOLCHAIN downloads
# land). GOROOT is unset so whichever `go` we pick uses its OWN tools -- a stale
# GOROOT pointing at an older SDK makes the compiler and assembler versions clash.
# First run needs network (or a populated module cache) to fetch the module.
#
#   usage: ./run.sh
#   exit 0 = PASS (byte-identical), 1 = FAIL (drift), 2 = SKIP (no Go >= 1.27)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

go_ok() { "$1" version 2>/dev/null | grep -Eq 'go1\.(2[7-9]|[3-9][0-9])'; }

GO=""
if command -v go >/dev/null 2>&1 && go_ok go; then
  GO="go"
else
  cache="$(go env GOMODCACHE 2>/dev/null || echo "$HOME/go/pkg/mod")"
  cand="$(ls -d "$cache"/golang.org/toolchain@v0.0.1-go1.2[7-9]*/bin/go 2>/dev/null | sort -V | tail -1 || true)"
  if [ -n "${cand:-}" ] && go_ok "$cand"; then
    GO="$cand"
  fi
fi
if [ -z "$GO" ]; then
  echo "SKIP: needs Go >= 1.27 (github.com/assettrackhq/jt808 floor); none found" >&2
  exit 2
fi

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT

env -u GOROOT GOTOOLCHAIN=local GOFLAGS="${GOFLAGS:--mod=mod}" "$GO" run . >"$tmp" 2>/dev/null

if diff -q "$tmp" decoded.json >/dev/null; then
  echo "PASS: assettrackhq/jt808 reproduces decoded.json byte-for-byte"
else
  echo "FAIL: decoded.json drifted from what the third-party library decodes:" >&2
  diff -u decoded.json "$tmp" >&2 || true
  exit 1
fi
