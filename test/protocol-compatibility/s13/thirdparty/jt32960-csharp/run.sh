#!/usr/bin/env bash
# Regenerate frame.json from the REAL third-party github.com/SmallChi/JTNewEnergy
# (C#) library and diff it against the committed copy.
#
# The upstream is a netstandard2.0 project (MIT, Copyright (c) 2018 SmallChi).
# We clone the exact commit into an external cache dir (outside the repo tree;
# rebar3 ct copies test/ into _build and chokes on a nested .git), point a small
# local driver at it via ProjectReference, and run it. No upstream source is
# vendored or redistributed and none is modified.
#
# Two directions are exercised (see driver/Program.cs): the library ENCODEs two
# genuine DEVICE -> PLATFORM frames (login 0x01, logout 0x04), and DECODEes our
# pinned golden login + heartbeat frames with its own deserializer.
#
# Needs a .NET SDK (8.0 seen; the library targets netstandard2.0 so any modern
# SDK works). First run needs network (or a populated NuGet cache) for the
# library's package references.
#
#   usage: ./run.sh
#   exit 0 = PASS (frame.json reproduced), non-zero = FAIL (drift / no toolchain)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
PIN="16c058c89d42f124f4653328c24fc74f6d9372e5"
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/unified-mq/s13-jt32960-csharp"
UP="$CACHE/upstream"
DRV="$CACHE/driver"

if ! command -v dotnet >/dev/null 2>&1; then
  echo "SKIP: dotnet SDK not installed; cannot regenerate third-party frame" >&2
  exit 2
fi

# --- fetch pinned upstream (network, once) ---------------------------------
# Offline environments can point JT32960_UPSTREAM at a pre-existing clone of
# the pinned commit; it must be at exactly $PIN or we refuse (no silent drift).
if [ -n "${JT32960_UPSTREAM:-}" ]; then
  [ -d "$JT32960_UPSTREAM/.git" ] || { echo "FAIL: JT32960_UPSTREAM is not a git clone" >&2; exit 1; }
  got="$(git -C "$JT32960_UPSTREAM" rev-parse HEAD 2>/dev/null || true)"
  if [ "$got" != "$PIN" ]; then
    echo "FAIL: JT32960_UPSTREAM HEAD=$got, expected $PIN" >&2
    exit 1
  fi
  UP="$JT32960_UPSTREAM"
elif [ ! -d "$UP/.git" ] || [ "$(git -C "$UP" rev-parse HEAD 2>/dev/null || true)" != "$PIN" ]; then
  echo ">>> fetching SmallChi/JTNewEnergy @ $PIN into $UP (needs network, once)" >&2
  rm -rf "$UP"
  mkdir -p "$CACHE"
  git init -q "$UP"
  git -C "$UP" remote add origin https://github.com/SmallChi/JTNewEnergy.git
  git -C "$UP" fetch -q --depth 1 origin "$PIN"
  git -C "$UP" checkout -q "$PIN"
fi

# --- build + run the driver against the pinned sources ---------------------
rm -rf "$DRV"
mkdir -p "$DRV"
cp "$HERE/driver/Driver.csproj" "$HERE/driver/Program.cs" "$DRV/"

export DOTNET_CLI_TELEMETRY_OPTOUT=1
export DOTNET_NOLOGO=1
export DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
# Build first, then run the built assembly: dotnet build/run puts build output
# on STDOUT, which would otherwise pollute the JSON we diff.
dotnet build "$DRV" -c Release -p:UpstreamDir="$UP" -v q >"$CACHE/build.log" 2>&1 || {
  echo "FAIL: driver failed to build; see $CACHE/build.log" >&2
  tail -n 20 "$CACHE/build.log" >&2 || true
  exit 1
}
DLL="$DRV/bin/Release/net8.0/Driver.dll"
dotnet "$DLL" >"$tmp" 2>"$CACHE/run.log" || {
  echo "FAIL: driver failed to run; see $CACHE/run.log" >&2
  tail -n 20 "$CACHE/run.log" >&2 || true
  exit 1
}

if diff -q "$tmp" frame.json >/dev/null; then
  echo "PASS: SmallChi/JTNewEnergy reproduces frame.json byte-for-byte"
else
  echo "FAIL: frame.json drifted from what the third-party library emits:" >&2
  diff -u frame.json "$tmp" >&2 || true
  exit 1
fi
