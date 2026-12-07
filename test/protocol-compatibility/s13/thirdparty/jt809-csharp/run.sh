#!/usr/bin/env bash
# Regenerate frame.json from the REAL third-party github.com/SmallChi/JT809
# (C#) library and diff it against the committed copy.
#
# Upstream multi-targets net10.0;netstandard2.0;net8.0;net9.0 and pins SDK
# 10.0.100 via global.json. This machine's SDK is 8.0, so after cloning the
# pinned commit into an external cache dir we work on a PRIVATE COPY and
# (a) drop global.json and (b) narrow TargetFrameworks to net8.0 -- build
# configuration only, no source line is edited, and nothing is vendored into
# the repo (rebar3 ct chokes on a nested .git).
#
# Two directions are exercised (see driver/Program.cs): the library ENCODEs an
# upstream 0x1200/0x1201 frame whose EncryptKey forces all four 5B/5A/5D/5E
# escape pairs, and DECODEes our pinned golden 0x1001 login frame with its own
# deserializer.
#
#   usage: ./run.sh
#   exit 0 = PASS (frame.json reproduced), non-zero = FAIL (drift / no toolchain)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
PIN="4e3d2ce2c7bcdd914bdf8754201079dfe3b6a897"
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/unified-mq/s13-jt809-csharp"
UP="$CACHE/upstream"
DRV="$CACHE/driver"

if ! command -v dotnet >/dev/null 2>&1; then
  echo "SKIP: dotnet SDK not installed; cannot regenerate third-party frame" >&2
  exit 2
fi

# --- fetch pinned upstream (network, once) ---------------------------------
# Offline environments can point JT809_UPSTREAM at a pre-existing clone of the
# pinned commit; it must be at exactly $PIN or we refuse (no silent drift).
if [ -n "${JT809_UPSTREAM:-}" ]; then
  [ -d "$JT809_UPSTREAM/.git" ] || { echo "FAIL: JT809_UPSTREAM is not a git clone" >&2; exit 1; }
  got="$(git -C "$JT809_UPSTREAM" rev-parse HEAD 2>/dev/null || true)"
  if [ "$got" != "$PIN" ]; then
    echo "FAIL: JT809_UPSTREAM HEAD=$got, expected $PIN" >&2
    exit 1
  fi
  UP="$JT809_UPSTREAM"
elif [ ! -d "$UP/.git" ] || [ "$(git -C "$UP" rev-parse HEAD 2>/dev/null || true)" != "$PIN" ]; then
  echo ">>> fetching SmallChi/JT809 @ $PIN into $UP (needs network, once)" >&2
  rm -rf "$UP"
  mkdir -p "$CACHE"
  git init -q "$UP"
  git -C "$UP" remote add origin https://github.com/SmallChi/JT809.git
  git -C "$UP" fetch -q --depth 1 origin "$PIN"
  git -C "$UP" checkout -q "$PIN"
fi

# --- retarget the working copy's build only (no source edits) --------------
# Never mutate a shared JT809_UPSTREAM in place: work on a private copy inside
# the cache. Reuse an existing private copy when it is already at the pin.
if [ "$UP" != "$CACHE/upstream" ] || [ "$(git -C "$CACHE/upstream" rev-parse HEAD 2>/dev/null || true)" != "$PIN" ]; then
  rm -rf "$CACHE/upstream"
  mkdir -p "$CACHE"
  cp -a "$UP" "$CACHE/upstream"
fi
UP="$CACHE/upstream"
rm -f "$UP/global.json"
PROPS="$UP/src/Info.props"
[ -f "$PROPS" ] || { echo "FAIL: $PROPS not found" >&2; exit 1; }
sed -i 's#<TargetFrameworks>[^<]*</TargetFrameworks>#<TargetFrameworks>net8.0</TargetFrameworks>#; s#<LangVersion>[^<]*</LangVersion>#<LangVersion>latest</LangVersion>#' "$PROPS"

# --- build + run the driver against the pinned sources ---------------------
rm -rf "$DRV"
mkdir -p "$DRV"
cp "$HERE/driver/Driver.csproj" "$HERE/driver/Program.cs" "$DRV/"

export DOTNET_CLI_TELEMETRY_OPTOUT=1
export DOTNET_NOLOGO=1
export DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
# Build first, then run the built assembly: dotnet build puts build output on
# STDOUT, which would otherwise pollute the JSON we diff.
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
  echo "PASS: SmallChi/JT809 reproduces frame.json byte-for-byte"
else
  echo "FAIL: frame.json drifted from what the third-party library emits:" >&2
  diff -u frame.json "$tmp" >&2 || true
  exit 1
fi
