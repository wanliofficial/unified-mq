#!/usr/bin/env bash
# Regenerate frame.json from the REAL third-party github.com/turtlerrrrr/protocol376.1
# (Java) codec and diff it against the committed copy.
#
# The upstream is a Maven project whose parent POM is not published, so we do
# NOT use mvn: we clone the exact commit into an external cache dir (outside the
# repo tree; rebar3 ct copies test/ into _build and chokes on a nested .git),
# fetch its handful of dependencies from Maven Central into the same cache, and
# compile the UNMODIFIED sources with javac. We add only our driver (driver/
# Evidence.java); no upstream source is vendored or redistributed.
#
# Two directions are exercised (see driver/Evidence.java): the library ENCODEs
# genuine terminal->master frames for several AFNs, and DECODEes the simple ones
# back. frame.json holds the encoded hexes + decode results; run.sh diffs it.
#
#   usage: ./run.sh
#   exit 0 = PASS (frame.json reproduced), non-zero = FAIL (drift / no toolchain)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
PIN="fab6207f77f5fe07cc66f049b414251498a36a3b"
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/unified-mq/s13-dlt376-java"
UP="$CACHE/upstream"
JARS="$CACHE/jars"
CLASSES="$CACHE/classes"
DRV="$CACHE/driver"

if ! command -v javac >/dev/null 2>&1; then
  echo "SKIP: javac not installed; cannot regenerate third-party frame" >&2
  exit 2
fi
# Run with the SAME JDK that compiled (PATH 'java' may be older and reject the
# class file version javac produced).
JAVAC="$(command -v javac)"
JAVA="$(dirname "$(readlink -f "$JAVAC")")/java"
[ -x "$JAVA" ] || JAVA="$(command -v java)"

# --- fetch pinned upstream (network, once) ---------------------------------
if [ ! -d "$UP/.git" ] || [ "$(git -C "$UP" rev-parse HEAD 2>/dev/null || true)" != "$PIN" ]; then
  echo ">>> fetching turtlerrrrr/protocol376.1 @ $PIN into $UP (needs network, once)" >&2
  rm -rf "$UP"
  mkdir -p "$CACHE"
  git init -q "$UP"
  git -C "$UP" remote add origin https://github.com/turtlerrrrr/protocol376.1.git
  git -C "$UP" fetch -q --depth 1 origin "$PIN"
  git -C "$UP" checkout -q "$PIN"
fi

# --- fetch Maven deps (network, once) --------------------------------------
mkdir -p "$JARS"
fetch() { # url file
  [ -s "$JARS/$2" ] || curl -fsSL "$1" -o "$JARS/$2"
}
M=https://repo1.maven.org/maven2
fetch $M/commons-codec/commons-codec/1.3/commons-codec-1.3.jar commons-codec-1.3.jar
fetch $M/com/google/code/gson/gson/2.2.4/gson-2.2.4.jar gson-2.2.4.jar
fetch $M/org/jdom/jdom/2.0.2/jdom-2.0.2.jar jdom-2.0.2.jar
fetch $M/commons-collections/commons-collections/3.2.1/commons-collections-3.2.1.jar commons-collections-3.2.1.jar
fetch $M/org/apache/commons/commons-lang3/3.1/commons-lang3-3.1.jar commons-lang3-3.1.jar
fetch $M/com/google/guava/guava/18.0/guava-18.0.jar guava-18.0.jar
fetch $M/org/squirrelframework/squirrel-foundation/0.3.2/squirrel-foundation-0.3.2.jar squirrel-foundation-0.3.2.jar
fetch $M/org/hamcrest/hamcrest-core/1.3/hamcrest-core-1.3.jar hamcrest-core-1.3.jar
# spring-expression is used by the codec but missing from the pom; pin a 2015-era
# release that matches the project's vintage.
fetch $M/org/springframework/spring-expression/4.1.9.RELEASE/spring-expression-4.1.9.RELEASE.jar spring-expression-4.1.9.RELEASE.jar
fetch $M/org/springframework/spring-core/4.1.9.RELEASE/spring-core-4.1.9.RELEASE.jar spring-core-4.1.9.RELEASE.jar
CP="$JARS/*"

# --- compile upstream (verbatim) + driver ----------------------------------
rm -rf "$CLASSES"; mkdir -p "$CLASSES"
find "$UP/src/main/java" -name '*.java' > "$CACHE/sources.txt"
"$JAVAC" -encoding UTF-8 -cp "$CP" -d "$CLASSES" @"$CACHE/sources.txt" 2>&1 \
  | grep -vE '警告|warning|^注|bootstrap' >&2 || true
rm -rf "$DRV"; mkdir -p "$DRV"
"$JAVAC" -encoding UTF-8 -cp "$CLASSES:$CP" -d "$DRV" "$HERE/driver/Evidence.java"

# --- run + diff ------------------------------------------------------------
tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
"$JAVA" -cp "$CLASSES:$DRV:$UP/src/main/resources:$CP" Evidence > "$tmp"

if diff -q "$tmp" frame.json >/dev/null; then
  echo "PASS: turtlerrrrr/protocol376.1 reproduces frame.json"
else
  echo "FAIL: frame.json drifted from the third-party codec:" >&2
  diff -u frame.json "$tmp" >&2 || true
  exit 1
fi
