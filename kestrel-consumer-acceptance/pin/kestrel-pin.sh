#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# kestrel-pin.sh: obtain KESTREL by a version and a SHA-256 from an archive of the staged repository (#122).
#
# This is what a consuming CI job vendors. It needs bash, tar, a SHA-256 tool (sha256sum or shasum) and a Java
# runtime at the minimum the pin declares. It needs no KESTREL source and no Go toolchain: the sidecar is the
# per-platform artifact inside the archive, verified again by the launcher before every launch.
#
#   kestrel-pin.sh consume --archive FILE --version V --sha256 HEX --into DIR [--allow-snapshot]
#
# Environment: JAVA_HOME (used when set, and never silently replaced by another Java), KESTREL_PIN_PLATFORM
# (overrides the detected platform, for example linux-amd64).
#
# On success DIR holds repo/ (a Maven repository to resolve KESTREL from and nothing else), PIN-MANIFEST.properties
# and PIN-FILES.sha256, and the last line printed is `repo=<DIR>/repo`. On any failure nothing is left in DIR, and
# the exit status says what failed:
#   10 usage   11 archive missing or not the pinned bytes   12 unsafe archive   13 not a pin, or an artifact is
#   not what the manifest lists   14 version   15 platform not covered   16 no usable Java
set -euo pipefail

fail() { # status message...
  local status=$1
  shift
  echo "kestrel-pin: error: $*" >&2
  exit "$status"
}

usage() {
  fail 10 "usage: kestrel-pin.sh consume --archive FILE --version V --sha256 HEX --into DIR [--allow-snapshot]"
}

# Under Git Bash or MSYS a Windows path must be converted before tar sees it (tar reads `D:` as a host).
unix_path() {
  if command -v cygpath >/dev/null 2>&1; then cygpath -u "$1"; else printf '%s' "$1"; fi
}

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d' ' -f1
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | cut -d' ' -f1
  else
    fail 10 "neither sha256sum nor shasum is available to verify the archive"
  fi
}

manifest_value() { # file key
  grep -m1 "^$2=" "$1" | cut -d= -f2- | tr -d '\r' || true
}

detect_platform() {
  if [ -n "${KESTREL_PIN_PLATFORM:-}" ]; then
    printf '%s' "$KESTREL_PIN_PLATFORM"
    return
  fi
  local os arch
  case "$(uname -s)" in
    Linux*) os=linux ;;
    Darwin*) os=darwin ;;
    MINGW* | MSYS* | CYGWIN*) os=windows ;;
    *) os=$(uname -s | tr '[:upper:]' '[:lower:]') ;;
  esac
  case "$(uname -m)" in
    x86_64 | amd64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) arch=$(uname -m) ;;
  esac
  printf '%s-%s' "$os" "$arch"
}

java_major() { # prints the major version of the Java at $1, or nothing
  local line first rest major minor
  line=$("$1" -version 2>&1 | head -n 1 || true)
  first=$(printf '%s' "$line" | sed -n 's/.*version "\([0-9][0-9]*\).*/\1/p')
  rest=$(printf '%s' "$line" | sed -n 's/.*version "[0-9][0-9]*\.\([0-9][0-9]*\).*/\1/p')
  major=$first
  minor=$rest
  if [ "$major" = "1" ] && [ -n "$minor" ]; then major=$minor; fi # 1.8 is Java 8
  printf '%s' "$major"
}

check_java() { # minimum
  local minimum=$1 java major
  if [ -n "${JAVA_HOME:-}" ]; then
    java="$JAVA_HOME/bin/java"
    if [ ! -x "$java" ] && [ ! -x "$java.exe" ]; then
      fail 16 "JAVA_HOME is $JAVA_HOME but there is no java at $java: set JAVA_HOME to a Java $minimum or newer, or unset it to use the java on the PATH"
    fi
  else
    java=$(command -v java || true)
    [ -n "$java" ] || fail 16 "no java on the PATH and JAVA_HOME is not set: KESTREL needs a Java $minimum or newer runtime"
  fi
  major=$(java_major "$java")
  [ -n "$major" ] || fail 16 "could not read the Java version of $java"
  [ "$major" -ge "$minimum" ] || fail 16 "this pin needs Java $minimum or newer, found Java $major at $java"
  echo "kestrel-pin: java $major at $java"
}

cmd=${1:-}
[ "$cmd" = "consume" ] || usage
shift
archive='' version='' pin='' into='' allow_snapshot=0
while [ $# -gt 0 ]; do
  case "$1" in
    --archive) [ $# -ge 2 ] || usage; archive=$2; shift 2 ;;
    --version) [ $# -ge 2 ] || usage; version=$2; shift 2 ;;
    --sha256) [ $# -ge 2 ] || usage; pin=$2; shift 2 ;;
    --into) [ $# -ge 2 ] || usage; into=$2; shift 2 ;;
    --allow-snapshot) allow_snapshot=1; shift ;;
    *) usage ;;
  esac
done
{ [ -n "$archive" ] && [ -n "$version" ] && [ -n "$pin" ] && [ -n "$into" ]; } || usage
printf '%s' "$pin" | grep -Eq '^[0-9a-f]{64}$' || fail 10 "--sha256 must be 64 lowercase hex digits, got: $pin"

archive_u=$(unix_path "$archive")
into_u=$(unix_path "$into")
[ -f "$archive_u" ] || fail 11 "archive not found: $archive"
if [ -e "$into_u" ] && [ -n "$(ls -A "$into_u" 2>/dev/null)" ]; then
  fail 10 "--into $into already exists and is not empty: refusing to mix a pin with other files"
fi

# 1. The bytes are the pinned bytes, before anything is read from the archive.
actual=$(sha256_of "$archive_u")
[ "$actual" = "$pin" ] || fail 11 "the SHA-256 of $archive is $actual, which does not match the pin $pin: the archive is corrupted or is not the pinned one, and nothing was unpacked"

# 2. The archive holds nothing that could write outside of where it is unpacked.
listing=$(tar -tzf "$archive_u") || fail 12 "$archive is not a readable tar.gz archive, although its SHA-256 matches the pin"
if printf '%s\n' "$listing" | grep -Eq '^(/|[A-Za-z]:)|(^|/)\.\.(/|$)'; then
  fail 12 "$archive has an entry with an absolute path or a parent directory, and nothing was unpacked"
fi
if tar -tvzf "$archive_u" | grep -Eq '^[lh]'; then
  fail 12 "$archive has a link entry, which a pinned archive never has, and nothing was unpacked"
fi

# 3. Unpack beside the destination, verify there, and move into place only a pin that passed everything.
parent=$(dirname "$into_u")
mkdir -p "$parent"
stage=$(mktemp -d "$parent/.kestrel-pin.XXXXXX")
listed=$(mktemp)
found=$(mktemp)
trap 'rm -rf "$stage" "$listed" "$found"' EXIT
tar -xzf "$archive_u" -C "$stage"
manifest="$stage/PIN-MANIFEST.properties"
sums="$stage/PIN-FILES.sha256"
if [ ! -f "$manifest" ] || [ ! -f "$sums" ] || [ ! -d "$stage/repo" ]; then
  fail 13 "$archive is not a KESTREL pin: PIN-MANIFEST.properties, PIN-FILES.sha256 or repo/ is missing"
fi

recorded=$(manifest_value "$manifest" version)
[ "$recorded" = "$version" ] || fail 14 "the pin asks for version $version but the archive holds ${recorded:-no version}"
case "$version" in
  *-SNAPSHOT)
    [ "$allow_snapshot" = 1 ] || fail 14 "version $version is a SNAPSHOT, which is not a pin: build the archive with a fixed version (-Pkestrel.version=...) or pass --allow-snapshot knowingly"
    ;;
esac

# 4. A Java the pin can run on, before anything is unpacked into place.
minimum=$(manifest_value "$manifest" java.minimum)
printf '%s' "$minimum" | grep -Eq '^[0-9]+$' || fail 13 "the manifest declares no Java minimum"
check_java "$minimum"

# 5. Every file is what the manifest lists, and nothing else is there.
while IFS= read -r line || [ -n "$line" ]; do
  [ -n "$line" ] || continue
  want=${line%% *}
  path=${line#*  }
  printf '%s\n' "$path" >>"$listed"
  [ -f "$stage/$path" ] || fail 13 "$path is missing from the archive, and the manifest lists it"
  have=$(sha256_of "$stage/$path")
  [ "$have" = "$want" ] || fail 13 "$path does not match the manifest: its SHA-256 is $have, the manifest lists $want"
done <"$sums"
(cd "$stage" && find repo -type f | LC_ALL=C sort) >"$found"
LC_ALL=C sort -o "$listed" "$listed"
extra=$(LC_ALL=C comm -13 "$listed" "$found" | head -n 5)
[ -z "$extra" ] || fail 13 "the archive holds files that are not listed in the manifest: $(printf '%s' "$extra" | tr '\n' ' ')"

# 6. The sidecar of this platform is there.
platform=$(detect_platform)
packaged=$(manifest_value "$manifest" platforms.packaged)
if ! printf ',%s,' "$packaged" | grep -q ",$platform,"; then
  fail 15 "no sidecar for platform $platform in this pin: it covers $packaged"
fi
grep -Eq "kestrel-backend-kfake-sidecar-.*-$platform\.jar\$" "$listed" ||
  fail 15 "no sidecar for platform $platform in this pin: the manifest names it but the archive lists no such jar"

revision=$(manifest_value "$manifest" source.revision)
exercised=$(manifest_value "$manifest" platforms.exercised-by-ci)
[ ! -d "$into_u" ] || rmdir "$into_u" # an empty destination was allowed; mv must not put the pin inside it
mv "$stage" "$into_u"
echo "kestrel-pin: verified KESTREL $version (source revision $revision, platform $platform)"
echo "kestrel-pin: KESTREL's CI exercises only: $exercised; that is not a support claim for any other platform"
echo "repo=$(printf '%s' "$into" | tr '\\' '/')/repo"
