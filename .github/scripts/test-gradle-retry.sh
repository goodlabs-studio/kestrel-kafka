#!/usr/bin/env bash
# Tests gradle-retry.sh against a fake wrapper: a resolution failure is retried once with --refresh-dependencies and a
# recovery passes; a build failure is not retried; a resolution failure that persists fails after exactly one retry.
set -u
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
fail=0
check() { if [ "$2" != "$3" ]; then echo "FAIL: $1: expected '$3', got '$2'"; fail=1; else echo "ok: $1"; fi; }

fake="$work/gradlew"
cat > "$fake" <<'FAKE'
#!/usr/bin/env bash
echo "$*" >> "$WORK/calls"
n=$(wc -l < "$WORK/calls")
case "$MODE" in
  recovers) if [ "$n" -eq 1 ]; then echo "Could not find protoc-gen-grpc-java-1.68.1-linux-x86_64.exe"; exit 1; fi; exit 0 ;;
  broken)   echo "error: cannot find symbol"; echo "1 test failed"; exit 1 ;;
  persists) echo "Could not resolve all files for configuration ':x'"; exit 1 ;;
  fine)     exit 0 ;;
esac
FAKE
chmod +x "$fake"
export WORK="$work" GRADLEW="$fake"

run() { : > "$work/calls"; MODE="$1" bash "$here/gradle-retry.sh" build >/dev/null 2>&1; echo $?; }

check "a clean build is run once" "$(run fine)" "0"
check "  with one call" "$(wc -l < "$work/calls" | tr -d ' ')" "1"
check "a resolution failure that recovers passes" "$(run recovers)" "0"
check "  after exactly two calls" "$(wc -l < "$work/calls" | tr -d ' ')" "2"
check "  the second with --refresh-dependencies" "$(sed -n 2p "$work/calls")" "--refresh-dependencies build"
check "a build failure is final" "$(run broken)" "1"
check "  and is not retried" "$(wc -l < "$work/calls" | tr -d ' ')" "1"
check "a persisting resolution failure fails" "$(run persists)" "1"
check "  after exactly one retry" "$(wc -l < "$work/calls" | tr -d ' ')" "2"
exit "$fail"
