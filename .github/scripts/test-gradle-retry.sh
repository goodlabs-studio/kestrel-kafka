#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Tests gradle-retry.sh against a fake wrapper that prints Gradle's real report layout. A genuine resolution failure is
# retried once with --refresh-dependencies and a recovery passes; every other failure is final and never retried, in
# particular a failing test whose own output contains the words of a resolution failure (it must not be turned green by a
# rerun); a persisting resolution failure fails after exactly one retry.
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
resolution() {
  echo "> Task :kestrel-adapters:grpc:generateProto FAILED"
  echo ""
  echo "FAILURE: Build failed with an exception."
  echo ""
  echo "* What went wrong:"
  echo "Execution failed for task ':kestrel-adapters:grpc:generateProto'."
  echo "> Could not resolve all files for configuration ':kestrel-adapters:grpc:protobufToolsLocator_grpc'."
  echo "   > Could not find protoc-gen-grpc-java-1.68.1-linux-x86_64.exe (io.grpc:protoc-gen-grpc-java:1.68.1)."
  echo ""
  echo "* Try:"
  echo "> Run with --stacktrace option to get the stack trace."
  echo "BUILD FAILED in 40s"
}
case "$MODE" in
  recovers)  if [ "$n" -eq 1 ]; then resolution; exit 1; fi; exit 0 ;;
  persists)  resolution; exit 1 ;;
  fine)      exit 0 ;;
  # a build failure that is not resolution
  broken)
    echo "error: cannot find symbol"
    echo "* What went wrong:"
    echo "Execution failed for task ':x:compileJava'."
    echo "> Compilation failed; see the compiler error output for details."
    echo "* Try:"
    exit 1 ;;
  # THE REGRESSION: a failing test whose own output contains the words of a resolution failure, and a rerun that would pass
  testwords)
    if [ "$n" -eq 1 ]; then
      echo "KfakeBackendContractTest > something() FAILED"
      echo "    java.lang.AssertionError: Could not find protoc-gen-grpc-java-1.68.1-linux-x86_64.exe"
      echo "    Could not resolve all files for configuration ':x'"
      echo "> Task :x:test FAILED"
      echo "* What went wrong:"
      echo "Execution failed for task ':x:test'."
      echo "> There were failing tests. See the report at: file:///x/index.html"
      echo "* Try:"
      exit 1
    fi
    exit 0 ;;
  # the test words but Gradle wrote no problem statement at all: not classified, so not retried
  noblock)
    if [ "$n" -eq 1 ]; then echo "Could not find something"; echo "Could not resolve all files for configuration ':x'"; exit 1; fi
    exit 0 ;;
  # a non-dependency verification failure whose message happens to say "Could not find" (reviewer's case)
  license)
    if [ "$n" -eq 1 ]; then
      echo "> Task :license:check FAILED"
      echo "FAILURE: Build failed with an exception."
      echo "* What went wrong:"
      echo "Execution failed for task ':license:check'."
      echo "> Could not find expected license header in source file."
      echo "* Try:"
      echo "Run with --stacktrace"
      echo "BUILD FAILED"
      exit 1
    fi
    exit 0 ;;
  # "Could not resolve" / "Could not GET" with no configuration diagnostic: still not classified
  bare)
    if [ "$n" -eq 1 ]; then
      echo "* What went wrong:"
      echo "Execution failed for task ':x:lint'."
      echo "> Could not resolve the style rules file."
      echo "> Could not GET 'https://example.invalid/rules'."
      echo "* Try:"
      exit 1
    fi
    exit 0 ;;
  # the reviewer's case: Gradle reports two independent failures, the first a resolution failure and the second not
  two)
    if [ "$n" -eq 1 ]; then
      echo "FAILURE: Build completed with 2 failures."
      echo ""
      echo "1: Task failed with an exception."
      echo "-----------"
      echo "* What went wrong:"
      echo "Execution failed for task ':grpc:generateProto'."
      echo "> Could not resolve all files for configuration ':grpc:protobufToolsLocator_grpc'."
      echo "   > Could not find protoc-gen-grpc-java-1.68.1-linux-x86_64.exe (io.grpc:protoc-gen-grpc-java:1.68.1)."
      echo ""
      echo "* Try:"
      echo "> Run with --stacktrace option to get the stack trace."
      echo "==============================================================================="
      echo ""
      echo "2: Task failed with an exception."
      echo "-----------"
      echo "* What went wrong:"
      echo "Execution failed for task ':license:check'."
      echo "> Missing license header."
      echo ""
      echo "* Try:"
      echo "> Run with --stacktrace option to get the stack trace."
      exit 1
    fi
    exit 0 ;;
  # two failures that are BOTH resolution failures: still several failures, still not retried
  twores)
    if [ "$n" -eq 1 ]; then
      echo "FAILURE: Build completed with 2 failures."
      echo "* What went wrong:"
      echo "Execution failed for task ':a:generateProto'."
      echo "> Could not resolve all files for configuration ':a:tools'."
      echo "* Try:"
      echo "* What went wrong:"
      echo "Execution failed for task ':b:generateProto'."
      echo "> Could not resolve all files for configuration ':b:tools'."
      echo "* Try:"
      exit 1
    fi
    exit 0 ;;
  # a resolution failure AND a test failure reported together
  both)
    if [ "$n" -eq 1 ]; then
      echo "* What went wrong:"
      echo "Execution failed for task ':x:test'."
      echo "> There were failing tests."
      echo "Execution failed for task ':y:generateProto'."
      echo "> Could not resolve all files for configuration ':y:tools'."
      echo "* Try:"
      exit 1
    fi
    exit 0 ;;
esac
FAKE
chmod +x "$fake"
export WORK="$work" GRADLEW="$fake"

run() { : > "$work/calls"; MODE="$1" bash "$here/gradle-retry.sh" build >/dev/null 2>&1; echo $?; }
calls() { wc -l < "$work/calls" | tr -d ' '; }

check "a clean build is run once" "$(run fine)" "0"
check "  with one call" "$(calls)" "1"
check "a genuine resolution failure that recovers passes" "$(run recovers)" "0"
check "  after exactly two calls" "$(calls)" "2"
check "  the second with --refresh-dependencies" "$(sed -n 2p "$work/calls")" "--refresh-dependencies build"
check "a build failure is final" "$(run broken)" "1"
check "  and is not retried" "$(calls)" "1"
check "A FAILING TEST whose output has the words of a resolution failure stays red" "$(run testwords)" "1"
check "  and is not retried even though a rerun would pass" "$(calls)" "1"
check "output with no problem statement is not classified, so not retried" "$(run noblock)" "1"
check "  one call" "$(calls)" "1"
check "a resolution failure reported together with a test failure is not retried" "$(run both)" "1"
check "  one call" "$(calls)" "1"
check "a license-header failure that says 'Could not find' stays red" "$(run license)" "1"
check "  and is not retried even though a rerun would pass" "$(calls)" "1"
check "a bare 'Could not resolve'/'Could not GET' without the configuration diagnostic stays red" "$(run bare)" "1"
check "  and is not retried" "$(calls)" "1"
check "two independent failures, the first a resolution failure, stay red" "$(run two)" "1"
check "  and are not retried even though a rerun would pass" "$(calls)" "1"
check "several failures that are all resolution failures are still not retried" "$(run twores)" "1"
check "  one call" "$(calls)" "1"
check "a persisting resolution failure fails" "$(run persists)" "1"
check "  after exactly one retry" "$(calls)" "2"
exit "$fail"
