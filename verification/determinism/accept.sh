#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Run from a committed candidate with Docker and the pinned build toolchains available.
# Usage: bash verification/determinism/accept.sh ../acceptance-logs [supported Gradle properties]
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
output=${1:?provide a new log directory outside this repository}
shift
for property in "$@"; do
    case "$property" in
        -Pkestrel.pin.bash=*|-Pkestrel.docs.python=*) ;;
        *) echo "unsupported acceptance property: $property" >&2; exit 2 ;;
    esac
done
properties=("$@")
# Repetition is targeted investigation, not a mandatory system acceptance gate.
# Reject obsolete overrides rather than silently changing the requested campaign.
if [[ -v KESTREL_CONTROLLED_RUNS || -v KESTREL_FULL_RUNS ]]; then
    echo "obsolete repetition overrides: unset KESTREL_CONTROLLED_RUNS and KESTREL_FULL_RUNS; use run-probes.sh for targeted repetition" >&2
    exit 2
fi
revision=$(git rev-parse HEAD)
check_source() {
    [[ $(git rev-parse HEAD) == "$revision" && -z $(git status --porcelain) ]] || {
        echo "candidate revision changed or working tree is dirty" >&2; return 1;
    }
}
check_source
[[ ! -e $output ]] || { echo "log directory already exists: $output" >&2; exit 2; }
mkdir -p "$output"
output=$(cd "$output" && pwd)
case "$output/" in "$root/"*) echo "log directory must be outside the checkout" >&2; rmdir "$output"; exit 2;; esac
stage=environment
trap 'status=$?; printf "exit=%s\nlast_stage=%s\nrevision=%s\n" "$status" "$stage" "$revision" > "$output/result.txt"' EXIT
{
    printf 'revision=%s\nstandalone_probe_runs=1\nfull_build_runs=1\nprobe_scope=standalone-only\n' "$revision"
    printf 'gradle_properties='; printf '%q ' "${properties[@]}"; printf '\n'
    uname -a
    java -version
    go version
    git --version
} > "$output/environment.log" 2>&1
run() {
    stage=$1; shift
    check_source
    printf '\n=== %s ===\n' "$stage"
    "$@" 2>&1 | tee "$output/$stage.log"
    check_source
    printf '%s PASS\n' "$stage" >> "$output/completed.txt"
}
gradle() {
    bash ./gradlew "$@" "${properties[@]}" -Pkestrel.verify.fresh --no-build-cache --console=plain --stacktrace
}
# Fail early before spending time on repeated runs. No retry wrapper or dirty-pin override.
run ordinary-01 gradle build --continue
run docs gradle docs
run distribution gradle :kestrel-dist:verifyDistribution
run real-kafka-java gradle :kestrel-tests:kfake-backend:realKafkaConformance
run real-kafka-go gradle :kestrel-tests:remote-go:goTestRealKafka
run build-lifecycle bash .github/scripts/check-build-lifecycle.sh "${properties[@]}"
run retry-negative-controls bash .github/scripts/test-gradle-retry.sh
run sidecar-negative-controls bash kestrel-backends/kfake/negative-controls.sh
# Native JUnit already executes the five shared case groups; do not execute them twice.
run controlled-probes bash verification/determinism/run-probes.sh . "$output/classes" 1 standalone-only
stage=complete
echo "System verification passed. Owner review and unresolved audit findings remain separate gates."
