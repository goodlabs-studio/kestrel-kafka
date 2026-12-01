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
controlled=${KESTREL_CONTROLLED_RUNS:-100}
full=${KESTREL_FULL_RUNS:-20}
for count in "$controlled" "$full"; do
    [[ $count =~ ^[1-9][0-9]*$ ]] || { echo "run counts must be positive integers" >&2; exit 2; }
done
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
    printf 'revision=%s\ncontrolled_probe_runs=%s\nfull_build_runs=%s\n' "$revision" "$controlled" "$full"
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
run controlled-probes bash verification/determinism/run-probes.sh . "$output/classes" "$controlled"
for ((i=2; i<=full; i++)); do
    # Vary Gradle task scheduling, not the semantic ordering of controlled test stimuli.
    workers=1; mode=--no-parallel
    if (( i % 2 != 0 )); then workers=4; mode=--parallel; fi
    printf -v name 'ordinary-%02d' "$i"
    run "$name" gradle build --continue "$mode" "--max-workers=$workers"
done
stage=complete
if (( controlled < 100 || full < 20 )); then
    echo "Reduced campaign passed; not the proposed full repeated acceptance target."
else
    echo "Configured campaign passed. Owner review and unresolved audit findings remain separate gates."
fi
