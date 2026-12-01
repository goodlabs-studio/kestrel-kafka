#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Usage: bash run-probes.sh /path/to/repository [path/to/output-classes] [positive repeat count] [all|standalone-only]
# Run all cases without Gradle, or only the four standalone groups after a fresh native build.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "${1:?provide repository root}" && pwd)
classes=${2:-$(mktemp -d)}
repeats=${3:-1}
mode=${4:-all}
case "$mode" in all|standalone-only) ;; *) echo "invalid probe scope: $mode" >&2; exit 2;; esac
[[ $repeats =~ ^[1-9][0-9]*$ ]] || { echo "invalid repeat count: $repeats" >&2; exit 2; }
mkdir -p "$classes"
cd "$root"
sources=$(mktemp)
trap 'rm -f "$sources"' EXIT
find kestrel-domain/src/main/java kestrel-application/src/main/java kestrel-tests/determinism/src/main/java -name '*.java' -print > "$sources"
find kestrel-backends/kafka-real/src/main/java -name EventLog.java -print >> "$sources"
find kestrel-application/src/test/java -name ScriptedCluster.java -print >> "$sources"
probes=(domain.scenario.CompositionProbe backends.kafka.EventLogProbe application.service.CausalPlanProbe application.service.PreparedObservationProbe)
if [[ $mode == all ]]; then
    find kestrel-application/src/test/java \( -name WorkloadCheckpointCases.java -o -name RunActorCases.java -o -name SchedulerProgressCases.java \) -print >> "$sources"
    find kestrel-tests/backend-contract/src \( -name RunWaits.java -o -name ObservationProbe.java -o -name ObservationClock.java -o -name LogicalDeadlineDriver.java -o -name ExplicitActorClockCases.java \) -print >> "$sources"
    find kestrel-host/src/main/java -name HostRunOutcome.java -print >> "$sources"
    find kestrel-host/src/test/java -name HostRunOutcomeProbe.java -print >> "$sources"
    probes+=(application.service.WorkloadCheckpointCases application.service.RunActorCases contract.ExplicitActorClockCases application.service.SchedulerProgressCases host.internal.HostRunOutcomeProbe)
fi
lint=cast,deprecation,divzero,empty,fallthrough,finally,overrides,rawtypes,removal,serial,static,try,unchecked,varargs
javac --release 17 "-Xlint:$lint" -Werror -d "$classes" @"$sources" "$here/CompositionProbe.java" "$here/EventLogProbe.java" "$here/CausalPlanProbe.java" "$here/PreparedObservationProbe.java"
failed=0
for ((iteration=1; iteration<=repeats; iteration++)); do
    echo "Probe execution $iteration/$repeats"
    for probe in "${probes[@]}"; do
        java -cp "$classes" studio.goodlabs.kafka.kestrel."$probe" || failed=1
    done
    if ((failed)); then exit "$failed"; fi
done
exit "$failed"
