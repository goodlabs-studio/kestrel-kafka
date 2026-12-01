#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Usage: bash run-probes.sh /path/to/repository [path/to/output-classes]
# Run against an original snapshot (expected nonzero) and a patched snapshot (expected zero).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "${1:?provide repository root}" && pwd)
classes=${2:-$(mktemp -d)}
mkdir -p "$classes"
cd "$root"
sources=$(mktemp)
trap 'rm -f "$sources"' EXIT
find kestrel-domain/src/main/java kestrel-application/src/main/java kestrel-tests/determinism/src/main/java -name '*.java' -print > "$sources"
find kestrel-backends/kafka-real/src/main/java -name EventLog.java -print >> "$sources"
find kestrel-application/src/test/java \( -name ScriptedCluster.java -o -name WorkloadCheckpointCases.java -o -name RunActorCases.java -o -name SchedulerProgressCases.java \) -print >> "$sources"
find kestrel-tests/backend-contract/src -name RunWaits.java -o -name ObservationProbe.java -o -name ObservationClock.java -o -name LogicalDeadlineDriver.java -o -name ExplicitActorClockCases.java >> "$sources"
lint=cast,deprecation,divzero,empty,fallthrough,finally,overrides,rawtypes,removal,serial,static,try,unchecked,varargs
javac --release 17 "-Xlint:$lint" -Werror -d "$classes" @"$sources" "$here/CompositionProbe.java" "$here/EventLogProbe.java" "$here/CausalPlanProbe.java" "$here/PreparedObservationProbe.java"
failed=0
for probe in domain.scenario.CompositionProbe backends.kafka.EventLogProbe application.service.CausalPlanProbe application.service.PreparedObservationProbe application.service.WorkloadCheckpointCases application.service.RunActorCases contract.ExplicitActorClockCases application.service.SchedulerProgressCases; do
    java -cp "$classes" studio.goodlabs.kafka.kestrel."$probe" || failed=1
done
exit "$failed"
