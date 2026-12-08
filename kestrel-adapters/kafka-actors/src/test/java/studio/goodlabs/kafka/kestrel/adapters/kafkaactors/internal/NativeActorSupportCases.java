// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.Set;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/** No Kafka library or server is needed to exercise the pure support boundary. */
final class NativeActorSupportCases {
    static void catalogue() {
        var target = ExecutionTarget.of("kfake");
        var plans = Catalogue.list().stream().filter(e -> e.actorWorkload().isPresent()).toList();
        var admitted = plans.stream().filter(e -> NativeActorSupport.unsupported(e.definition(), target).isEmpty())
                .map(Catalogue.Entry::id).collect(Collectors.toSet());
        var expected = Set.of("produce.held-head-pipeline", "produce.before-apply-disconnect-idempotent",
                "produce.before-apply-disconnect-plain", "fetch.compaction-offset-gaps", "coordinator.ordered-directory-batches");
        if (plans.size() != 162 || !admitted.equals(expected)) throw new AssertionError("native support differs: " + admitted);
        for (var e : plans) {
            if (!expected.contains(e.id()) && NativeActorSupport.unsupported(e.definition(),target).orElseThrow().isBlank())
                throw new AssertionError("no refusal reason: " + e.id());
        }
        System.out.println("PASS pure native adapter preflight: " + admitted.size() + "/" + plans.size() + " default plans; other plans explicitly refused");
    }
    public static void main(String[] args) { catalogue(); }
}
