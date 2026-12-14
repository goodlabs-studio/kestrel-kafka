// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.TreeSet;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.OperationRequest;

/**
 * The operation kinds the native executor admits, derived and never listed: a kind is admitted when at least one registered
 * catalogue plan that {@link NativeActorSupport} admits (on a target with no backend-specific qualification restriction, and on kfake)
 * contains an action of that kind that an executor is handed (the engine's own kinds, the checkpoint and the bare wait, are excluded by
 * {@link ActorReportContract#admitsIncrementally}). The universe is the sealed {@link ActorWorkload.Action} permits. This is the admission side of three
 * separate statuses (preflight admitted, source verified, artifact qualified); it says only which kinds admission lets through, and
 * implies nothing about whether any of them is implemented or has ever run.
 */
final class AdmittedOperationKinds {
    private AdmittedOperationKinds() {}

    /** Every operation kind the model can express: the permitted subclasses of the sealed action interface. */
    static Set<Class<?>> universe() {
        return new LinkedHashSet<>(Arrays.asList(ActorWorkload.Action.class.getPermittedSubclasses()));
    }

    /** The kinds that some catalogue plan, admitted by {@link NativeActorSupport}, uses. */
    static Set<Class<?>> admitted() {
        var kinds = new LinkedHashSet<Class<?>>();
        for (var target : new ExecutionTarget[] {ExecutionTarget.of("kfake"), ExecutionTarget.of("kafka")}) {
            for (var entry : Catalogue.list()) {
                var plan = entry.actorWorkload();
                if (plan.isEmpty()) continue;
                if (NativeActorSupport.unsupported(OperationRequest.of(entry.definition()), target).isPresent()) continue;
                for (var action : plan.get().operations())
                    // The checkpoint and the bare wait are the engine's: no executor is handed them, so none can implement or verify them.
                    if (ActorReportContract.admitsIncrementally(action)) kinds.add(action.getClass());
            }
        }
        return kinds;
    }

    static Set<String> names(Set<Class<?>> kinds) {
        var names = new TreeSet<String>();
        for (var kind : kinds) names.add(kind.getSimpleName());
        return names;
    }
}
