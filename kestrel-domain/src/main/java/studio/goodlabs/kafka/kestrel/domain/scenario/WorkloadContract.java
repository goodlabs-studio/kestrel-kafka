// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.Objects;
import java.util.Optional;

/**
 * What a definition declares about the client workload that runs beside it (operation and evidence algebra, section 8, #525 S5).
 *
 * <p>It replaces a flag and an optional plan that had three legal states and one illegal one (no workload but a plan) with a union in
 * which the illegal state cannot be written.
 */
public sealed interface WorkloadContract {
    /** The definition declares no workload (faults, mutations and protocol assertions only). */
    record None() implements WorkloadContract {}

    /** A consumer-driven workload without a typed plan: barriers derive from the steps; assertions may read a workload report. */
    record Untyped() implements WorkloadContract {}

    /** A concrete finite typed operation plan: a managed executor, an operations binding or an external run may execute it. */
    record ActorPlan(ActorWorkload plan) implements WorkloadContract {
        public ActorPlan { Objects.requireNonNull(plan, "plan"); }
    }

    /** True when something other than KESTREL's own steps performs client operations. */
    default boolean declared() { return !(this instanceof None); }

    /** The typed plan, when there is one. */
    default Optional<ActorWorkload> actorPlan() { return this instanceof ActorPlan p ? Optional.of(p.plan()) : Optional.empty(); }
}
