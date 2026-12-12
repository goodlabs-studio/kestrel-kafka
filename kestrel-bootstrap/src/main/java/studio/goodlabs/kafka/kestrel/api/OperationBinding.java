// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ElapsedIntervals;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/**
 * The one contract by which an implementation performs the client operations of a typed actor plan while KESTREL runs the
 * experiment: the managed executor that ships with KESTREL and a consumer's own product code are both an {@code OperationBinding}.
 *
 * <p><b>Time is the engine's.</b> A bare {@code WaitInterval} is performed by the engine itself on the run's clock and is never invoked here; an
 * observation interval ({@code NoAcks}, a window) is invoked here and the engine measures the time between the invocation and the return, so a
 * binding that returns early is {@code Invalid} whatever it reports ({@link studio.goodlabs.kafka.kestrel.domain.scenario.ElapsedIntervals}).
 *
 * <p><b>Who owns what.</b> KESTREL owns the sequence: it invokes {@link Session#execute} once per declared operation, in the plan's
 * order, on a thread it owns; it stops at each checkpoint, runs the faults, witnesses and mutations between them and grants
 * the resume; it admits what the binding reports, judges the declared obligations on independent evidence and decides the verdict. The
 * binding owns only the operations (and the interventions) it declares: it performs each with its own clients against the published
 * endpoints and reports what it <em>actually observed</em>. It is never told the recipe, the next action or what is expected, and it
 * never decides a verdict.
 *
 * <p><b>Inputs, not expectations.</b> A binding supplied by a consumer ({@link Draft.Portable#operations}) is handed the
 * <em>inputs</em> of each operation ({@link studio.goodlabs.kafka.kestrel.domain.scenario.ActionInputs}) and never an expectation. A plan that
 * needs an operation with no inputs-only form is refused {@code Unsupported} at preflight. The managed executor is installed by the
 * operator of the facade or host, shares its trust domain and is still handed expectation-bearing actions it polls against until
 * every embedded expectation has left the action vocabulary (consolidation design slice S21); the engine judges its receipts
 * exactly as it judges a consumer's. {@link #open} receives the plan for the actors it must create: a binding must not read the
 * expectations of its actions from it (a remote binding is never given a plan).
 *
 * <p><b>Declare only what is honoured.</b> {@link #capabilities()} and {@link #unsupported} are pure and are asked before anything is
 * provisioned: an operation, intervention, barrier or runtime profile a binding does not declare ends the request {@code Unsupported}
 * at {@code PREFLIGHT}, naming it. A receipt the binding was required to give and did not, or a contradictory one, is never a pass:
 * a missing observation is {@code Invalid}, a contradicting one {@code Failed} on KESTREL's own witnesses.
 */
public interface OperationBinding {
    /** The client the operations use, declared before execution. A declaration, not proof of traffic. */
    ClientProfile clientProfile();

    /** What the binding declares it can honour. Pure. */
    Capabilities capabilities();

    /**
     * Pure preflight over the entire plan and target: no clients, network or backend creation. Return the reason a plan cannot be
     * performed by this binding on this target, or empty. The default admits exactly the plan whose every operation (a checkpoint and a bare wait
     * are the engine's, not operations) is of a kind {@link Capabilities#operations()} declares, naming the actions it does not.
     */
    default Optional<String> unsupported(PortableScenario definition, ExecutionTarget target) {
        var plan = definition.actorPlan();
        if (plan.isEmpty()) return Optional.of("a binding performs the operations of a typed actor plan");
        var declared = capabilities().operations();
        var missing = new ArrayList<String>();
        for (var planned : plan.get().actions()) {
            var action = planned.action();
            if (action instanceof ActorWorkload.Checkpoint || ElapsedIntervals.enginePerformed(action)) continue;
            if (declared.stream().noneMatch(kind -> kind.isInstance(action)))
                missing.add(planned.id().value() + " (" + action.getClass().getSimpleName() + ")");
        }
        return missing.isEmpty() ? Optional.empty()
                : Optional.of("the binding does not declare the operations of actions " + missing);
    }

    /**
     * Called once on the run-owned workload thread, after endpoint publication. Open failure must clean up any partially created
     * resources. A fresh session owns all of its clients.
     */
    Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) throws Exception;

    /**
     * What a binding declares. {@code operations} are the kinds of action it performs (consulted by the default {@link #unsupported});
     * {@code interventions} are the product actions it can perform at an intervention checkpoint, by the stable identity the consumer
     * binds a checkpoint to. A plan that awaits an external barrier is never bindable: no action of a plan signals a barrier, so a
     * binding could only signal it from knowledge of the recipe, which it must not have; such a plan runs on the external lane.
     */
    record Capabilities(Set<Class<? extends ActorWorkload.Action>> operations, Set<String> interventions) {
        /** No operation and no intervention: for a binding that overrides {@link OperationBinding#unsupported} entirely. */
        public static final Capabilities OPERATIONS_ONLY = new Capabilities(Set.of(), Set.of());

        public Capabilities {
            operations = Set.copyOf(operations);
            interventions = Set.copyOf(interventions);
        }

        /** A binding that performs these kinds of operation and nothing else. */
        @SafeVarargs
        public static Capabilities performing(Class<? extends ActorWorkload.Action>... kinds) {
            var declared = new java.util.HashSet<Class<? extends ActorWorkload.Action>>();
            for (var kind : kinds) declared.add(kind);
            return new Capabilities(declared, Set.of());
        }

        /** The same declaration, also able to perform these product interventions. */
        public Capabilities intervening(String... actions) {
            return new Capabilities(operations, Set.of(actions));
        }
    }

    /** One execution of a plan against one cluster. */
    interface Session extends AutoCloseable {
        /**
         * Performs one declared non-checkpoint operation, under the stable id the plan gave it; a receipt answers to that id. For a consumer's
         * binding {@code inputs} carries no expectation. A return means the operation has met its native execution contract, including actual
         * asynchronous submission for queue operations. Throw on unexpected failure; never turn cancellation or a local wait timeout into an
         * observed Kafka response.
         */
        void execute(ActionId id, ActorWorkload.Action inputs) throws Exception;

        /**
         * Performs the product intervention the consumer bound to the checkpoint, called at most once, on the run-owned thread, while the
         * workload is quiescent at the checkpoint and before the engine's steps there. Return the receipt of what was performed; a missing
         * or different receipt is {@code Invalid}, an exception {@code InfrastructureError}, and KESTREL never retries it. The receipt is a
         * claim, never proof of the product's effect: the effect is asserted on independent evidence.
         */
        default InterventionReceipt intervene(InterventionContext context) throws Exception {
            throw new UnsupportedOperationException("this binding declares no interventions");
        }

        /** Immutable actual typed client claims. Called only after all actions complete. */
        List<WorkloadObservations> reports();

        /** Bounded cleanup, including on interruption. Must not synthesize successful receipts. */
        @Override void close();
    }

    /** What the engine gives a binding for one run: stable identity, for product-side idempotency, and the run's clock. */
    interface BindingContext {
        /** Stable for the whole run, never reused: a product effect can be made idempotent on it. */
        String runId();

        /** The clock the run's own bounds are measured on. */
        Clock clock();
    }

    /**
     * The intervention the engine asks the session to perform.
     *
     * @param checkpoint the declared checkpoint the workload is quiescent at
     * @param choice what the consumer bound that checkpoint to ({@code EXTERNAL}: the product action's stable identity)
     * @param runId the run's stable identity
     * @param bound how long it may take: the time the run has left
     */
    record InterventionContext(String checkpoint, ActorBinding.Intervention choice, String runId, Duration bound) {}

    /** What the binding says it performed: it must equal the bound choice. A claim, not proof. */
    record InterventionReceipt(ActorBinding.Intervention choice) {}
}
