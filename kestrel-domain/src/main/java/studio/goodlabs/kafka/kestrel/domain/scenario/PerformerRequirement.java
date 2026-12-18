// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupResponseOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * What the experiment needs of whoever performs its operations, derived by the engine from the definition and handed to a binding with the operations
 * (#525, S21; consolidation design 8.2): a typed capability, never what an operation must observe. A binding decides from these whether it can perform the plan
 * faithfully (a client that cannot enrol a transaction with the implicit protocol cannot perform a plan that needs it), and declines with a reason when it
 * cannot; it is never handed the definition, so what it is told cannot make an expectation true by being reported.
 *
 * <p>Each requirement names the situation the experiment creates for the performer (a fault it injects, a bound it waits within, a kind of failure it
 * provokes) and not the answer the experiment requires of any operation: the answers are the definition's own statements, judged by the engine on the
 * receipts the performer reports.
 */
public sealed interface PerformerRequirement {
    /** A sentence that says what the experiment needs, for a refusal that names it. */
    String describe();

    /** The experiment awaits barriers that the consumer's own process signals. */
    record ExternalBarriers(List<String> names) implements PerformerRequirement {
        public ExternalBarriers { names = List.copyOf(names); }
        @Override public String describe() { return "the experiment awaits external barriers " + names; }
    }

    /** The experiment injects this Kafka error into Fetch responses. */
    record FetchErrorFault(int error) implements PerformerRequirement {
        @Override public String describe() { return "the experiment injects Kafka error " + error + " into Fetch responses"; }
    }

    /** The experiment makes a broker unavailable while the performer produces, and needs a produce to fail within its observation bound. */
    record ProduceFailureDuringOutage() implements PerformerRequirement {
        @Override public String describe() { return "the experiment makes a broker unavailable and needs a produce to fail within seconds"; }
    }

    /** The experiment needs a produce to fail in the client's own callback, by the client's delivery bound, never answered by a broker. */
    record ClientDeliveryFailure() implements PerformerRequirement {
        @Override public String describe() { return "the experiment needs a produce to fail in the client's own callback"; }
    }

    /** The experiment waits for a group to empty within this bound. */
    record GroupExpiryWithin(Duration bound) implements PerformerRequirement {
        public GroupExpiryWithin { Objects.requireNonNull(bound); }
        @Override public String describe() { return "the experiment waits " + bound + " for a group to expire"; }
    }

    /** The experiment needs a member's own Heartbeat to be refused within a bounded window. */
    record RefusedHeartbeatWindow() implements PerformerRequirement {
        @Override public String describe() { return "the experiment needs a member's own Heartbeat to be refused within a bounded window"; }
    }

    /** The experiment needs a transaction to be enrolled implicitly (the transaction protocol of KIP-890) by the operation of this action. */
    record ImplicitTransactionEnrolment(ActionId action) implements PerformerRequirement {
        public ImplicitTransactionEnrolment { Objects.requireNonNull(action); }
        @Override public String describe() { return "the experiment needs the implicit transaction enrolment (KIP-890) that action " + action + " observes"; }
    }

    /**
     * The experiment needs an exchange that addresses the cluster's controller directly, bypassing the target the performer's own clients use (an administration exchange routed
     * {@code DIRECT_CONTROLLER}). The performer needs a socket to the controller, which is not one of the bootstrap addresses: the engine hands it the controller endpoint the
     * target presents ({@code BindingContext.controllerEndpoints()}, {@code BindingOpen.controller_bootstrap_servers}), and a target that presents none, or a performer that does not
     * declare the route, cannot perform the plan: it is refused at preflight, never run.
     */
    record ControllerEndpoint(ActionId action) implements PerformerRequirement {
        public ControllerEndpoint { Objects.requireNonNull(action); }
        @Override public String describe() { return "the experiment needs a direct socket to the controller for action " + action; }
    }

    /** The actions of a plan that address the controller directly, one requirement each, in the plan's order. */
    static List<ControllerEndpoint> controllerEndpoints(ActorWorkload plan) {
        var needs = new ArrayList<ControllerEndpoint>();
        for (var planned : plan.actions())
            if (planned.action() instanceof ActorWorkload.TopicAdmin admin && admin.route() == ActorWorkload.AdminRoute.DIRECT_CONTROLLER) needs.add(new ControllerEndpoint(planned.id()));
        return List.copyOf(needs);
    }

    /**
     * The requirements of a definition, in a stable order. Pure: reads only what the experiment asks of its performer (the faults and mutations it injects, the
     * bounds it waits within and the kinds of outcome it provokes), and states them as capabilities.
     */
    static List<PerformerRequirement> of(PortableScenario definition) {
        var found = new ArrayList<PerformerRequirement>();
        if (!definition.externalBarriers().isEmpty()) found.add(new ExternalBarriers(definition.externalBarriers().stream().sorted().toList()));
        boolean outage = false;
        for (var step : definition.scenario().steps()) {
            if (step instanceof Step.Inject inject && inject.rule().selector().api().equals(KnownKafkaIds.FETCH) && inject.rule().action() instanceof RuleAction.ReturnError e) {
                var requirement = new FetchErrorFault(e.error().value());
                if (!found.contains(requirement)) found.add(requirement);
            }
            if (step instanceof Step.Mutate m && m.mutation() instanceof ClusterMutation.SetBrokerAvailability b && b.availability() == BrokerAvailability.UNAVAILABLE) outage = true;
            if (step instanceof Step.AwaitGroupEmpty wait) found.add(new GroupExpiryWithin(wait.timeout()));
        }
        var answers = definition.scenario().assertions().stream().filter(ActionAnswerOracle.class::isInstance).map(ActionAnswerOracle.class::cast).flatMap(o -> o.answers().stream()).toList();
        for (var answer : answers) {
            if (answer instanceof ActionAnswerOracle.ProduceAttempt p && p.outcome() == ActionAnswerOracle.AttemptOutcome.FAILURE && outage && !found.contains(new ProduceFailureDuringOutage()))
                found.add(new ProduceFailureDuringOutage());
            if (answer instanceof ActionAnswerOracle.ProduceAttempt p && p.outcome() == ActionAnswerOracle.AttemptOutcome.CLIENT_FAILURE && !found.contains(new ClientDeliveryFailure()))
                found.add(new ClientDeliveryFailure());
            if (answer instanceof ActionAnswerOracle.FeatureLevel f && f.level() >= 2
                    && definition.actorPlan().flatMap(plan -> plan.find(f.action())).orElse(null) instanceof ActorWorkload.FinalizedFeature feature && feature.feature().equals("transaction.version"))
                found.add(new ImplicitTransactionEnrolment(f.action().id()));
        }
        definition.actorPlan().ifPresent(plan -> found.addAll(controllerEndpoints(plan)));
        for (var assertion : definition.scenario().assertions())
            if (assertion instanceof GroupResponseOracle g && g.apis().contains(12) && g.error() > 0 && !found.contains(new RefusedHeartbeatWindow())) found.add(new RefusedHeartbeatWindow());
        return List.copyOf(found);
    }
}
