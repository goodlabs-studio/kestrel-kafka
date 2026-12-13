// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionReferences;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.DepartedCommitOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.KeyedLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.MetadataTopologyOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeProducerIdentityOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionedOffsetOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.OverlappingInitOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ScopedTopicOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ShareCoordinatorOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.TopicIdFetchOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity;

/**
 * Bound, transport-independent experiment and its declared workload contract. No target or client implementation.
 *
 * <p>Declared observations must be judged (#455). A typed plan that declares a verdict-bearing data read or exact-wire response is
 * valid only if the definition states the assertion that judges it ({@link ActorReadAdmission#oracle}, {@link ActorWireAdmission#requireJudged}).
 * An exact-wire request holds no expectation of its response (#525, S21): the definition states one, and the plan is refused without it. The contract rejects a definition that omits one rather than deriving it: the definition digest then
 * always names the assertions that judge the run, and no derived-versus-explicit pair of definitions can differ in identity.
 * Catalogue construction states the assertions explicitly. Every Produce and SeedRecord is judged by a client operation assertion that states the outcome it requires (acknowledged or failed). Actions that remain completion ordinals (
 * Begin/End/AbandonTransaction, Metadata) claim no response and are scheduled to #526. The elapsed-time obligations (WaitInterval and the observation
 * intervals) are judged by the engine for every definition, because the engine measures them ({@link ElapsedIntervals}), so no definition can declare one that is not judged.
 */
public record PortableScenario(Scenario scenario, WorkloadContract workload, List<InsertionSlot> slots, Optional<Lineage> lineage) {
    /** A definition that declares no insertion slot and was not composed from another. */
    public PortableScenario(Scenario scenario, WorkloadContract workload) { this(scenario, workload, List.of(), Optional.empty()); }

    public PortableScenario {
        Objects.requireNonNull(scenario, "scenario");
        Objects.requireNonNull(workload, "workload");
        // The protocol versions the plan exchanges are the plan's, whatever the scenario it was composed from carried (#525, S20).
        scenario = scenario.withExactWire(workload.actorPlan().map(ExactWireVersions::of).orElse(List.of()));
        slots = List.copyOf(slots);
        Objects.requireNonNull(lineage, "lineage");
        var actorWorkload = workload.actorPlan();
        boolean externalWorkload = workload.declared();
        if (scenario.isResolved()) throw new IllegalArgumentException("submit all variants, not a resolved scenario");
        if (!scenario.cluster().endpoints().isDefault() || !scenario.cluster().security().equals(ClusterSecurity.NONE)) {
            throw new IllegalArgumentException("portable definitions cannot carry target endpoints or security");
        }
        if (scenario.assertions().isEmpty()) throw new IllegalArgumentException("a scenario with no assertions proves nothing");
        if (!externalWorkload && scenario.compatibility().client().declared()) throw new IllegalArgumentException("a client profile requires an external workload");
        if (actorWorkload.isPresent()) {
            if (!externalWorkload || scenario.hasVariants()) throw new IllegalArgumentException("actor workload v1 requires a concrete external scenario");
            validateActor(scenario, actorWorkload.orElseThrow());
        }
        for (Assertion assertion : scenario.assertions()) {
            if (actorWorkload.isEmpty() && needsActorContract(assertion))
                throw new IllegalArgumentException("'" + assertion.name() + "' requires a typed actor workload");
            if (assertion instanceof EvidenceAssertion evidence && evidence.requiresWorkload() && !externalWorkload)
                throw new IllegalArgumentException("'" + assertion.name() + "' reads a workload report but no workload is declared");
        }
        validateSlots(scenario, actorWorkload, slots);
    }

    /**
     * The insertion slots of a definition are a contract its author declares (consolidation design 5.5, algebra R10), and a contract that
     * contradicts the definition is refused: a slot is declared once per anchor, at an anchor that exists, and never covers a request
     * a fault selector of the definition matches (an API key, and the topic when the selector names one) nor time inside a plan that
     * measures a bounded window. This compares declared data; it is not an interference analyser, and a slot that passes is still only a
     * contract supported by fixtures, never a proof.
     */
    private static void validateSlots(Scenario scenario, Optional<ActorWorkload> plan, List<InsertionSlot> slots) {
        if (slots.isEmpty()) return;
        var anchors = new java.util.HashSet<InsertionSlot.Anchor>();
        var selectors = new java.util.ArrayList<studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector>();
        var all = new java.util.ArrayList<>(scenario.steps());
        scenario.variants().forEach(v -> all.addAll(v.steps()));
        for (var step : Steps.flatten(all)) {
            if (step instanceof Step.Inject inject) selectors.add(inject.rule().selector());
            if (step instanceof Step.PrepareObservation observation) selectors.add(observation.selector());
        }
        boolean window = plan.isPresent() && plan.get().operations().stream().anyMatch(a -> a instanceof ActorWorkload.NoAcks
                || a instanceof ActorWorkload.NoCommittedRecords || a instanceof ActorWorkload.ReadValuesWindow
                || a instanceof ActorWorkload.StartPollWindow || a instanceof ActorWorkload.JoinPollWindow);
        for (var slot : slots) {
            if (!anchors.add(slot.anchor())) throw new IllegalArgumentException("insertion slot " + slot.anchor() + " is declared twice");
            if (slot.anchor() instanceof InsertionSlot.ActionAnchor at) {
                if (plan.isEmpty() || plan.get().find(at.action()).isEmpty())
                    throw new IllegalArgumentException("insertion slot anchor '" + at.action() + "' is not an action of the plan");
            } else if (slot.anchor() instanceof InsertionSlot.CheckpointAnchor at) {
                var name = at.checkpoint().name();
                var lists = scenario.hasVariants() ? scenario.variants().stream().map(ScenarioVariant::steps).toList() : List.of(scenario.steps());
                for (var steps : lists) if (!Steps.workloadCheckpoints(steps).contains(name))
                    throw new IllegalArgumentException("insertion slot anchor checkpoint '" + name + "' is not a pause of the definition");
            }
            for (var selector : selectors) {
                if (slot.covers().intersects(selector.api().value(), selector.topic()))
                    throw new IllegalArgumentException("insertion slot " + slot.anchor() + " covers requests of API " + selector.api().value()
                            + " that a fault selector of this definition matches, so it cannot keep the experiment's execution contract");
            }
            if (slot.covers().time() && window)
                throw new IllegalArgumentException("insertion slot " + slot.anchor() + " covers time, and the plan measures a bounded window that time inside it would change");
        }
    }

    /** True when a client workload, typed or not, runs beside the definition. */
    public boolean hasWorkload() { return workload.declared(); }

    /** The typed plan, when the definition declares one. */
    public Optional<ActorWorkload> actorPlan() { return workload.actorPlan(); }

    /** External barriers are declared over every alternative, not inferred from the selected workload. */
    public java.util.Set<String> externalBarriers() {
        var names = new java.util.TreeSet<String>();
        var steps = new java.util.ArrayList<>(scenario.steps());
        scenario.variants().forEach(v -> steps.addAll(v.steps()));
        for (var step : Steps.flatten(steps)) if (step instanceof Step.AwaitSignal await) names.add(await.name());
        return java.util.Set.copyOf(names);
    }

    private static boolean needsActorContract(Assertion assertion) {
        return assertion instanceof ProtocolProbeOracle || assertion instanceof ScopedTopicOracle
                || assertion instanceof ShareCoordinatorOracle || assertion instanceof OverlappingInitOracle
                || assertion instanceof DepartedCommitOracle || assertion instanceof TopicIdFetchOracle
                || assertion instanceof KeyedLogOracle || assertion instanceof MetadataTopologyOracle
                || assertion instanceof NativeProducerIdentityOracle || assertion instanceof PartitionedOffsetOracle || assertion instanceof ActorReadOracle || assertion instanceof ActorWireOracle || assertion instanceof ClientOperationOracle
                || assertion instanceof ActionReferences;
    }

    private static void validateActor(Scenario scenario, ActorWorkload actorWorkload) {
        var assertions = scenario.assertions();
        if (!actorWorkload.checkpoints().equals(Steps.workloadCheckpoints(scenario.steps())))
            throw new IllegalArgumentException("actor workload checkpoints differ from scenario steps");
        for (var assertion : assertions) {
            if (!(assertion instanceof ActionReferences referring)) continue;
            for (var ref : referring.references())
                if (actorWorkload.find(ref).isEmpty()) throw new IllegalArgumentException("'" + assertion.name() + "' references action '" + ref + "', which the plan does not have");
            int previous = 0;
            for (var ref : referring.inPlanOrder()) {
                int at = actorWorkload.ordinal(ref.id());
                if (at <= previous) throw new IllegalArgumentException("'" + assertion.name() + "' needs action '" + ref + "' to come after the actions it is ordered after");
                previous = at;
            }
        }
        var indexed=actorWorkload.index();
        for(var entry:NamedLogReadAdmission.expected(indexed).entrySet()){
            var w=entry.getValue();
            var witnesses=Steps.flatten(scenario.steps()).stream().filter(s->s instanceof Step.Witness v && v.name().equals(entry.getKey())).map(s->(Step.Witness)s).toList();
            if(witnesses.size()!=1 || !(witnesses.get(0).request().query() instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.LogRead q) || !q.partition().equals(NamedLogReadAdmission.partition(actorWorkload.topic(),w)) || q.isolation()!=w.isolation())throw new IllegalArgumentException("named read has no matching log witness: "+entry.getKey());
        }
        actorWorkload.validateTopics(scenario.cluster().topics());
        actorWorkload.validateAgainst(scenario.steps(), actorWorkload.partitionCount(scenario.cluster().topics()));
        ActorWireAdmission.requireJudged(actorWorkload, assertions.stream().filter(ActorWireOracle.class::isInstance).map(ActorWireOracle.class::cast).toList());
        ActionAnswerAdmission.requireJudged(actorWorkload, assertions.stream().filter(ActionAnswerOracle.class::isInstance).map(ActionAnswerOracle.class::cast).toList());
        for(var assertion:assertions) if(assertion instanceof ActorReadOracle r &&!ActorReadAdmission.oracle(actorWorkload).equals(java.util.Optional.of(r)))throw new IllegalArgumentException("actor read assertion differs from the reads the plan declares");
        // The correspondence between what the plan declares and what is judged is part of the contract, not of catalogue construction (#455):
        // a declared exact-wire response or data read whose assertion is omitted would let the run pass without the observation.
        if (ActorReadAdmission.oracle(actorWorkload).isPresent() && assertions.stream().noneMatch(ActorReadOracle.class::isInstance))
            throw new IllegalArgumentException("the plan declares data reads but the definition has no actor read assertion judging them");
        // Admission checks what a client reported is attributable; the outcome each send must have had is a judgment the definition states (#455).
        ClientOperationAdmission.requireJudged(actorWorkload, assertions.stream().filter(ClientOperationOracle.class::isInstance).map(ClientOperationOracle.class::cast).toList());
        // A multi-partition offset request carries the per-partition answers it expects: it is judged by exactly one assertion that states them, and an
        // assertion that states others is refused. A definition that declares the request without judging it would let the run pass without the observation.
        for (var planned : actorWorkload.actions()) {
            var action = planned.action();
            if (!(action instanceof ActorWorkload.PartitionedOffsetCommit) && !(action instanceof ActorWorkload.PartitionedOffsetFetch)) continue;
            var actor = action instanceof ActorWorkload.PartitionedOffsetCommit c ? c.actor() : ((ActorWorkload.PartitionedOffsetFetch) action).actor();
            var partitions = action instanceof ActorWorkload.PartitionedOffsetCommit c ? c.partitions() : ((ActorWorkload.PartitionedOffsetFetch) action).partitions();
            var judges = assertions.stream().filter(PartitionedOffsetOracle.class::isInstance).map(PartitionedOffsetOracle.class::cast)
                    .filter(o -> o.action().id().equals(planned.id())).toList();
            if (judges.size() != 1) throw new IllegalArgumentException("the plan declares a partitioned offset request '" + planned.id() + "' but the definition has " + judges.size() + " assertions judging it, not one");
            var stated = judges.get(0).expected();
            boolean sameRequest = judges.get(0).actor().equals(actor) && stated.stream().map(studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult::partition).toList().equals(partitions);
            // a commit answers the offset it was asked to commit, whatever its error: the request and the statement of its answer must agree on it
            if (sameRequest && action instanceof ActorWorkload.PartitionedOffsetCommit c)
                for (int i = 0; i < stated.size(); i++) sameRequest &= stated.get(i).offset() == c.offsets().get(i).offset();
            if (!sameRequest)
                throw new IllegalArgumentException("the assertion judging partitioned offset request '" + planned.id() + "' states answers for other partitions or offsets than the request names");
        }
        for (var assertion : assertions)
            if (assertion instanceof PartitionedOffsetOracle o && !(actorWorkload.find(o.action()).orElse(null) instanceof ActorWorkload.PartitionedOffsetCommit)
                    && !(actorWorkload.find(o.action()).orElse(null) instanceof ActorWorkload.PartitionedOffsetFetch))
                throw new IllegalArgumentException("a partitioned offset assertion names an action that is not a partitioned offset request");
        for(var assertion:assertions) if(assertion instanceof ProtocolProbeOracle x){if(!(actorWorkload.find(x.action()).orElse(null) instanceof ActorWorkload.ProtocolProbePair pair)||!x.exchange().equals(pair.expectation()))throw new IllegalArgumentException("protocol probe oracle must reference exact paired action");}
        for(var assertion:assertions) if(assertion instanceof ScopedTopicOracle x){if(!(actorWorkload.find(x.action()).orElse(null) instanceof ActorWorkload.ScopedTopicExchange a)||!a.actor().equals(x.actor())||!a.values().keySet().equals(x.expected().keySet()))throw new IllegalArgumentException("scoped assertion requires matching typed exchange");}
        for(var assertion:assertions) if(assertion instanceof ShareCoordinatorOracle x){if(!(actorWorkload.find(x.action()).orElse(null) instanceof ActorWorkload.ShareCoordinatorLookup a)||!a.actor().equals(x.actor())||!a.key().equals(x.key()))throw new IllegalArgumentException("share assertion requires matching typed lookup");}
        for(var assertion:assertions) if(assertion instanceof OverlappingInitOracle x){
            var actions=actorWorkload;
            if(!(actions.find(x.oldInit()).orElse(null) instanceof ActorWorkload.AwaitTransactionInit old) || old.requireSuccess() || !old.actor().equals(x.oldActor()) || !(actions.find(x.newInit()).orElse(null) instanceof ActorWorkload.AwaitTransactionInit newer) || !newer.requireSuccess() || !newer.actor().equals(x.newActor()) || !(actions.find(x.probe()).orElse(null) instanceof ActorWorkload.ProbeSupersededTransaction probe) || !probe.actor().equals(x.oldActor()) || !probe.peerActor().equals(x.newActor()) || !actorWorkload.topic().equals(x.partition().topic()) || x.partition().partition()!=0 || actorWorkload.actors().stream().filter(a->a.id().equals(x.oldActor())||a.id().equals(x.newActor())).anyMatch(a->!a.transactionalId().equals(x.transactionalId())))throw new IllegalArgumentException("overlapping init assertion requires matching typed actor, tuple and probe actions");
        }
        for (var assertion : assertions) if (assertion instanceof DepartedCommitOracle d) {
            var actions = actorWorkload;
            if (!actorWorkload.topic().equals(d.partition().topic()) || d.partition().partition() != 0
                    || !offsetAction(actions, d.departed(), d.oldActor(), d.groupA(), ActorWorkload.OffsetMode.DEPART, null)
                    || !offsetAction(actions, d.fetchA(), d.freshActor(), d.groupA(), ActorWorkload.OffsetMode.FETCH, null)
                    || !offsetAction(actions, d.fetchB(), d.freshActor(), d.groupB(), ActorWorkload.OffsetMode.FETCH, null)
                    || !(actions.find(d.reject()).orElse(null) instanceof ActorWorkload.OffsetRequest rejected)
                    || !rejected.actor().equals(d.freshActor()) || !rejected.group().equals(d.groupB())
                    || rejected.mode() != ActorWorkload.OffsetMode.COMMIT
                    // what the fresh connection must be answered is the definition's statement of the answers, which must agree with the oracle's own
                    || !new ActionAnswerOracle.OffsetFetch(d.fetchA(), 0, d.committed()).equals(statedAnswer(assertions, d.fetchA()))
                    || !new ActionAnswerOracle.OffsetFetch(d.fetchB(), 0, -1L).equals(statedAnswer(assertions, d.fetchB()))
                    || !new ActionAnswerOracle.OffsetCommit(d.reject(), 22).equals(statedAnswer(assertions, d.reject()))) {
                throw new IllegalArgumentException("departed commit assertion requires matching typed offset actions");
            }
            var departure = (ActorWorkload.OffsetRequest) actions.resolve(d.departed());
            if (departure.start().isEmpty() || !offsetAction(actions, departure.start().get(), d.oldActor(), d.groupA(), ActorWorkload.OffsetMode.START_COMMIT, d.committed()))
                throw new IllegalArgumentException("departed commit assertion requires matching outstanding commit");
        }
        for(var assertion:assertions) if(assertion instanceof KeyedLogOracle k){
            if(!k.topic().equals(actorWorkload.topic()) || k.produces().stream().anyMatch(i->!(actorWorkload.find(i).orElse(null) instanceof ActorWorkload.ProduceKeyed a) || !a.actor().equals(k.actor())))throw new IllegalArgumentException("keyed log assertion requires matching Produce actions");
        }
        for(var assertion:assertions) if(assertion instanceof MetadataTopologyOracle m) {
            if(!(actorWorkload.find(m.action()).orElse(null) instanceof ActorWorkload.WireMetadata observation) || !observation.actor().equals(m.actor()) || !observation.topic().equals(m.topic()) || observation.version()<10 || !(statedAnswer(assertions,m.action()) instanceof ActionAnswerOracle.Metadata answered) || answered.topicError()!=0 || answered.partitions().isEmpty())throw new IllegalArgumentException("Metadata topology assertion has no matching successful identity-bearing action");
        }
        for(var assertion:assertions) if(assertion instanceof TopicIdFetchOracle f){
            if(!(actorWorkload.find(f.action()).orElse(null) instanceof ActorWorkload.WirePartitionRead a) || !f.actor().equals(a.actor()) || a.version()!=13 || !f.partition().topic().equals(actorWorkload.topic()) || f.partition().partition()!=a.partition())throw new IllegalArgumentException("topic-ID Fetch assertion requires matching exact action");
        }
        for(var assertion: assertions) if(assertion instanceof NativeProducerIdentityOracle n) {
            if(!(actorWorkload.find(n.action()).orElse(null) instanceof ActorWorkload.ObserveProducerIdentity observation) || !observation.actor().equals(n.actor()) || actorWorkload.actors().stream().noneMatch(a->a.id().equals(n.actor()) && a.transactionalId().equals(n.transactionalId()) && a.role()==ActorWorkload.Role.TRANSACTIONAL_PRODUCER))throw new IllegalArgumentException("native identity assertion has no matching producer observation action");
        }
    }

    /** The answer the definition states for {@code action}, or null when it states none. */
    private static ActionAnswerOracle.Answer statedAnswer(List<Assertion> assertions, ActionRef action) {
        return assertions.stream().filter(ActionAnswerOracle.class::isInstance).map(ActionAnswerOracle.class::cast).flatMap(o -> o.answers().stream())
                .filter(a -> a.action().equals(action)).findFirst().orElse(null);
    }

    private static boolean offsetAction(ActorWorkload plan, ActionRef ref, String actor,
            String group, ActorWorkload.OffsetMode mode, Long offset) {
        return plan.find(ref).orElse(null) instanceof ActorWorkload.OffsetRequest request
                && request.actor().equals(actor) && request.group().equals(group) && request.mode() == mode
                && (offset == null ? request.offset().isEmpty()
                        : request.offset().isPresent() && request.offset().getAsLong() == offset);
    }

    /** Apply target settings without mutating the definition; validate genuine security prerequisites. */
    public Scenario bindTarget(ClusterSpecification cluster) {
        if (!scenario.cluster().withEndpoints(cluster.endpoints()).withSecurity(cluster.security()).equals(cluster))
            throw new IllegalArgumentException("target may change endpoints and security, not logical topology");
        validateTarget(scenario, cluster);
        return scenario.withCluster(cluster);
    }

    /** Required even for native executions: authorization errors must be backed by a real limited principal. */
    public static void validateTarget(Scenario scenario, ClusterSpecification cluster) {
        if (scenario.assertions().stream().anyMatch(a -> a instanceof ScopedTopicOracle x && x.expected().containsValue(29))) {
            var sasl = cluster.security().sasl().orElseThrow(() -> new IllegalArgumentException("scoped authorization requires a real SASL target"));
            if (!sasl.authorisation() || sasl.users().stream().noneMatch(u -> !u.superuser() && !u.acls().isEmpty()))
                throw new IllegalArgumentException("scoped authorization requires enabled ACLs and a limited principal");
        }
    }
}
