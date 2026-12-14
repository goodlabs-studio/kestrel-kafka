// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.domain.scenario.WorkloadContract;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;

/**
 * The remote vocabulary required by a concrete semantic definition. This is deliberately a
 * host-side projection, not a backend capability list and not a second execution model.
 * Catalogue discovery, instantiation, validation and run admission all use this projection.
 * Requirements cover all variants and all composite branches, not just one selected execution.
 */
public final class ScenarioFeatureRequirements {
    private ScenarioFeatureRequirements() {}

    /** The workload a definition declares is carried as the {@code WorkloadContract} union (every definition). */
    public static final String WORKLOAD_CONTRACT = "scenario.workload-contract.v1";
    /** A typed plan's actions have stable ids and every reference to one is an {@code ActionRef} (every typed plan). */
    public static final String ACTION_IDS = "scenario.action-ids.v1";
    /** A definition that states requirements of the Kafka target. */
    public static final String STATED_REQUIREMENTS = "scenario.stated-requirements.v1";
    /** Executing a plan by an installed provider (the managed lane). */
    public static final String MANAGED_EXECUTION = "scenario.managed-execution.v1";
    /** Executing a plan by the consumer's own registered operations, invoked by the host over a binding session (the remote operation binding). */
    public static final String BINDING_SESSION = "scenario.binding-session.v1";
    /** Typed control-lane reports and the actor binding. */
    public static final String ACTOR_REPORT = "scenario.actor-report.v1";
    /** The data reads a typed plan declares. */
    public static final String ACTOR_READ = "scenario.actor-read.v1";
    /** What a client actually did for the operations that send records (Produce, SeedRecord, and the AwaitAcks that drains queued sends) a typed plan declares. */
    public static final String CLIENT_OPERATION_RECEIPTS = "scenario.client-operation-receipts.v1";
    /** What a client actually did for the operations that begin, end or abandon a transaction (BeginTransaction, EndTransaction, AbandonTransaction) a typed plan declares. */
    public static final String TRANSACTION_RECEIPTS = "scenario.transaction-receipts.v1";
    /** The definition judges a coordinator placement or movement, a closed transaction or the members of a group as a generic state invariant (#525, S18): a host without it cannot read the invariant. */
    public static final String STATE_INVARIANTS = "scenario.state-invariants.v1";
    /** The definition names a topic other than its primary one in an action that addresses data (#525, S17): a host without it would send to the wrong topic. */
    public static final String TOPIC_ADDRESSING = "scenario.topic-addressing.v1";
    /**
     * The plan exchanges an API version on the wire (#525, S20): the host judges that the target supports each such version at preflight
     * (the run ends inapplicable before anything is provisioned where the target states its versions, unsupported when the started session
     * states it does not support one), and never exchanges another version in its place. A host without it would hold the action to the
     * version range of its own codec instead.
     */
    public static final String EXACT_WIRE_VERSIONS = "scenario.exact-wire-versions.v1";
    /** The exact-wire responses a typed plan declares. */
    public static final String ACTOR_WIRE_RESPONSE = "scenario.actor-wire-response.v1";
    /** What a definition requires of the answer to its client operations that have one (#525, S21): stated once, in an assertion, never in the request. */
    public static final String ACTION_ANSWERS = "scenario.action-answers.v1";

    private record Definition(Scenario scenario, Optional<ActorWorkload> actorWorkload, List<List<Step>> branches, List<Step> steps) {
        Definition(Scenario scenario, Optional<ActorWorkload> actorWorkload) {
            this(scenario, actorWorkload, branchesOf(scenario), branchesOf(scenario).stream().flatMap(b -> Steps.flatten(b).stream()).toList());
        }
        private static List<List<Step>> branchesOf(Scenario scenario) {
            var branches = new ArrayList<List<Step>>();
            branches.add(scenario.steps());
            scenario.variants().forEach(v -> branches.add(v.steps()));
            return List.copyOf(branches);
        }
    }

    /** A definition that declares insertion slots, and a composition that inserts actions under them (#525 S6). */
    public static final String INSERTION_SLOTS = "scenario.insertion-slots.v2";
    /** A request that derives a definition with extra cluster topics: a changed topology is a changed experiment (#525 S23b). */
    public static final String DERIVATION_TOPICS = "scenario.derivation-topics.v1";
    /** A definition that records the lineage it was composed or derived with, and a request to derive one (#525 S6). */
    public static final String DERIVATION = "scenario.derivation.v1";

    /** The remote features a portable definition needs, sorted: those of its scenario and workload, and of its composition data. */
    public static List<String> of(PortableScenario definition) {
        var features = new TreeSet<>(of(definition.scenario(), definition.workload()));
        if (!definition.slots().isEmpty()) features.add(INSERTION_SLOTS);
        if (definition.lineage().isPresent()) features.add(DERIVATION);
        return List.copyOf(features);
    }

    /** The remote features a scenario and its declared workload need, sorted. */
    public static List<String> of(Scenario scenario, WorkloadContract workload) {
        var actorWorkload = workload.actorPlan();
        var d = new Definition(scenario, actorWorkload);
        var features = new TreeSet<String>();
        // Every definition carries its workload as the union, and every typed plan identifies and references its actions by the
        // ActionRef message, so a host without these refuses the definition before any change instead of misreading a field.
        features.add(WORKLOAD_CONTRACT);
        if (actorWorkload.isPresent()) { features.add("scenario.actor-workload.v1"); features.add(ACTION_IDS); }
        if (!scenario.requirements().isEmpty()) features.add(STATED_REQUIREMENTS);
        if (actorWorkload.map(w -> !studio.goodlabs.kafka.kestrel.domain.scenario.ExactWireVersions.of(w).isEmpty()).orElse(false)) features.add(EXACT_WIRE_VERSIONS);
        if (actorWorkload.map(w -> w.operations().stream().anyMatch(x -> studio.goodlabs.kafka.kestrel.domain.scenario.ActorReadAdmission.kind(x) != null)).orElse(false)) features.add(ACTOR_READ);
        if (actorWorkload.map(w -> w.operations().stream().anyMatch(x -> studio.goodlabs.kafka.kestrel.domain.scenario.ActorWireAdmission.kind(x) != null)).orElse(false)) features.add(ACTOR_WIRE_RESPONSE);
        if (scenario.assertions().stream().anyMatch(studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.class::isInstance)) features.add(ACTION_ANSWERS);
        if (actorWorkload.map(w -> w.operations().stream().anyMatch(x -> x instanceof ActorWorkload.Produce || x instanceof ActorWorkload.AwaitAcks || x instanceof ActorWorkload.SeedRecord)).orElse(false)
                || scenario.assertions().stream().anyMatch(studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.class::isInstance)) features.add(CLIENT_OPERATION_RECEIPTS);
        if (actorWorkload.map(studio.goodlabs.kafka.kestrel.domain.scenario.ClientOperationAdmission::movesTransaction).orElse(false)) features.add(TRANSACTION_RECEIPTS);
        if (actorWorkload.map(ActorWorkload::addressesNamedTopics).orElse(false)) features.add(TOPIC_ADDRESSING);
        if (scenario.assertions().stream().anyMatch(a -> a instanceof StateInvariantOracle state && state.invariants().stream().anyMatch(ScenarioFeatureRequirements::isStateInvariantKind))) features.add(STATE_INVARIANTS);
        if(actorWorkload.map(w->w.operations().stream().anyMatch(a->studio.goodlabs.kafka.kestrel.domain.scenario.ControlLaneAdmission.supports(a) || a instanceof ActorWorkload.ProduceAttempt || a instanceof ActorWorkload.ReadValuesWindow r && !r.logWitness().isEmpty() || a instanceof ActorWorkload.WirePartitionRead r && (r.version()==13 || r.version()==16))).orElse(false))features.add(ACTOR_REPORT);
        if (requiresProtocolProbe(d)) features.add("scenario.protocol-probe-pair.v1");
        if (requiresScopedTopic(d)) features.add("scenario.scoped-topic-exchange.v1");
        if (requiresShareCoordinator(d)) features.addAll(List.of("scenario.share-coordinator.v1","witness.query.share-coordinator.v1"));
        if (requiresOverlappingInit(d)) features.addAll(List.of("scenario.overlapping-init.v1","witness.query.transaction-state.v1"));
        if (requiresDeparture(d)) features.addAll(List.of("scenario.offset-departure.v1","fault.hold.retain.v1"));
        if (requiresIncarnation(d)) features.add("scenario.topic-incarnation.v1");
        if (requiresOutstanding(d)) features.add("scenario.outstanding-request.v1");
        if (requiresControllerExchange(d)) features.add("scenario.controller-exchange.v1");
        if (requiresExternalNative(d)) features.add("scenario.external-native-client.v1");
        if (requiresMetadataPipeline(d)) features.add("scenario.metadata-pipeline.v1");
        if (requiresNativeKeyed(d)) features.add("scenario.native-keyed-routing.v1");
        if (requiresBrokerLifecycle(d)) features.add("scenario.broker-lifecycle.v1");
        if (requiresWireAcks(d)) features.add("scenario.wire-acknowledgments.v1");
        if (requiresResolution(d)) features.add("scenario.transaction-resolution.v1");
        if (requiresAbandonedPoll(d)) features.add("scenario.abandoned-poll.v1");
        if (requiresThrottle(d)) features.add("scenario.throttle-exchange.v1");
        if (requiresBatchProduce(d)) features.add("scenario.wire-batch-produce.v1");
        if (requiresConnectionRejection(d)) features.add("scenario.outage-recovery.v1");
        if (requiresClientRecovery(d)) features.add("scenario.native-client-recovery.v1");
        if (requiresGroupIsolation(d)) features.add("scenario.native-group-isolation.v1");
        if (requiresLeaderEpochHistory(d)) features.add("scenario.leader-epoch-history.v1");
        if (requiresMultiTopicSubscription(d)) features.add("scenario.multi-topic-subscription.v1");
        if (requiresFetchContinuity(d)) features.add("scenario.fetch-session-continuity.v1");
        if (requiresTopicLifecycle(d)) features.add("scenario.topic-lifecycle.v1");
        if (requiresAdminExchange(d)) features.add("scenario.admin-exchange.v1");
        if (requiresFaultWindow(d)) features.add("scenario.assert.fault-window.v1");
        if (requiresTransactionPlacement(d)) features.add("scenario.transaction-coordinator-placement.v1");
        if (requiresBatchOffsetFetch(d)) features.add("scenario.batch-offset-fetch.v1");
        if (requiresPartitionedOffsets(d)) features.add("scenario.partitioned-offsets.v1");
        if (requiresGroupBinding(d)) features.add("scenario.group-coordinator-binding.v1");
        if (requiresCoordinatorDiscovery(d)) features.add("scenario.coordinator-discovery.v1");
        if (requiresTransactionCoordinator(d)) features.add("scenario.transaction-coordinator.v1");
        if (requiresMultiTopicReadback(d)) features.add("scenario.multi-topic-readback.v1");
        if (requiresTransactionRecovery(d)) features.add("scenario.transaction-recovery.v1");
        if (requiresTransactionExpiry(d)) features.add("scenario.transaction-expiry.v1");
        if (requiresTransactionalOffset(d)) features.add("scenario.transactional-offset-stability.v1");
        if (requiresNativeIdentity(d)) features.add("scenario.native-producer-identity.v1");
        if (requiresFetchWindows(d)) features.add("scenario.fetch-session-windows.v1");
        if (requiresFetchLeaderTransition(d)) features.add("scenario.fetch-leader-transition.v1");
        if (requiresFetchSession(d)) features.add("scenario.fetch-session-evidence.v1");
        if (d.actorWorkload().map(w->w.requiresTransactionActors() || w.operations().stream().anyMatch(a->a instanceof ActorWorkload.BeginTransaction || a instanceof ActorWorkload.EndTransaction)).orElse(false) || d.scenario().assertions().stream().anyMatch(TransactionRequestOracle.class::isInstance)) features.add("scenario.transaction-actors.v1");
        if (requiresProtocolActors(d)) features.add("scenario.protocol-actors.v1");
        if (requiresOutcomes(d)) features.add("scenario.producer-outcomes.v1");
        if (requiresGroupWire(d)) features.add("scenario.classic-group-wire.v1");
        if (d.actorWorkload().map(p->p.requiresClassicTransactionWire()).orElse(false)) features.add("scenario.classic-transaction-wire.v1");
        if (requiresTransactionProtocol(d)) features.add("scenario.transaction-protocol.v1");
        if (requiresPartitionRecovery(d)) features.add("scenario.partition-recovery.v1");
        if (requiresExternalIntervention(d)) features.add("scenario.external-intervention.v1");
        if (requiresLiveCheckpoint(d)) features.add("scenario.live-checkpoint.v1");
        if (d.actorWorkload().map(ActorWorkload::requiresDirectConsumer).orElse(false)) features.add("scenario.direct-consumer.v1");
        if (d.actorWorkload().map(ActorWorkload::requiresWireIdentity).orElse(false)) features.add("scenario.wire-identity.v1");
        if (requiresCountWindow(d)) features.add("scenario.assert.count-window.v1");
        if (requiresSeverance(d)) features.add("scenario.sever-held-response.v1");
        if (d.actorWorkload().map(ActorWorkload::requiresNativeAdmin).orElse(false) || d.scenario().assertions().stream().anyMatch(a->a instanceof StateInvariantOracle s && s.invariants().stream().anyMatch(StateInvariant.TopicLayout.class::isInstance))) features.add("scenario.native-admin.v1");
        if (requiresClosedCount(d)) features.add("scenario.assert.closed-count-window.v1");
        if (requiresCompaction(d)) features.add("cluster.mutation.compact-logs.v1");
        if (d.actorWorkload().map(ActorWorkload::requiresKeyedRecords).orElse(false)) features.add("scenario.keyed-actor-records.v1");
        if (d.actorWorkload().map(ActorWorkload::requiresConsumerOffsets).orElse(false)) features.add("scenario.native-consumer-offsets.v1");
        if (requiresNamedTopicCount(d)) features.add("scenario.assert.named-topic-count.v1");
        if (requiresPartitionCount(d)) features.add("scenario.assert.partition-count.v1");
        if (requiresCountRange(d)) features.add("scenario.assert.count-range.v1");
        if (requiresResponseErrorCount(d)) features.add("scenario.assert.response-error-count.v1");
        if (requiresNativeProducer(d)) features.add("scenario.native-producer.v1");
        if (requiresNativeConsumer(d)) features.add("scenario.native-consumer.v1");
        if (d.actorWorkload().map(w->w.requiresManualGroup() || w.operations().stream().anyMatch(a->a instanceof ActorWorkload.OpenGroupConsumer || a instanceof ActorWorkload.CommitRecord)).orElse(false) || stated(d,ActionAnswerOracle.Polled.class).anyMatch(p->p.delivery() instanceof ActionAnswerOracle.Prefix)) features.add("scenario.manual-group-consumer.v1");
        if (d.actorWorkload().map(ActorWorkload::requiresProduceRecoveryProfile).orElse(false)) features.add("scenario.produce-recovery-profile.v1");
        if (requiresTopicIdFetch(d)) features.add("scenario.wire-topic-id-fetch.v1");
        if (requiresResponseWindow(d)) features.add("scenario.assert.partition-response-window.v1");
        if (requiresGroupResponseWindow(d)) features.add("scenario.assert.group-partition-response-window.v1");
        if (requiresGroupRecovery(d)) features.add("scenario.assert.group-recovery.v1");
        if (requiresConnectionCount(d)) features.add("scenario.assert.connection-count.v1");
        if (requiresFetchReady(d)) features.add("scenario.direct-fetch-ready.v1");
        if (requiresWireMetadata(d)) features.add("scenario.wire-metadata.v1");
        if (requiresDisarm(d)) features.add("scenario.disarm-fault.v1");
        if (requiresAnswerHold(d)) features.add("fault.hold.answer-error.v1");
        return List.copyOf(features);
    }

    /** The features of {@code required} that {@code declared} does not list. */
    public static List<String> missing(List<String> required, List<String> declared) {
        return required.stream().filter(feature -> !declared.contains(feature)).toList();
    }

    private static boolean requiresProtocolProbe(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.ProtocolProbePair.class::isInstance)).orElse(false) || e.scenario().assertions().stream().anyMatch(ProtocolProbeOracle.class::isInstance);}
    private static boolean requiresScopedTopic(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.ScopedTopicExchange.class::isInstance)).orElse(false)||e.scenario().assertions().stream().anyMatch(ScopedTopicOracle.class::isInstance);}
    private static boolean requiresShareCoordinator(Definition e){return e.actorWorkload().map(ActorWorkload::requiresShareCoordinator).orElse(false)||e.scenario().assertions().stream().anyMatch(ShareCoordinatorOracle.class::isInstance) || e.steps().stream().anyMatch(s->s instanceof Step.PlaceGroupAwayFromShare || s instanceof Step.Witness w && w.request().query() instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.Topology t && !t.shareKeys().isEmpty());}
    private static boolean requiresOverlappingInit(Definition e){return e.actorWorkload().map(ActorWorkload::requiresOverlappingInit).orElse(false)||e.scenario().assertions().stream().anyMatch(OverlappingInitOracle.class::isInstance);}
    private static boolean requiresDeparture(Definition e){return e.actorWorkload().map(ActorWorkload::requiresOffsetDeparture).orElse(false) || e.scenario().assertions().stream().anyMatch(DepartedCommitOracle.class::isInstance) || e.steps().stream().anyMatch(s->s instanceof Step.ReleaseHold r && r.peerCloseTimeout().isPresent());}
    /** The answers of one kind that the definition states: what the experiment requires of the observations of the plan's operations (#525, S21). */
    private static <T extends ActionAnswerOracle.Answer> java.util.stream.Stream<T> stated(Definition e,Class<T> kind){
        return e.scenario().assertions().stream().filter(ActionAnswerOracle.class::isInstance).map(ActionAnswerOracle.class::cast).flatMap(o->o.answers().stream()).filter(kind::isInstance).map(kind::cast);
    }
    /** The poll statements of the plan's PollRecords actions (as opposed to its native polls). */
    private static java.util.stream.Stream<ActionAnswerOracle.Polled> polledRecords(Definition e){
        return stated(e,ActionAnswerOracle.Polled.class).filter(p->e.actorWorkload().flatMap(w->w.find(p.action())).orElse(null) instanceof ActorWorkload.PollRecords);
    }
    private static boolean requiresIncarnation(Definition e){return e.actorWorkload().map(ActorWorkload::requiresTopicIncarnation).orElse(false) || stated(e,ActionAnswerOracle.Polled.class).anyMatch(p->p.delivery() instanceof ActionAnswerOracle.Positions) || e.scenario().assertions().stream().anyMatch(TopicIdFetchOracle.class::isInstance);}
    private static boolean requiresOutstanding(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.MemberRequest || a instanceof ActorWorkload.AwaitMemberRequest || a instanceof ActorWorkload.OpenRawProducer || a instanceof ActorWorkload.StartRawProduce || a instanceof ActorWorkload.AwaitRawProduce || a instanceof ActorWorkload.CheckRawConnection)).orElse(false)||e.scenario().assertions().stream().anyMatch(a->a instanceof MemberRequestOracle || a instanceof HeldMemberResponseOracle || a instanceof RawDisconnectOracle);}
    private static boolean requiresControllerExchange(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.ControllerExchange.class::isInstance)).orElse(false)||e.scenario().assertions().stream().anyMatch(ControllerCreateOracle.class::isInstance);}
    private static boolean requiresExternalNative(Definition e){return e.scenario().assertions().stream().anyMatch(NegotiatedVersionsOracle.class::isInstance) || e.steps().stream().anyMatch(Step.AwaitPartitionProgress.class::isInstance) || e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.ExternalOpen || a instanceof ActorWorkload.ExternalSend || a instanceof ActorWorkload.ExternalFinish || a instanceof ActorWorkload.ProbeApiVersions)).orElse(false);}
    private static boolean requiresMetadataPipeline(Definition e){return e.scenario().assertions().stream().anyMatch(MetadataPipelineOracle.class::isInstance) || e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.MetadataPipeline.class::isInstance)).orElse(false);}
    private static boolean requiresWireAcks(Definition e){return e.scenario().assertions().stream().anyMatch(WireAcksOracle.class::isInstance) || e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.WireAcksProduce.class::isInstance)).orElse(false);}
    private static boolean requiresResolution(Definition e){return e.scenario().assertions().stream().anyMatch(a->a instanceof TransactionResolutionOracle || a instanceof GroupMoveTriggerOracle) || e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.ResolveTransaction || a instanceof ActorWorkload.SettleTransaction || a instanceof ActorWorkload.RecoverTransaction)).orElse(false);}
    private static boolean requiresBrokerLifecycle(Definition e){return e.scenario().assertions().stream().anyMatch(BrokerLifecycleOracle.class::isInstance) || e.actorWorkload().map(w->w.actors().stream().anyMatch(a->a.metadataMaxAgeMillis()!=0) || w.operations().stream().anyMatch(a->a instanceof ActorWorkload.OpenDirectConsumer c && c.metadataMaxAgeMillis()!=0)).orElse(false);}
    private static boolean requiresNativeKeyed(Definition e){return e.scenario().assertions().stream().anyMatch(KeyedLogOracle.class::isInstance) || e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.OpenGroupConsumer g && (g.metadataMinAgeMillis()!=0 || g.metadataMaxAgeMillis()!=0) || a instanceof ActorWorkload.OpenKeyedProducer || a instanceof ActorWorkload.ProduceKeyed || a instanceof ActorWorkload.PollProduced)).orElse(false);}
    private static boolean requiresAbandonedPoll(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.OpenAbandonablePoll || a instanceof ActorWorkload.ResetAbandonablePoll)).orElse(false);}
    private static boolean requiresThrottle(Definition e){return e.scenario().assertions().stream().anyMatch(AppliedResponseOracle.class::isInstance) || e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.WireThrottleProbe || a instanceof ActorWorkload.NativeTimedProduce)).orElse(false);}
    private static boolean requiresBatchProduce(Definition e){return e.scenario().assertions().stream().anyMatch(BatchProduceOracle.class::isInstance) || e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.WireBatchProduce || a instanceof ActorWorkload.WireConnect c && !c.routeTopic().isEmpty())).orElse(false);}
    private static boolean requiresConnectionRejection(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.WireMetadata m && m.retryFreshTransport())).orElse(false) || e.steps().stream().anyMatch(Step.AwaitConnectionRejection.class::isInstance) || e.scenario().assertions().stream().anyMatch(ConnectionRejectionOracle.class::isInstance);}
    private static boolean requiresClientRecovery(Definition e){return e.actorWorkload().map(w->w.actors().stream().anyMatch(a->a.idempotentDeliveryMillis()!=0 || a.retryFirstReadEof()) || w.operations().stream().anyMatch(a->a instanceof ActorWorkload.OpenDirectConsumer o && o.metadataMinAgeMillis()!=0)).orElse(false) || polledRecords(e).anyMatch(p->p.errors()!=ActionAnswerOracle.PollErrors.STRICT) || e.steps().stream().anyMatch(s->s instanceof Step.AwaitFaultMatched || s instanceof Step.Inject i && i.liveBrokerFetchPatch()) || e.scenario().assertions().stream().anyMatch(a->a instanceof FaultResultOracle || a instanceof ProducerReinitializationOracle x && x.cold());}
    private static boolean requiresGroupIsolation(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.CheckConsumerErrors.class::isInstance)).orElse(false) || e.steps().stream().anyMatch(Step.AwaitGroupEmpty.class::isInstance) || e.scenario().assertions().stream().anyMatch(a->a instanceof GroupResponseOracle || a instanceof GroupOutageOracle);}
    private static boolean requiresLeaderEpochHistory(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.CaptureLeaderEpoch || a instanceof ActorWorkload.EpochEndOffset)).orElse(false) || e.scenario().assertions().stream().anyMatch(LeaderEpochHistoryOracle.class::isInstance);}
    private static boolean requiresMultiTopicSubscription(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.OpenSubscription || a instanceof ActorWorkload.PollTopicRecords)).orElse(false);}
    private static boolean requiresFetchContinuity(Definition e){return e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.SetFetchPaused.class::isInstance)).orElse(false) || e.scenario().assertions().stream().anyMatch(a->a instanceof FetchForgottenOracle || a instanceof FetchSessionMoveOracle) || e.steps().stream().anyMatch(s->s instanceof Step.AwaitIncrementalFetch f && (f.minimumForgotten()!=0 || f.afterWitness().isPresent()));}
    private static boolean requiresTopicLifecycle(Definition e){return e.actorWorkload().map(ActorWorkload::requiresTopicLifecycle).orElse(false)
            || stated(e,ActionAnswerOracle.Polled.class).anyMatch(p->p.delivery() instanceof ActionAnswerOracle.UnorderedValues || p.delivery() instanceof ActionAnswerOracle.Empty) || e.scenario().assertions().stream().anyMatch(a->a instanceof MetadataTopologyOracle || a instanceof RequestApiAllowlistOracle || a instanceof LogValuesOracle l && l.unorderedRequired());}
    private static boolean requiresAdminExchange(Definition e){return e.actorWorkload().map(w->w.requiresAdminExchange() || w.operations().stream().anyMatch(a->a instanceof ActorWorkload.TopicAdmin t && t.version().isPresent())).orElse(false);}
    private static boolean requiresFaultWindow(Definition e){return e.scenario().assertions().stream().anyMatch(FaultApplicationWindowOracle.class::isInstance);}
    private static boolean requiresCompaction(Definition e) {return e.steps().stream().anyMatch(s->s instanceof Step.Mutate m && m.mutation() instanceof ClusterMutation.CompactLogs);}
    private static boolean requiresFetchReady(Definition e) {return e.actorWorkload().map(p->p.operations().stream().anyMatch(ActorWorkload.AwaitDirectFetch.class::isInstance)).orElse(false);}
    private static boolean requiresTransactionalOffset(Definition e){return e.actorWorkload().map(p->p.operations().stream().anyMatch(a->a instanceof ActorWorkload.StageTransactionalOffset || a instanceof ActorWorkload.StableOffsetFetch || a instanceof ActorWorkload.TransactionExchange t && (t.version().isPresent() || t.transactionTimeoutMillis().isPresent()))).orElse(false);}
    private static boolean requiresNativeIdentity(Definition e) {return e.scenario().assertions().stream().anyMatch(NativeProducerIdentityOracle.class::isInstance) || e.actorWorkload().map(p->(p.operations().stream().anyMatch(ActorWorkload.ObserveProducerIdentity.class::isInstance) || p.actors().stream().anyMatch(a->a.role()==ActorWorkload.Role.TRANSACTIONAL_PRODUCER && a.maxInflight()!=0))).orElse(false);}
    private static boolean requiresFetchWindows(Definition e) {return e.scenario().assertions().stream().anyMatch(FetchSessionWindowsOracle.class::isInstance) || e.steps().stream().anyMatch(s->s instanceof Step.AwaitIncrementalFetch f && f.minimumConnections()>1);}
    private static boolean requiresTransactionExpiry(Definition e) { return e.actorWorkload().map(w->w.actors().stream().anyMatch(a->a.transactionTimeoutMillis()!=0)).orElse(false) || e.steps().stream().anyMatch(Step.AwaitTransactionExpiry.class::isInstance); }
    private static boolean requiresFetchLeaderTransition(Definition e) {return e.scenario().assertions().stream().anyMatch(FetchLeaderTransitionOracle.class::isInstance) || e.branches().stream().anyMatch(Steps::hasLiveBrokerFetchHold) || e.steps().stream().anyMatch(s->s instanceof Step.AwaitHold h && h.responseWithheldTimeout().isPresent());}
    private static boolean requiresFetchSession(Definition e) {return e.scenario().assertions().stream().anyMatch(FetchSessionOracle.class::isInstance) || e.branches().stream().anyMatch(Steps::hasLivePendingFetch) || e.steps().stream().anyMatch(s->s instanceof Step.AwaitIncrementalFetch);}
    private static boolean requiresWireMetadata(Definition e) {return e.actorWorkload().map(p->p.operations().stream().anyMatch(ActorWorkload.WireMetadata.class::isInstance)).orElse(false);}
    private static boolean requiresAnswerHold(Definition e) {return e.steps().stream().anyMatch(s->s instanceof Step.Inject i && i.rule().action() instanceof RuleAction.HoldRequest h && h.answerOnRelease().isPresent());}
    private static boolean requiresDisarm(Definition e) {return e.steps().stream().anyMatch(Step.DisarmFault.class::isInstance);}
    /** The invariant kinds that state a coordinator, a closed transaction or group members (#525, S18). */
    private static boolean isStateInvariantKind(StateInvariant invariant) {
        return invariant instanceof StateInvariant.CoordinatorIs || invariant instanceof StateInvariant.CoordinatorChanged
                || invariant instanceof StateInvariant.TransactionResolved || invariant instanceof StateInvariant.GroupMembers;
    }

    private static boolean requiresTopicIdFetch(Definition e) {return e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.WirePartitionRead r && (r.version()==13 || r.version()==16))).orElse(false) || e.scenario().assertions().stream().anyMatch(a->a instanceof StateInvariantOracle s && s.invariants().stream().anyMatch(i->i instanceof StateInvariant.LeaderIs));}
    private static boolean requiresGroupResponseWindow(Definition e) {return e.scenario().assertions().stream().anyMatch(a->a instanceof PartitionResponseWindowOracle w && w.group().isPresent());}
    private static boolean requiresGroupRecovery(Definition e) {return e.scenario().assertions().stream().anyMatch(GroupRecoveryOracle.class::isInstance);}
    private static boolean requiresResponseWindow(Definition e) {return e.scenario().assertions().stream().anyMatch(a->a instanceof PartitionResponseWindowOracle);}
    private static boolean requiresConnectionCount(Definition e) { return e.scenario().assertions().stream().anyMatch(a->a instanceof StateInvariantOracle s && s.invariants().stream().anyMatch(i->i instanceof StateInvariant.OpenConnections)); }
    private static boolean requiresNativeProducer(Definition entry) { return entry.actorWorkload().map(ActorWorkload::requiresNativeProducer).orElse(false) || entry.scenario().assertions().stream().anyMatch(a->a instanceof StateInvariantOracle s && s.invariants().stream().anyMatch(i->i instanceof StateInvariant.TopicIdentityUnchanged)); }
    private static boolean requiresNativeConsumer(Definition entry) {
        return entry.actorWorkload().map(ActorWorkload::requiresNativeConsumer).orElse(false) || entry.scenario().assertions().stream().anyMatch(a->a instanceof GroupTrafficOracle g && (g.joinBeforeSync() || g.expectations().stream().anyMatch(GroupTrafficOracle.Expected::selectCoordinator))) || entry.steps().stream().anyMatch(s->s instanceof Step.AwaitObservation a && a.timeout().isPresent());
    }
    private static boolean requiresNamedTopicCount(Definition entry) {return entry.scenario().assertions().stream().anyMatch(a->a instanceof CountOracle c && !c.namedTopic().isEmpty());}
    private static boolean requiresPartitionCount(Definition entry) { return entry.scenario().assertions().stream().anyMatch(a->a instanceof CountOracle c && c.partition().isPresent()); }
    private static boolean requiresCountRange(Definition entry) { return entry.scenario().assertions().stream().anyMatch(a->a instanceof CountOracle c && c.atMost().isPresent()); }
    private static boolean requiresResponseErrorCount(Definition entry) { return entry.scenario().assertions().stream().anyMatch(a->a instanceof CountOracle c && c.error().isPresent()); }
    private static boolean requiresClosedCount(Definition entry) { return entry.scenario().assertions().stream().anyMatch(a->a instanceof CountOracle c && !c.throughWitness().isEmpty()); }
    private static boolean requiresCountWindow(Definition entry) { return entry.scenario().assertions().stream().anyMatch(a->a instanceof CountOracle c && !c.afterWitness().isEmpty()); }
    private static boolean requiresSeverance(Definition entry) {
        return entry.steps().stream().anyMatch(s->s instanceof Step.ReleaseHold r && r.severCoordinatorWitness().isPresent());
    }
    private static boolean requiresLiveCheckpoint(Definition entry) {
        return entry.steps().stream().anyMatch(step -> step instanceof Step.AwaitFaultApplied || step instanceof Step.AwaitFaultMatched || step instanceof Step.AwaitWorkloadCheckpoint cp && cp.mode()==Step.CheckpointMode.LIVE_CONTROL_LANE);
    }
    private static boolean requiresExternalIntervention(Definition entry) {return entry.actorWorkload().map(p->p.requiresExternalIntervention() || p.actors().stream().anyMatch(a->a.sessionTimeoutMillis()!=0 || a.heartbeatMillis()!=0)).orElse(false) || entry.scenario().assertions().stream().anyMatch(a->a instanceof PartitionTrafficOracle x && x.selectBroker());}
    private static boolean requiresPartitionRecovery(Definition entry) {return entry.actorWorkload().map(p->p.requiresPartitionRecovery()).orElse(false) || entry.scenario().assertions().stream().anyMatch(a->a instanceof PartitionTrafficOracle || a instanceof ProducerReinitializationOracle || a instanceof CoordinatorRouteOracle || a instanceof CompressionRetryOracle);}
    private static boolean requiresTransactionProtocol(Definition entry) { return entry.actorWorkload().map(p->p.requiresTransactionProtocol()).orElse(false) || entry.scenario().assertions().stream().anyMatch(a->a instanceof TransactionProtocolOracle); }
    private static boolean requiresTransactionPlacement(Definition e){return e.steps().stream().anyMatch(Step.PlaceTransactionCoordinator.class::isInstance);}
    private static boolean requiresPartitionedOffsets(Definition e){return e.scenario().assertions().stream().anyMatch(PartitionedOffsetOracle.class::isInstance) || e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.PartitionedOffsetCommit || a instanceof ActorWorkload.PartitionedOffsetFetch)).orElse(false);}
    private static boolean requiresBatchOffsetFetch(Definition e){return e.scenario().assertions().stream().anyMatch(BatchOffsetFetchOracle.class::isInstance) || e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.BatchOffsetFetch.class::isInstance)).orElse(false);}
    private static boolean requiresGroupBinding(Definition e){return e.steps().stream().anyMatch(Step.PlaceGroupCoordinator.class::isInstance) || e.scenario().assertions().stream().anyMatch(a->a instanceof GroupBindingOracle) || e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.BindGroupCoordinator.class::isInstance)).orElse(false);}
    private static boolean requiresCoordinatorDiscovery(Definition e){return e.scenario().assertions().stream().anyMatch(a->a instanceof CoordinatorLookupOracle || a instanceof CoordinatorInitOracle) || e.actorWorkload().map(w->w.operations().stream().anyMatch(a->a instanceof ActorWorkload.LookupCoordinator || a instanceof ActorWorkload.InitAtCoordinator)).orElse(false);}
    private static boolean requiresTransactionCoordinator(Definition e) {return e.scenario().assertions().stream().anyMatch(a->a instanceof TransactionCoordinatorRecoveryOracle || a instanceof CoordinatorRouteOracle x && x.transactional()) || e.steps().stream().anyMatch(s->s instanceof Step.Witness w && w.request().query() instanceof studio.goodlabs.kafka.kestrel.domain.state.StateQuery.Topology t && !t.transactionalIds().isEmpty());}
    private static boolean requiresMultiTopicReadback(Definition e) {return e.actorWorkload().map(w->w.operations().stream().anyMatch(ActorWorkload.ReadTopics.class::isInstance)).orElse(false);}
    private static boolean requiresTransactionRecovery(Definition entry) { return entry.actorWorkload().map(ActorWorkload::requiresTransactionRecovery).orElse(false) || entry.scenario().assertions().stream().anyMatch(a->a instanceof TransactionRequestOracle t && t.faultError().isPresent() || a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle o && o.answers().stream().anyMatch(x->x instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.CommitAttempt c && c.error().isPresent())); }
    private static boolean requiresOutcomes(Definition entry) { return entry.actorWorkload().map(p->p.requiresOutcomes()).orElse(false) || entry.scenario().assertions().stream().anyMatch(a->a instanceof LogValuesOracle || a instanceof TransactionRequestOracle t && !t.afterWitness().isEmpty()); }
    private static boolean requiresGroupWire(Definition entry) {
        return entry.actorWorkload().map(p->p.requiresGroupWire()).orElse(false) || stated(entry,ActionAnswerOracle.ValuesReceived.class).anyMatch(ActionAnswerOracle.ValuesReceived::exact) || entry.scenario().assertions().stream().anyMatch(a->a instanceof GroupTrafficOracle);
    }
    private static boolean requiresProtocolActors(Definition entry) {
        return entry.actorWorkload().map(p->p.requiresProtocolActors()).orElse(false)
                || entry.scenario().assertions().stream().anyMatch(a->a instanceof RetryIdentityOracle r && (r.beforeApply() || r.nonIdempotent()));
    }
}
