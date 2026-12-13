// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * Pure, conservative admission for the actual native implementation, not receipt vocabulary. Every reason a plan
 * cannot be executed faithfully is reported; nothing here
 * is advertised unless {@link KafkaActorSession} implements it and a real-backend test runs it.
 */
public final class NativeActorSupport {
    private NativeActorSupport() {}

    private static final Set<Role> ROLES = Set.of(Role.PRODUCER, Role.IDEMPOTENT_PRODUCER, Role.TRANSACTIONAL_PRODUCER,
            Role.DIRECT_CONSUMER, Role.WIRE, Role.CONSUMER, Role.CLASSIC_GROUP_WIRE, Role.CLASSIC_TRANSACTION_WIRE, Role.GROUP_TRANSACTION, Role.MANUAL_GROUP_CONSUMER);
    private static final Set<Role> PRODUCER_ROLES = Set.of(Role.PRODUCER, Role.IDEMPOTENT_PRODUCER, Role.TRANSACTIONAL_PRODUCER);

    /** The read receipts {@link KafkaActorSession} reports from what its Kafka consumer actually polled. */
    private static final Set<studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind> PRODUCIBLE_READS =
            java.util.EnumSet.allOf(studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind.class);

    /** One reason per read kind the plan declares that the executor cannot report: a read judged from the client's report is never run without one (#455). */
    static List<String> unproducibleReads(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload plan,
            Set<studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport.Kind> producible) {
        var reasons = new LinkedHashSet<String>();
        for (var action : plan.operations()) {
            var kind = studio.goodlabs.kafka.kestrel.domain.scenario.ActorReadAdmission.kind(action);
            if (kind != null && !producible.contains(kind))
                reasons.add("[not implemented] the executor does not report the records of " + kind + ", which the plan's read obligation is judged from");
        }
        return List.copyOf(reasons);
    }

    /** The exact-wire response receipts {@link KafkaActorSession} reports from what its socket actually read. */
    private static final Set<studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind> PRODUCIBLE_WIRE =
            java.util.EnumSet.allOf(studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind.class);

    /** One reason per exact-wire response kind the plan declares that the executor cannot report (#455). */
    static List<String> unproducibleResponses(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload plan,
            Set<studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport.Kind> producible) {
        var reasons = new LinkedHashSet<String>();
        for (var action : plan.operations()) {
            var kind = studio.goodlabs.kafka.kestrel.domain.scenario.ActorWireAdmission.kind(action);
            if (kind != null && !producible.contains(kind))
                reasons.add("[not implemented] the executor does not report the " + kind + " response, which the plan's wire obligation is judged from");
        }
        return List.copyOf(reasons);
    }

    /** First reason, or empty when this executor can run the plan on the target. */
    public static Optional<String> unsupported(PortableScenario definition, ExecutionTarget target) {
        var all = blockers(definition, target);
        return all.isEmpty() ? Optional.empty() : Optional.of(all.get(0));
    }

    /** Every distinct reason, in plan order; empty exactly when {@link #unsupported} is empty. */
    public static List<String> blockers(PortableScenario definition, ExecutionTarget target) {
        var reasons = new LinkedHashSet<String>();
        if (definition.actorPlan().isEmpty()) return List.of("native adapter requires an actor plan");
        if (!target.security().orElse(definition.scenario().cluster().security()).isNone())
            reasons.add("[not implemented] native adapter currently supports plaintext only");
        var plan = definition.actorPlan().orElseThrow();
        if (!plan.interventionCheckpoints().isEmpty() || !definition.externalBarriers().isEmpty())
            reasons.add("[consumer binding] interventions need a binding that declares them: the plan names checkpoints at which the consumer acts on the system under test, which a generic executor cannot do; bind the plan with operations(binding, interventions...) (#361)");
        // Restrictions found only by running a plan on kfake are a statement about kfake: they apply to that target and no other. On any
        // other target the plan is admitted with no qualification claim, so it can be qualified there; admission is not support.
        boolean kfake = "kfake".equals(target.backend());
        var roles = new HashMap<String, Role>();
        for (var a : plan.actors()) {
            roles.put(a.id(), a.role());
            if (!ROLES.contains(a.role())) {
                reasons.add(switch (a.role()) {
                    case SUBSCRIBED_CONSUMER -> "[client limit] unsupported native actor role: SUBSCRIBED_CONSUMER (an ungrouped topic subscription is a franz-go behaviour; the Java consumer cannot subscribe without a group, so it cannot be executed faithfully; #359)";
                    case EXTERNAL_NATIVE -> "[consumer binding] unsupported native actor role: EXTERNAL_NATIVE (the actor is a client of another library or language in the consumer's own runtime, supplied through startExternal; this executor drives only the Java client; #360)";
                    default -> "[not implemented] unsupported native actor role: " + a.role() + " (#363)";
                });
                continue;
            }
            // franz-go-specific overhead, minimum refresh age, first-EOF recovery and explicit delivery
            // semantics cannot be silently translated into the Java client's different controls.
            if (a.producerProfile().isPresent())
                reasons.add("[client limit] producer profile of " + a.id() + " states a produce overhead (client socket time beyond the broker's timeout); the Java producer has one request.timeout.ms bounding both, so the profile is not translated faithfully (#372)");
            if (a.metadataMinAgeMillis() != 0)
                reasons.add("[client limit] " + a.id() + " requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully (#372)");
            if (a.retryFirstReadEof())
                reasons.add("[client limit] " + a.id() + " requires retrying a first read that ends in EOF, a franz-go connection behaviour for which the Java client has no stated equivalent setting (#372)");
            if (a.idempotentDeliveryMillis() != 0)
                reasons.add("[not implemented] explicit idempotent delivery timeout of " + a.id() + " (delivery.timeout.ms) is not qualified (#372)");
            if (a.role() == Role.IDEMPOTENT_PRODUCER && a.maxInflight() > 5)
                reasons.add("[client limit] Java idempotent producer requires at most five in-flight requests");
        }
        for (int i = 0; i < plan.operations().size(); i++) {
            var a = plan.operations().get(i);
            if (a instanceof PollRecords p && p.errorPolicy() != PollErrors.STRICT && kfake)
                reasons.add("[kfake qualification] tolerated consumer-error poll policy " + p.errorPolicy() + " is not admitted on kfake: the plans declaring it did not pass there in observed runs (the truncation fault was not matched; cause not established), a temporary conservative admission blocker and not an established limit of kfake or of the client (#532)");
            else if (a instanceof PollNative n && n.tolerateErrors() && kfake)
                reasons.add("[kfake qualification] tolerated consumer errors in a native poll are not admitted on kfake: the declaring plan did not pass there in an observed run (no incremental Fetch was observed; cause not established), a temporary conservative admission blocker and not an established limit of kfake or of the client (#532)");
            else if (a instanceof TopicAdmin t && t.route() == AdminRoute.DIRECT_CONTROLLER)
                reasons.add("[not implemented] exact controller administration route (DIRECT_CONTROLLER) needs a control endpoint, separate from the consumer target, that the executor is not given (it receives bootstrap addresses only); whether the framework or the consumer should supply it is not established (#363)");
            else if (a instanceof TopicAdmin t && t.route() != AdminRoute.NATIVE)
                reasons.add("[not implemented] exact controller administration route (" + t.route() + ") is not executed (#363)");
            else if (a instanceof FinalizedFeature f && f.feature().equals("transaction.version")
                    && requiredFeatureLevel(definition, plan.actions().get(i).id(), 2))
                reasons.add("[client limit] transaction version 2 implicit enrolment (KIP-890) needs a Java client newer than the pinned 3.9.2, which enrols with legacy AddPartitionsToTxn; independent protocol evidence rejected it on kfake (#534)");
            else if (a instanceof OpenDiscovery d && !supports(a)) discoveryReasons(d, reasons);
            else if (a instanceof ProtocolProbePair p && !supports(a)) reasons.add("[not implemented] " + ProtocolProbe.problem(p).orElseThrow() + " (#363)");
            else if (!supports(a)) reasons.add(unsupportedAction(a));
        }
        reasons.addAll(unproducibleReads(plan, PRODUCIBLE_READS));
        reasons.addAll(unproducibleResponses(plan, PRODUCIBLE_WIRE));
        reasons.addAll(KafkaActorSession.deferredInitializationProblems(plan.operations()));
        if (kfake) manualGroupFirstFetch(plan.actors(), plan.operations(), reasons);
        metadataReadiness(plan.operations(), roles, reasons);
        if (kfake) topicIdFetchFaults(definition, reasons);
        undeliverableDuringOutage(definition, plan.operations(), reasons);
        clientFailureAttempts(definition, reasons);
        nativeCreateOnKfake(plan.operations(), target, reasons);
        groupExpiryBeforeDefaultSession(definition, plan.actors(), reasons);
        if (kfake) heartbeatRefusalWindow(definition, plan.actors(), reasons);
        if (kfake) epochFetchFaultsOnNativeConsumer(definition, roles, reasons);
        return List.copyOf(reasons);
    }

    /**
     * A manual group consumer's first OffsetFetch for a group that has never committed is answered GROUP_ID_NOT_FOUND by kfake, which the pinned
     * Java client treats as fatal (reproduced; Apache Kafka answers with no committed offset, not yet verified differentially). The
     * restriction is scoped to that situation: it applies only when no earlier action of the plan commits offsets for the member's group
     * before the member first uses it. A commit by any actor of the same group counts; an action that is not recognised as a commit does not.
     */
    static void manualGroupFirstFetch(List<Actor> actors, List<Action> actions, Set<String> reasons) {
        var byId = new java.util.HashMap<String, Actor>();
        for (var a : actors) byId.put(a.id(), a);
        for (var member : actors) {
            if (member.role() != Role.MANUAL_GROUP_CONSUMER) continue;
            boolean committed = false;
            for (var action : actions) {
                var owner = actorOf(action, byId);
                if (owner != null && owner.id().equals(member.id()) && (action instanceof Open || action instanceof OpenGroupConsumer || action instanceof PollRecords)) break;
                if (owner != null && member.group().equals(owner.group()) && isOffsetCommit(action)) committed = true;
            }
            if (!committed) {
                reasons.add("[kfake qualification] a manual group consumer's first OffsetFetch for a group that has never committed is answered GROUP_ID_NOT_FOUND by kfake, which the pinned Java client treats as fatal; no earlier action of the plan commits offsets for group " + member.group() + " (#410)");
                return;
            }
        }
    }
    /** A commit the plan asks for: the request names the operation, not whether it succeeds (what it must answer is the definition's). */
    private static boolean isOffsetCommit(Action a) {
        return a instanceof CommitRecord || a instanceof CommitConsumed || a instanceof GroupExchange g && g.operation() == GroupOperation.COMMIT;
    }
    private static Actor actorOf(Action a, Map<String, Actor> byId) {
        String id = a instanceof Open o ? o.actor() : a instanceof OpenGroupConsumer o ? o.actor() : a instanceof PollRecords p ? p.actor()
                : a instanceof CommitRecord c ? c.actor() : a instanceof CommitConsumed c ? c.actor() : a instanceof GroupExchange g ? g.actor() : null;
        return id == null ? null : byId.get(id);
    }

    /** The kind and reason for an action this executor does not execute: what is missing is stated by what it is, not as unfinished work. */
    private static String unsupportedAction(Action a) {
        var name = a.getClass().getSimpleName();
        if (a instanceof ExternalOpen || a instanceof ExternalSend || a instanceof ExternalFinish)
            return "[consumer binding] unsupported native action: " + name + " (it drives a client in the consumer's own runtime; #360)";
        if (a instanceof AwaitDirectFetch)
            return "[client limit] unsupported native action: " + name + " (the Java consumer exposes no public signal that its first Fetch has been written; #534)";
        if (a instanceof NativeTimedProduce)
            return "[client limit] unsupported native action: " + name + " (the Java producer exposes no public per-request throttle observation, only windowed metrics; #534)";
        if (a instanceof ControllerExchange)
            return "[not implemented] unsupported native action: " + name + " (the controller probes are not implemented; #363)";
        return "[not implemented] unsupported native action: " + name + " (#363)";
    }

    /** Why a discovery profile cannot be reproduced: each setting is stated by what the Java producer lacks, not as unfinished work. */
    private static void discoveryReasons(OpenDiscovery d, Set<String> reasons) {
        if (!d.allowAutoCreation())
            reasons.add("[client limit] " + d.actor() + " must not auto-create the topic, but a Java producer's Metadata request always permits it (auto-creation is the broker's setting, allow.auto.create.topics is a consumer setting; #372)");
        if (d.unknownTopicRetries().isPresent())
            reasons.add("[client limit] " + d.actor() + " counts unknown-topic retries; a Java producer has no such count (max.block.ms bounds how long it waits for the topic's metadata; #372)");
        if (d.metadataMinAgeMillis() != 0)
            reasons.add("[client limit] " + d.actor() + " requires a minimum metadata refresh age; the Java producer has no setting that states a minimum interval between refreshes (metadata.max.age.ms is a maximum; retry.backoff.ms paces refreshes only after a failure), so the declared refresh behaviour is not reproduced faithfully (#372)");
        if (d.deliveryMillis() != 0 || d.metadataMaxAgeMillis() != 0)
            reasons.add("[not implemented] explicit discovery delivery and metadata-age settings of " + d.actor() + " (delivery.timeout.ms, metadata.max.age.ms) are not qualified (#372)");
    }

    /**
     * A KafkaProducer exposes no operation that forces a Metadata exchange. {@code partitionsFor} on a client that has
     * never fetched the topic does send one, and that is the only case it is the declared exchange: later calls are
     * answered from the client's cache, which is not a substitute for the exchange.
     */
    private static void metadataReadiness(List<Action> actions, Map<String, Role> roles, Set<String> reasons) {
        var fresh = new HashSet<String>();
        var used = new HashSet<String>();
        for (var action : actions) {
            if (action instanceof Open o) { fresh.add(o.actor()); continue; }
            if (action instanceof Metadata m) {
                var role = roles.get(m.actor());
                if (role == null || !PRODUCER_ROLES.contains(role)) reasons.add("Metadata requires a native producer: " + m.actor());
                else if (!fresh.remove(m.actor()) || !used.add(m.actor()))
                    reasons.add("[client limit] repeated or late Metadata on " + m.actor() + " would be answered from the Java producer's cache (#534)");
                continue;
            }
            var actor = actorOf(action);
            if (actor != null) { fresh.remove(actor); }
        }
    }

    /**
     * Fetch errors that are about topic identity (UNKNOWN_TOPIC_ID 100, INCONSISTENT_TOPIC_ID 103) only arise when the
     * client addresses the topic by ID. Against this backend the declared fault was not applied the declared number of times to the
     * pinned Java consumer in observed runs (cause not established, #532), so the plan is not admitted: a temporary conservative
     * blocker, not a finding that the client cannot express it.
     */
    private static void topicIdFetchFaults(PortableScenario definition, Set<String> reasons) {
        for (var step : definition.scenario().steps()) {
            if (step instanceof Step.Inject inject && inject.rule().selector().api().equals(KnownKafkaIds.FETCH)
                    && inject.rule().action() instanceof RuleAction.ReturnError e
                    && (e.error().value() == 100 || e.error().value() == 103))
                reasons.add("[kfake qualification] the declared topic ID Fetch error fault is not applied the declared number of times to the native Java consumer: the consumer sends Fetch addressed by topic ID (v17, measured) but after its first two requests its incremental Fetches name no partition, so a selector that names the partition has nothing to match until the client names it again; whether and when it does after an error is not established; this is a temporary conservative admission blocker pending investigation, not a finding that the client cannot express the fault (#532, #362)");
        }
    }

    /**
     * A Java producer fails an undeliverable record only when its {@code delivery.timeout.ms} (120 s by default) expires, and reports it
     * as a timeout it raised itself. A plan that makes a broker unavailable and requires a native Produce to fail inside a few seconds
     * states no client settings, so reaching that failure would mean choosing configuration the plan does not state. That
     * is a limit of the client's defaults, not of Kafka, and is refused rather than approximated.
     */
    /** The answers of the definition of the given kind: what the experiment requires of the operations, which a request no longer states. */
    private static <T extends ActionAnswerOracle.Answer> java.util.stream.Stream<T> judged(PortableScenario definition, Class<T> kind) {
        return definition.scenario().assertions().stream().filter(ActionAnswerOracle.class::isInstance).map(ActionAnswerOracle.class::cast)
                .flatMap(o -> o.answers().stream()).filter(kind::isInstance).map(kind::cast);
    }

    /** Whether the definition requires the feature read by the action {@code id} to be finalized at {@code level} or above. */
    private static boolean requiredFeatureLevel(PortableScenario definition, studio.goodlabs.kafka.kestrel.domain.identity.ActionId id, int level) {
        return judged(definition, ActionAnswerOracle.FeatureLevel.class).anyMatch(l -> l.level() >= level && l.action().id().equals(id));
    }

    /** A native Produce required to fail in the client's own callback before its observation deadline is not executed by this adapter. */
    private static void clientFailureAttempts(PortableScenario definition, Set<String> reasons) {
        if (judged(definition, ActionAnswerOracle.ProduceAttempt.class).anyMatch(p -> p.outcome() == ActionAnswerOracle.AttemptOutcome.CLIENT_FAILURE))
            reasons.add("[not implemented] unsupported native outcome: a Produce attempt required to fail in the client's own callback (CLIENT_FAILURE) is not executed (#363)");
    }

    private static void undeliverableDuringOutage(PortableScenario definition, List<Action> actions, Set<String> reasons) {
        boolean outage = definition.scenario().steps().stream().anyMatch(step -> step instanceof Step.Mutate m
                && m.mutation() instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetBrokerAvailability b
                && b.availability() == studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.UNAVAILABLE);
        if (outage && judged(definition, ActionAnswerOracle.ProduceAttempt.class).anyMatch(p -> p.outcome() == ActionAnswerOracle.AttemptOutcome.FAILURE))
            reasons.add("[client limit] a Java producer fails an undeliverable record only when its delivery.timeout.ms (120 s by default) expires; the plan requires a native Produce to fail within seconds and states no client settings, so the failure cannot be reached without choosing configuration the plan does not state (#534)");
    }

    /**
     * Run against kfake, a pending FENCED_LEADER_EPOCH (74) Fetch fault aimed at a native Java consumer is not applied the
     * declared number of times before the step deadline. The cause is not established, so the plan is not claimed.
     */
    private static void epochFetchFaultsOnNativeConsumer(PortableScenario definition, Map<String, Role> roles, Set<String> reasons) {
        if (!roles.containsValue(Role.DIRECT_CONSUMER)) return;
        for (var step : definition.scenario().steps()) {
            if (step instanceof Step.Inject inject && inject.rule().selector().api().equals(KnownKafkaIds.FETCH)
                    && inject.rule().action() instanceof RuleAction.ReturnError e && e.error().value() == 74)
                reasons.add("[kfake qualification] the declared FENCED_LEADER_EPOCH Fetch fault is not applied the declared number of times to the native Java consumer: its incremental Fetches name no partition after the first two requests (measured), so the selector has nothing to match until the client names the partition again; the cause is not established beyond that; a temporary conservative admission blocker pending investigation (#532, #362)");
        }
    }

    /**
     * The Java Admin client decodes a CreateTopics result with a non-null configuration list; kfake's response omits it, so
     * the client fails inside its own decoder (NullPointerException). Changing kfake needs a further patch, which ADR-0018 does
     * not authorise, so native topic creation is not executed against kfake. It is not refused on other backends.
     */
    private static void nativeCreateOnKfake(List<Action> actions, ExecutionTarget target, Set<String> reasons) {
        if (!"kfake".equals(target.backend())) return;
        for (var a : actions) {
            // The native Admin client decodes the response, so a native CreateTopics and a controller exchange that creates (a native
            // controller-routed CreateTopics) are restricted; an exact controller route of TopicAdmin does not use it and is refused separately.
            if (a instanceof CreateTopics || a instanceof TopicAdmin t && t.kind() == TopicAdminKind.CREATE && t.route() == AdminRoute.NATIVE
                    || a instanceof ControllerExchange c && c.create())
                reasons.add("[kfake qualification] native CreateTopics against kfake: a topic created without configuration is answered with a null configuration list (kfake builds the list only when there are entries) and the Java Admin client fails with a NullPointerException decoding it (a change to kfake needs its own ADR-0018 authorisation; #379)");
        }
    }

    /**
     * A group-expiry wait shorter than the Java consumer's default session timeout (45 s) can never be met by a member that
     * declares no session timeout: the member is not expired until that timeout elapses. The plan declares no timing profile
     * for it, so the executor will not invent one.
     */
    private static void groupExpiryBeforeDefaultSession(PortableScenario definition, List<Actor> actors, Set<String> reasons) {
        if (actors.stream().noneMatch(a -> a.role() == Role.CONSUMER && a.sessionTimeoutMillis() == 0)) return;
        for (var step : definition.scenario().steps()) {
            if (step instanceof Step.AwaitGroupEmpty wait && wait.timeout().compareTo(java.time.Duration.ofSeconds(45)) <= 0)
                reasons.add("[client limit] group expiry within " + wait.timeout() + " cannot be met by a Java consumer with its default 45 s session timeout, which the plan does not override (run on kfake with the boundary case of a 45 s wait admitted, the group did not expire within it in three of three runs; #534)");
        }
    }

    /**
     * A plan that requires a refused Heartbeat response inside a bounded window needs the member to heartbeat inside it. A native
     * Java consumer heartbeats on its own cadence from a background thread; run against kfake it did not produce the declared
     * response in the window (cause not established), so the plan is not claimed.
     */
    private static void heartbeatRefusalWindow(PortableScenario definition, List<Actor> actors, Set<String> reasons) {
        // Only a member on the client's default heartbeat cadence was observed not to produce the response in its window. A static member
        // declares its own session and heartbeat timing, and the plan that fences one passes on kfake, so it is not covered.
        if (actors.stream().noneMatch(a -> a.role() == Role.CONSUMER && a.instanceId().isEmpty())) return;
        for (var assertion : definition.scenario().assertions()) {
            if (assertion instanceof studio.goodlabs.kafka.kestrel.domain.assertion.GroupResponseOracle g && g.apis().contains(12) && g.error() > 0)
                reasons.add("[kfake qualification] the native Java consumer's own heartbeat cadence did not produce the declared refused Heartbeat response in its window (cause not established; a temporary conservative admission blocker pending investigation, #533)");
        }
    }

    private static String actorOf(Action a) {
        if (a instanceof Produce p) return p.actor();
        if (a instanceof QueueProduce p) return p.actor();
        if (a instanceof ProduceAttempt p) return p.actor();
        if (a instanceof BeginTransaction p) return p.actor();
        if (a instanceof EndTransaction p) return p.actor();
        if (a instanceof CommitAttempt p) return p.actor();
        if (a instanceof AbandonTransaction p) return p.actor();
        if (a instanceof AwaitAcks p) return p.actor();
        if (a instanceof NoAcks p) return p.actor();
        return null;
    }

    private static boolean supports(Action a) {
        if (a instanceof Produce p) return p.records().stream().allMatch(NativeActorSupport::fixed);
        if (a instanceof QueueProduce p) return p.records().stream().allMatch(NativeActorSupport::fixed);
        // A retry window is meaningful only when the attempt must end in success: the definition is refused otherwise (ActionAnswerAdmission).
        if (a instanceof ProduceAttempt p) return fixed(p.record());
        // Exact wire: only the stated, unretried FindCoordinator v4 batch is executed over a plain socket.
        // A Java producer cannot suppress auto-creation, retry unknown topics a declared number of times or take a discovery
        // delivery/refresh profile, so only discovery at the client's own defaults with auto-creation permitted is executed.
        if (a instanceof OpenDiscovery d) return d.allowAutoCreation() && d.unknownTopicRetries().isEmpty() && d.deliveryMillis() == 0
                && d.metadataMinAgeMillis() == 0 && d.metadataMaxAgeMillis() == 0;
        if (a instanceof ProtocolProbePair p) return ProtocolProbe.problem(p).isEmpty();
        if (a instanceof StartTransactionInit || a instanceof AwaitTransactionInit || a instanceof ProbeSupersededTransaction) return true;
        if (a instanceof ObserveProducerIdentity || a instanceof SeedRecord || a instanceof ProcessOne || a instanceof ShareCoordinatorLookup
                || a instanceof OpenRawProducer || a instanceof StartRawProduce || a instanceof AwaitRawProduce || a instanceof CheckRawConnection) return true;
        if (a instanceof ResolveTransaction || a instanceof SettleTransaction || a instanceof RecoverTransaction) return true;
        if (a instanceof BatchOffsetFetch || a instanceof StageTransactionalOffset || a instanceof StableOffsetFetch) return true;
        if (a instanceof LookupCoordinator || a instanceof InitAtCoordinator || a instanceof BindGroupCoordinator) return true;
        // Exact wire at the stated version. Fetch at v13 or later is addressed by topic ID, which needs the typed identity receipts.
        // Native administration through the retained Admin client; exact controller routes are not executed.
        if (a instanceof TopicAdmin t) return t.route() == AdminRoute.NATIVE;
        if (a instanceof CreateTopics) return true;
        // Classic group members: a native consumer per member on its own poll thread.
        // Exact classic group requests; the bounded client recovery algorithms are not executed.
        // Exact classic transaction requests (identity, enrolment, transactional Produce, EndTxn).
        if (a instanceof TransactionExchange) return true;
        if (a instanceof GroupExchange || a instanceof PartitionedOffsetCommit || a instanceof PartitionedOffsetFetch) return true;
        if (a instanceof MetadataPipeline || a instanceof CaptureLeaderEpoch || a instanceof EpochEndOffset) return true;
        if (a instanceof ReadTopics || a instanceof MemberRequest || a instanceof AwaitMemberRequest) return true;
        if (a instanceof AwaitAssignment || a instanceof BindPartition || a instanceof CheckRevocations) return true;
        if (a instanceof AwaitValues || a instanceof CommitConsumed || a instanceof CheckConsumerErrors) return true;
        if (a instanceof WireMetadata m) return !m.retryFreshTransport();
        if (a instanceof WirePartitionRead r) return r.version() < 13;
        if (a instanceof WireConnect || a instanceof WireProduce || a instanceof WireListOffset || a instanceof EstablishRouting
                || a instanceof WireInitProducerId || a instanceof WireBatchProduce || a instanceof WireAcksProduce) return true;
        if (a instanceof OpenDirectConsumer d) return d.metadataMinAgeMillis() == 0;
        if (a instanceof OpenGroupConsumer g) return g.metadataMinAgeMillis() == 0;
        if (a instanceof CommitRecord) return true;
        // An expected consumer error is observed as the client surfaces it, with the Kafka error it maps to. Tolerated-error
        // policies are executed; blockers() refuses them on kfake only, where the plans that declare them did not pass.
        if (a instanceof PollRecords || a instanceof PollNative) return true;
        return a instanceof Open || a instanceof Close || a instanceof Checkpoint || a instanceof AwaitAcks || a instanceof NoAcks
                || a instanceof Readback || a instanceof ReadValuesWindow || a instanceof NoCommittedRecords
                || a instanceof NativeListOffset || a instanceof SetFetchPaused || a instanceof WaitInterval
                // Native transactions and the producer readiness exchange (rules checked per plan above).
                || a instanceof Metadata || a instanceof BeginTransaction || a instanceof EndTransaction
                || a instanceof CommitAttempt || a instanceof AbandonTransaction;
    }

    private static boolean fixed(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Record r) {
        return r.partition() instanceof Fixed || r.partition() instanceof Bound;
    }
}
