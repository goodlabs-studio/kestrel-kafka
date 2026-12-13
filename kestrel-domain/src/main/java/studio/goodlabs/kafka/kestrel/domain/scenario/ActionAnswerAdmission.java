// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActionAnswerOracle.Answer;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * The answers a plan's client operations must have, stated by the definition and never by the request (#525, S21; algebra R2). A request is what an
 * operation is asked to do; what the experiment requires of its answer is an {@link ActionAnswerOracle} {@link Answer}. A plan that declares an
 * operation of these kinds without stating exactly one answer for it would let the run pass without the observation, so it is refused, as is an
 * answer of another kind than the operation, and an answer for an action that is none of these. The statement is also checked for what the
 * operation can come to (a join on another member's behalf is answered with an error, a configuration description with no error, a retry bound
 * only where an acknowledgment is required): the constraints that used to be authored into the request are authored into its statement.
 * Whether the observed answer is the stated one is the oracle's verdict, and an absent receipt is missing evidence, never an admission failure.
 */
public final class ActionAnswerAdmission {
    private ActionAnswerAdmission() {}

    private static void require(boolean ok, String why) { if (!ok) throw new IllegalArgumentException(why); }

    /** The kind of answer the definition must state for this action, or null when the action needs none. */
    public static Class<? extends Answer> kind(Action a) {
        if (a instanceof NativeListOffset) return ActionAnswerOracle.ListOffset.class;
        if (a instanceof EpochEndOffset) return ActionAnswerOracle.EpochEndOffset.class;
        if (a instanceof MemberRequest) return ActionAnswerOracle.MemberError.class;
        if (a instanceof OffsetRequest o) {
            return o.mode() == OffsetMode.COMMIT ? ActionAnswerOracle.OffsetCommit.class : o.mode() == OffsetMode.FETCH ? ActionAnswerOracle.OffsetFetch.class : null;
        }
        if (a instanceof CommitAttempt) return ActionAnswerOracle.CommitAttempt.class;
        if (a instanceof CheckConsumerErrors) return ActionAnswerOracle.ConsumerErrors.class;
        if (a instanceof WireThrottleProbe) return ActionAnswerOracle.Throttle.class;
        if (a instanceof CreateTopics || a instanceof TopicAdmin) return ActionAnswerOracle.TopicVerdicts.class;
        if (a instanceof WireMetadata) return ActionAnswerOracle.Metadata.class;
        if (a instanceof ProduceAttempt) return ActionAnswerOracle.ProduceAttempt.class;
        if (a instanceof WireBatchProduce) return ActionAnswerOracle.BatchProduce.class;
        if (a instanceof AwaitAcks) return ActionAnswerOracle.AllAcknowledged.class;
        if (a instanceof NoAcks) return ActionAnswerOracle.NoCompletion.class;
        if (a instanceof StageTransactionalOffset) return ActionAnswerOracle.OffsetStaged.class;
        if (a instanceof MetadataPipeline m && m.mode() == PipelineMode.QUIET) return ActionAnswerOracle.PipelineQuiet.class;
        if (a instanceof FinalizedFeature) return ActionAnswerOracle.FeatureLevel.class;
        if (a instanceof NativeTimedProduce) return ActionAnswerOracle.TimedProduce.class;
        if (a instanceof StableOffsetFetch) return ActionAnswerOracle.StableOffset.class;
        if (a instanceof ResolveTransaction) return ActionAnswerOracle.ResolutionAbort.class;
        if (a instanceof ProduceKeyed) return ActionAnswerOracle.KeyedDestinations.class;
        if (a instanceof PollRecords || a instanceof PollNative) return ActionAnswerOracle.Polled.class;
        if (a instanceof PollTopicRecords) return ActionAnswerOracle.TopicDelivery.class;
        if (a instanceof AwaitValues) return ActionAnswerOracle.ValuesReceived.class;
        if (a instanceof CheckRevocations) return ActionAnswerOracle.Revocations.class;
        if (a instanceof AwaitAssignment) return ActionAnswerOracle.AssignmentShares.class;
        if (a instanceof ExternalFinish) return ActionAnswerOracle.ExternalValues.class;
        if (a instanceof ProcessOne) return ActionAnswerOracle.ProcessedInput.class;
        if (a instanceof RecoverTransaction r && r.record().isEmpty()) return ActionAnswerOracle.ProcessedInput.class;
        return null;
    }

    public static boolean supports(Action a) { return kind(a) != null; }

    private static void pollRecords(ActionId id, PollRecords p, ActionAnswerOracle.Polled a, Map<String, Actor> actors, List<PlannedAction> plan) {
        var delivery = a.delivery();
        var actor = actors.get(p.actor());
        List<ActionAnswerOracle.DeliveredRecord> records = delivery instanceof ActionAnswerOracle.Exact x ? x.records() : delivery instanceof ActionAnswerOracle.Prefix x ? x.records()
                : delivery instanceof ActionAnswerOracle.Positions x ? x.records() : delivery instanceof ActionAnswerOracle.UnorderedValues x ? x.records() : null;
        require(records != null && p.records() == records.size() && !p.untilError() || delivery instanceof ActionAnswerOracle.ErrorOnly && p.untilError() && p.records() == 0,
                "the poll '" + id + "' stops after the records the definition requires, or at the error it requires");
        require(a.errors() == ActionAnswerOracle.PollErrors.STRICT || p.tolerateErrors(), "the poll '" + id + "' must record errors for the definition to permit them");
        if (actor == null) return;
        require(!(delivery instanceof ActionAnswerOracle.Prefix) || actor.role() == Role.MANUAL_GROUP_CONSUMER, "a poll that may return more records than it requires belongs to an explicit manual group consumer: action '" + id + "'");
        require(!(delivery instanceof ActionAnswerOracle.ErrorOnly) || actor.role() != Role.SUBSCRIBED_CONSUMER, "subscription polls require successful records: action '" + id + "'");
        if (actor.role() == Role.DIRECT_CONSUMER && records != null) {
            var assigned = new java.util.HashSet<Integer>();
            for (var planned : plan) if (planned.action() instanceof OpenDirectConsumer o && o.actor().equals(p.actor())) o.partitions().forEach(d -> assigned.add(d.partition()));
            require(assigned.isEmpty() || records.stream().allMatch(r -> assigned.contains(r.partition())), "the poll '" + id + "' requires records of a partition its consumer is not assigned");
        }
    }

    private static void pollNative(ActionId id, PollNative p, ActionAnswerOracle.Polled a) {
        var delivery = a.delivery();
        boolean agrees = switch (p.mode()) {
            case ONE_CALL -> delivery instanceof ActionAnswerOracle.Empty || delivery instanceof ActionAnswerOracle.Unrestricted;
            case NONEMPTY -> delivery instanceof ActionAnswerOracle.NonEmpty;
            case CONTAINS_VALUE -> delivery instanceof ActionAnswerOracle.Contains c && c.value().equals(p.value());
        };
        require(agrees, "the native poll '" + id + "' is judged by what its stop condition waits for (a single call states nothing or an empty result)");
        require(a.errors() == (p.tolerateErrors() ? ActionAnswerOracle.PollErrors.ANY : ActionAnswerOracle.PollErrors.STRICT),
                "the native poll '" + id + "' permits errors exactly when it records them");
    }

    private static void externalFinish(ActionId id, ExternalFinish f, ActionAnswerOracle.ExternalValues e, List<PlannedAction> plan) {
        ExternalOpen open = null;
        for (var planned : plan) if (planned.action() instanceof ExternalOpen o && o.actor().equals(f.actor())) open = o;
        if (open == null) return;
        require(open.role() == ExternalRole.PRODUCER ? e.values().isEmpty() : e.values().size() == open.readCount(),
                "the external finish '" + id + "' states the values its consumer reads (as many as it was opened to read), and none for a producer");
    }

    /**
     * What the statements of the definition say about the topology of the plan: the topics and partitions its subscription polls name, the members and partitions of
     * its ownership, and the partition bindings its revocations refer to. Checked when the plan is placed on its cluster, as the plan's own rules are.
     */
    static void topology(ActorWorkload plan, Map<String, Integer> counts, int primaryPartitions, List<? extends studio.goodlabs.kafka.kestrel.domain.assertion.Assertion> assertions) {
        var subscriptions = new java.util.HashMap<String, java.util.Set<String>>();
        var bindings = new java.util.HashSet<String>();
        var byId = new java.util.HashMap<studio.goodlabs.kafka.kestrel.domain.identity.ActionId, Action>();
        for (var planned : plan.actions()) {
            byId.put(planned.id(), planned.action());
            if (planned.action() instanceof OpenSubscription o) subscriptions.put(o.actor(), java.util.Set.copyOf(o.topics()));
            if (planned.action() instanceof BindPartition b) bindings.add(b.name());
        }
        for (var assertion : assertions) {
            if (!(assertion instanceof ActionAnswerOracle oracle)) continue;
            for (var answer : oracle.answers()) {
                var action = byId.get(answer.action().id());
                if (answer instanceof ActionAnswerOracle.TopicDelivery d && action instanceof PollTopicRecords p)
                    for (var r : d.records()) {
                        require(subscriptions.getOrDefault(p.actor(), java.util.Set.of()).contains(r.topic()), "topic poll requires matching idle explicit subscription: topic " + r.topic());
                        require(r.partition() < counts.getOrDefault(r.topic(), 0), "topic poll partition outside declared topics");
                    }
                else if (answer instanceof ActionAnswerOracle.Polled d) {
                    var records = d.delivery() instanceof ActionAnswerOracle.Exact x ? x.records() : d.delivery() instanceof ActionAnswerOracle.Prefix x ? x.records()
                            : d.delivery() instanceof ActionAnswerOracle.Positions x ? x.records() : d.delivery() instanceof ActionAnswerOracle.UnorderedValues x ? x.records() : List.<ActionAnswerOracle.DeliveredRecord>of();
                    require(records.stream().allMatch(r -> r.partition() < primaryPartitions), "poll partition outside topic");
                } else if (answer instanceof ActionAnswerOracle.AssignmentShares s)
                    require(s.partitions().stream().allMatch(x -> x < primaryPartitions), "assignment partition outside topic");
                else if (answer instanceof ActionAnswerOracle.Revocations r)
                    for (var event : r.events()) for (var part : event) {
                        if (part instanceof ActionAnswerOracle.FixedPartition f) require(f.partition() < primaryPartitions, "revoked partition outside topic");
                        else require(bindings.contains(((ActionAnswerOracle.BoundPartition) part).name()), "a revocation names a partition binding the plan does not make: " + ((ActionAnswerOracle.BoundPartition) part).name());
                    }
            }
        }
    }

    /** The shape of the statement of one operation: what the operation can come to (the constraints that used to be authored into the request). */
    static void shape(ActionId id, Action action, Answer answer, Map<String, Actor> actors, List<PlannedAction> plan) {
        if (action instanceof NativeListOffset) return;
        if (action instanceof PollRecords p && answer instanceof ActionAnswerOracle.Polled a) pollRecords(id, p, a, actors, plan);
        else if (action instanceof PollNative p && answer instanceof ActionAnswerOracle.Polled a) pollNative(id, p, a);
        else if (action instanceof PollTopicRecords p && answer instanceof ActionAnswerOracle.TopicDelivery d)
            require(p.records() == d.records().size() && p.tolerateErrors() == d.tolerateErrors(),
                    "the poll '" + id + "' stops after the records the definition requires and records errors exactly when the definition permits them");
        else if (action instanceof AwaitAssignment w && answer instanceof ActionAnswerOracle.AssignmentShares s)
            require(new java.util.HashSet<>(w.actors()).equals(s.shares().stream().map(ActionAnswerOracle.Share::actor).collect(Collectors.toSet())) && w.partitions() == s.partitions().size(),
                    "the assignment wait '" + id + "' names the members and the number of partitions the definition's ownership states");
        else if (action instanceof AwaitValues w && answer instanceof ActionAnswerOracle.ValuesReceived v)
            require(w.values().equals(v.values()), "the wait '" + id + "' is for the values the definition requires");
        else if (action instanceof ExternalFinish f && answer instanceof ActionAnswerOracle.ExternalValues e) externalFinish(id, f, e, plan);
        else if (action instanceof ProcessOne || action instanceof CheckRevocations) return;
        else if (action instanceof MemberRequest m && answer instanceof ActionAnswerOracle.MemberError e)
            require(m.operation() != MemberOperation.JOIN || e.error() != 0 || m.actor().equals(m.memberActor()), "a member joined on another actor's behalf is answered with an error: action '" + id + "'");
        else if (action instanceof OffsetRequest && answer instanceof ActionAnswerOracle.OffsetFetch f)
            require(f.error() == 0 || f.offset() == -1 && f.error() == 69, "an offset fetch answers an offset, or none with the error of an unknown group: action '" + id + "'");
        else if (action instanceof EpochEndOffset) return;
        else if (action instanceof WireThrottleProbe p && answer instanceof ActionAnswerOracle.Throttle t)
            require(p.api() != ThrottleApi.PRODUCE || t.millis().isPresent(), "a Produce throttle probe states the throttle it must answer: action '" + id + "'");
        else if (action instanceof CreateTopics c && answer instanceof ActionAnswerOracle.TopicVerdicts v) {
            require(v.verdicts().stream().map(ActionAnswerOracle.TopicVerdict::topic).toList().equals(c.topics().stream().map(TopicCreation::topic).toList()), "the verdicts of action '" + id + "' name other topics than the request, or in another order");
            require(v.verdicts().stream().allMatch(x -> x.configValue().isEmpty()), "a topic creation describes no configuration: action '" + id + "'");
        } else if (action instanceof TopicAdmin t && answer instanceof ActionAnswerOracle.TopicVerdicts v) {
            require(v.verdicts().stream().map(ActionAnswerOracle.TopicVerdict::topic).toList().equals(t.resources().stream().map(TopicAdminResource::topic).toList()), "the verdicts of action '" + id + "' name other topics than the request, or in another order");
            boolean describes = t.kind() == TopicAdminKind.DESCRIBE_CONFIG;
            require(v.verdicts().stream().allMatch(x -> x.configValue().isPresent() == describes && (!describes || x.error() == 0)), "only a configuration description states the value it reports, and with no error: action '" + id + "'");
        } else if (action instanceof WireMetadata m && answer instanceof ActionAnswerOracle.Metadata a)
            require(m.version() >= 5 || a.partitions().stream().allMatch(p -> p.requiredOfflineReplicas().isEmpty()), "Metadata below v5 does not list offline replicas: action '" + id + "'");
        else if (action instanceof ProduceAttempt p && answer instanceof ActionAnswerOracle.ProduceAttempt a) {
            require(p.retryMillis() == 0 || a.outcome() == ActionAnswerOracle.AttemptOutcome.SUCCESS, "a retry bound belongs to an attempt that must be acknowledged: action '" + id + "'");
            if (a.outcome() == ActionAnswerOracle.AttemptOutcome.CLIENT_FAILURE) {
                var actor = actors.get(p.actor());
                require(p.record().partition() instanceof Fixed && actor != null && actor.producerProfile().isPresent() && p.timeoutMillis() > actor.producerProfile().orElseThrow().deliveryMillis(),
                        "a client failure requires a delivery profile and a longer observation deadline: action '" + id + "'");
            }
        } else if (action instanceof NativeTimedProduce p && answer instanceof ActionAnswerOracle.TimedProduce t)
            require(t.minimumMillis() < p.timeoutMillis() && (t.maximumExclusiveMillis().isEmpty() || t.maximumExclusiveMillis().getAsInt() <= p.timeoutMillis()),
                    "the time an acknowledgment must take lies within the request's bound: action '" + id + "'");
        else if (action instanceof StableOffsetFetch f && answer instanceof ActionAnswerOracle.StableOffset s)
            require(!f.retryUnstable() || s.partitionError() == 0, "retrying unstable replies belongs to a fetch that must answer an offset: action '" + id + "'");
        else if (action instanceof ResolveTransaction r && answer instanceof ActionAnswerOracle.ResolutionAbort a)
            require(!a.mustAbortCleanly() || r.abortMillis() > 0, "a clean abort is required only of a resolution that attempts an abort: action '" + id + "'");
        else if (action instanceof ProduceKeyed k && answer instanceof ActionAnswerOracle.KeyedDestinations d)
            require(k.untilPartitions().equals(d.partitions()), "the destinations the keyed records must reach are those the request sends until: action '" + id + "'");
        else if (action instanceof WireBatchProduce b && answer instanceof ActionAnswerOracle.BatchProduce a)
            require(a.entities().stream().map(ActionAnswerOracle.EntityErrors::entity).collect(Collectors.toSet()).equals(b.entities().stream().map(ProduceEntity::partition).collect(Collectors.toSet())),
                    "the errors of action '" + id + "' name other entities than the request");
    }
}
