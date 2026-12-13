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
        return null;
    }

    public static boolean supports(Action a) { return kind(a) != null; }

    /** The shape of the statement of one operation: what the operation can come to (the constraints that used to be authored into the request). */
    static void shape(ActionId id, Action action, Answer answer, Map<String, Actor> actors) {
        if (action instanceof NativeListOffset) return;
        if (action instanceof MemberRequest m && answer instanceof ActionAnswerOracle.MemberError e)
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
