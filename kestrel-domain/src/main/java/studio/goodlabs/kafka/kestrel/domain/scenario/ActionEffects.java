// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * The effect and the interference footprint of every workload action (operation and evidence algebra 3.7, #525 S6).
 *
 * <p>The classification is data, one rule per action type. {@code ActionEffectsTest} fails for an action that has no rule, so a new action
 * cannot be added to the vocabulary without being classified (Java 17 has no exhaustive pattern switch to enforce it at compile time);
 * and an action that somehow has none is {@link Effect#OTHER}, which is effectful, so insertion fails closed.
 *
 * <p>Only {@link Effect#NONE} and {@link Effect#READ_ONLY} actions can be inserted by an additive extension, and only when the footprint
 * is empty or covered by a slot of the base. The footprint of an effectful action is not stated: it is never inserted.
 */
public final class ActionEffects {
    private ActionEffects() {}

    /** What one action is classified as in a plan whose primary topic is given. */
    public record Classification(Effect effect, Footprint footprint) {}

    private record Rule(Function<Action, Effect> effect, BiFunction<Action, String, Footprint> footprint) {}

    private static final Map<Class<? extends Action>, Rule> RULES = new LinkedHashMap<>();

    /** The classification of an action; an unclassified action is {@link Effect#OTHER}. */
    public static Classification classify(Action action, String planTopic) {
        var rule = RULES.get(action.getClass());
        if (rule == null) return new Classification(Effect.OTHER, Footprint.EMPTY);
        var effect = rule.effect().apply(action);
        return new Classification(effect, effect.mayBeInserted() ? rule.footprint().apply(action, planTopic) : Footprint.EMPTY);
    }

    /** The action types that have a rule: the test compares this with the sealed vocabulary. */
    public static Set<Class<? extends Action>> classified() { return Collections.unmodifiableSet(new HashSet<>(RULES.keySet())); }

    // ---- the rules -------------------------------------------------------------------------------------------------------------

    private static <A extends Action> void rule(Class<A> type, Function<A, Effect> effect, BiFunction<A, String, Footprint> footprint) {
        RULES.put(type, new Rule(a -> effect.apply(type.cast(a)), (a, topic) -> footprint.apply(type.cast(a), topic)));
    }

    private static <A extends Action> void rule(Class<A> type, Effect effect, BiFunction<A, String, Footprint> footprint) {
        rule(type, a -> effect, footprint);
    }

    @SafeVarargs
    private static void effectful(Effect effect, Class<? extends Action>... types) {
        for (var type : types) RULES.put(type, new Rule(a -> effect, (a, topic) -> Footprint.EMPTY));
    }

    private static Footprint client() { return Footprint.EMPTY.usingExistingClient(); }

    private static Footprint waits() { return client().consumingTime(); }

    /** A reader KESTREL's own plan opens: fetches, list offsets and metadata of the topic from a new connection. */
    private static Footprint reader(String topic) { return Footprint.requests(1, 2, 3).onTopics(topic).openingConnection(); }

    private static Footprint onPartition(Footprint footprint, int partition) { return footprint.onPartitions(partition); }

    static {
        // NONE: no Kafka effect. Only BindPartition touches nothing; every wait, check and pause uses a client or time.
        rule(BindPartition.class, Effect.NONE, (a, t) -> Footprint.EMPTY);
        rule(WaitInterval.class, Effect.NONE, (a, t) -> Footprint.EMPTY.consumingTime());
        rule(Checkpoint.class, Effect.NONE, (a, t) -> Footprint.EMPTY.consumingTime());
        rule(NoAcks.class, Effect.NONE, (a, t) -> waits());
        rule(CheckRevocations.class, Effect.NONE, (a, t) -> client());
        rule(CheckConsumerErrors.class, Effect.NONE, (a, t) -> client());
        rule(AwaitAcks.class, Effect.NONE, (a, t) -> waits());
        rule(AwaitValues.class, Effect.NONE, (a, t) -> waits());
        rule(AwaitAssignment.class, Effect.NONE, (a, t) -> waits());
        rule(AwaitDirectFetch.class, Effect.NONE, (a, t) -> waits());
        rule(AwaitDiscovery.class, Effect.NONE, (a, t) -> waits());
        rule(FinalizedFeature.class, Effect.NONE, (a, t) -> Footprint.requests(18).openingConnection().consumingTime());

        // READ_ONLY: reads state without changing log, offsets, membership or topology; each sends requests or uses a client.
        rule(Readback.class, Effect.READ_ONLY, (a, t) -> reader(t));
        rule(ReadTopics.class, Effect.READ_ONLY, (a, t) -> {
            var topics = new HashSet<String>();
            a.topics().forEach(read -> topics.add(read.topic()));
            return Footprint.requests(1, 2, 3).onTopics(topics).openingConnection();
        });
        rule(ReadValuesWindow.class, Effect.READ_ONLY, (a, t) -> onPartition(reader(a.topic().isEmpty() ? t : a.topic()), a.partition()).consumingTime());
        rule(NoCommittedRecords.class, Effect.READ_ONLY, (a, t) -> onPartition(reader(a.topic().resolve(t)), a.partition()).consumingTime());
        rule(WireMetadata.class, a -> a.allowAutoCreation() ? Effect.ADMIN : Effect.READ_ONLY,
                (a, t) -> Footprint.requests(3).onTopics(a.topic().isEmpty() ? t : a.topic()).usingExistingClient());
        rule(WirePartitionRead.class, Effect.READ_ONLY, (a, t) -> onPartition(Footprint.requests(1, 2, 3).onTopics(a.topic().resolve(t)).usingExistingClient(), a.partition()));
        rule(WireListOffset.class, Effect.READ_ONLY, (a, t) -> onPartition(Footprint.requests(2).onTopics(a.topic().resolve(t)).usingExistingClient(), a.partition()));
        rule(NativeListOffset.class, Effect.READ_ONLY, (a, t) -> onPartition(Footprint.requests(2).onTopics(t).usingExistingClient(), a.partition()));
        rule(LookupCoordinator.class, Effect.READ_ONLY, (a, t) -> Footprint.requests(10).usingExistingClient());
        rule(ShareCoordinatorLookup.class, Effect.READ_ONLY, (a, t) -> Footprint.requests(10).usingExistingClient());
        rule(CaptureLeaderEpoch.class, Effect.READ_ONLY, (a, t) -> onPartition(Footprint.requests(3).onTopics(t).usingExistingClient(), a.partition()));
        rule(EpochEndOffset.class, Effect.READ_ONLY, (a, t) -> onPartition(Footprint.requests(23).onTopics(t).usingExistingClient(), a.partition()));
        rule(StableOffsetFetch.class, Effect.READ_ONLY, (a, t) -> Footprint.requests(9).onTopics(t).usingExistingClient());
        rule(BatchOffsetFetch.class, Effect.READ_ONLY, (a, t) -> onPartition(Footprint.requests(9).onTopics(t).usingExistingClient(), a.partition()));
        rule(ProbeApiVersions.class, Effect.READ_ONLY, (a, t) -> Footprint.requests(18).usingExistingClient());
        rule(MetadataPipeline.class, Effect.READ_ONLY, (a, t) -> Footprint.requests(3)
                .onTopics(a.topics().isEmpty() ? Set.of(t) : Set.copyOf(a.topics())).usingExistingClient().consumingTime());
        rule(WireThrottleProbe.class, Effect.READ_ONLY, (a, t) -> onPartition(Footprint.requests(1, 3).onTopics(t).usingExistingClient(), a.partition()));
        rule(ObserveProducerIdentity.class, Effect.READ_ONLY, (a, t) -> client());
        rule(ControllerExchange.class, a -> a.create() ? Effect.ADMIN : Effect.READ_ONLY,
                (a, t) -> Footprint.requests(3).onTopics(Footprint.ANY_TOPIC).usingExistingClient());

        effectful(Effect.WRITES_LOG, Produce.class, QueueProduce.class, ProduceAttempt.class, ProduceKeyed.class, SeedRecord.class,
                WireProduce.class, WireBatchProduce.class, WireAcksProduce.class, NativeTimedProduce.class, StartRawProduce.class,
                ExternalSend.class);
        effectful(Effect.TRANSACTION, BeginTransaction.class, EndTransaction.class, AbandonTransaction.class, CommitAttempt.class,
                ResolveTransaction.class, SettleTransaction.class, RecoverTransaction.class, ProcessOne.class, TransactionExchange.class,
                StartTransactionInit.class, AwaitTransactionInit.class, ProbeSupersededTransaction.class, WireInitProducerId.class,
                InitAtCoordinator.class, StageTransactionalOffset.class);
        effectful(Effect.MEMBERSHIP_OR_OFFSETS, GroupExchange.class, PartitionedOffsetCommit.class, PartitionedOffsetFetch.class, MemberRequest.class, AwaitMemberRequest.class, OffsetRequest.class,
                CommitConsumed.class, CommitRecord.class, PollRecords.class, PollNative.class, PollTopicRecords.class, PollProduced.class,
                StartPollWindow.class, JoinPollWindow.class, BindGroupCoordinator.class, OpenGroupConsumer.class, OpenDirectConsumer.class,
                OpenSubscription.class, OpenDiscovery.class, OpenAbandonablePoll.class, ResetAbandonablePoll.class, SetFetchPaused.class);
        effectful(Effect.ADMIN, CreateTopics.class, TopicAdmin.class, EstablishRouting.class);
        effectful(Effect.CONNECTION, Open.class, Close.class, WireConnect.class, OpenKeyedProducer.class, OpenRawProducer.class,
                CheckRawConnection.class, AwaitRawProduce.class, ExternalOpen.class, ExternalFinish.class);
        effectful(Effect.OTHER, ScopedTopicExchange.class, ProtocolProbePair.class, Metadata.class);
    }
}
