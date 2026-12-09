// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/**
 * The shapes in which a native transaction initialization runs beside queued work are a contract of the executor, stated here over
 * authored action lists and not by which catalogue plan happens to use them: the begin, the queued records and the checkpoint select it,
 * and what the actor may do before an action that needs the identity is bounded.
 */
class DeferredInitializationShapeTest {
    private static final ActorWorkload.Record R = new ActorWorkload.Record(new Fixed(0), "v");
    private static Action queue(String actor) { return new QueueProduce(actor, List.of(R)); }
    private static Action begin(String actor) { return new BeginTransaction(actor); }
    private static Action checkpoint() { return new Checkpoint("held"); }
    private static Action acks(String actor) { return new AwaitAcks(actor, 1_000); }
    private static Action end(String actor) { return new EndTransaction(actor, true, 1_000, 0); }

    @Test void beginQueueCheckpointDefersTheInitializationOfThatBeginOnly() {
        assertThat(KafkaActorSession.identityBesideQueuedWork(List.of(begin("a"), queue("a"), queue("a"), checkpoint(), acks("a"), end("a"))))
                .containsExactly(1);
        // the ordinal of the begin is its position, 1-based: a begin later in the plan is identified by that position
        assertThat(KafkaActorSession.identityBesideQueuedWork(List.of(checkpoint(), begin("a"), queue("a"), checkpoint()))).containsExactly(2);
    }

    @Test void anyOtherShapeInitializesSynchronously() {
        assertThat(KafkaActorSession.identityBesideQueuedWork(List.of(begin("a"), checkpoint(), queue("a")))).isEmpty();
        assertThat(KafkaActorSession.identityBesideQueuedWork(List.of(begin("a"), queue("a"), end("a")))).isEmpty();
        // work queued by another actor does not make the begin's identity wait: the shape is the actor's own
        assertThat(KafkaActorSession.identityBesideQueuedWork(List.of(begin("a"), queue("b"), checkpoint()))).isEmpty();
        assertThat(KafkaActorSession.identityBesideQueuedWork(List.<Action>of())).isEqualTo(Set.of());
    }

    @Test void queueingMoreWorkAndThenNeedingTheIdentityIsSupported() {
        for (Action needs : List.of(acks("a"), end("a"), new AbandonTransaction("a", true, 1_000)))
            assertThat(KafkaActorSession.deferredInitializationProblems(List.of(begin("a"), queue("a"), checkpoint(), queue("a"), needs))).as(needs.toString()).isEmpty();
        // another actor's synchronous work is its own
        assertThat(KafkaActorSession.deferredInitializationProblems(List.of(begin("a"), queue("a"), checkpoint(), new Produce("b", List.of(R), 1_000), acks("a")))).isEmpty();
    }

    @Test void actingOnTheProducerBeforeTheIdentityIsNeededIsRefused() {
        for (Action early : List.of(new Produce("a", List.of(R), 1_000), new NoAcks("a", 10), begin("a")))
            assertThat(KafkaActorSession.deferredInitializationProblems(List.of(begin("a"), queue("a"), checkpoint(), early, acks("a"))))
                    .as(early.getClass().getSimpleName()).singleElement().asString().startsWith("[not implemented]");
        // once an action needs the identity, the initialization has been taken and later actions are ordinary
        assertThat(KafkaActorSession.deferredInitializationProblems(List.of(begin("a"), queue("a"), checkpoint(), acks("a"), new NoAcks("a", 10)))).isEmpty();
    }
}
