// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.OptionalInt;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * Required of a backend that advertises {@code cluster.mutation.result.<kind>}: a mutation asked for its result reports the effect the
 * backend itself established, once the mutation took effect. For add-broker that is the identity actually allocated, broker zero
 * included, never a guess about the next free id; the other kinds report {@code Applied}. A kind the backend does not advertise is
 * refused before any change. A result is the backend's report, not an independent witness.
 */
public interface MutationResultContract extends ObservationFixture {

    private static CapabilityId result(String kind) {
        return new CapabilityId("cluster.mutation.result." + kind);
    }

    CapabilityId ADD_BROKER = result("add-broker");
    CapabilityId REMOVE_BROKER = result("remove-broker");
    CapabilityId CREATE_TOPIC = result("create-topic");
    CapabilityId DELETE_TOPIC = result("delete-topic");
    CapabilityId MOVE_LEADER = result("move-leader");

    private ClusterSpecification twoBrokers() {
        return new ClusterSpecification(2, java.util.List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    }

    private static void advertised(ClusterSession session, CapabilityId id) {
        Assumptions.assumeTrue(session.runtimeCapabilities().supports(id), id.value() + " is not advertised");
    }

    @Test
    default void anAddedBrokerReportsTheIdentityItActuallyAllocatedIncludingZero() {
        try (ClusterSession session = createBackend().start(twoBrokers())) {
            advertised(session, ADD_BROKER);
            var next = session.mutations().executeWithResult(new ClusterMutation.AddBroker(OptionalInt.empty(), false));
            assertThat(next).isInstanceOf(ClusterMutationResult.BrokerAdded.class);
            assertThat(((ClusterMutationResult.BrokerAdded) next).brokerId().value()).as("the next free identity, as allocated").isEqualTo(2);
            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(0)));
            var zero = session.mutations().executeWithResult(new ClusterMutation.AddBroker(OptionalInt.of(0), false));
            assertThat(zero).as("zero is a real identity, not an absent one").isEqualTo(new ClusterMutationResult.BrokerAdded(new BrokerId(0)));
        }
    }

    @Test
    default void theOtherKindsReportAppliedOnlyAfterTheirEffect() {
        try (ClusterSession session = createBackend().start(twoBrokers())) {
            if (session.runtimeCapabilities().supports(CREATE_TOPIC)) {
                assertThat(session.mutations().executeWithResult(new ClusterMutation.CreateTopic(new TopicSpec("made", 1))))
                        .isEqualTo(new ClusterMutationResult.Applied("create-topic"));
                // The effect is real: repeating the creation is refused as existing.
                assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.CreateTopic(new TopicSpec("made", 1))))
                        .isInstanceOf(BackendError.AlreadyExists.class);
                if (session.runtimeCapabilities().supports(DELETE_TOPIC)) {
                    assertThat(session.mutations().executeWithResult(new ClusterMutation.DeleteTopic("made")))
                            .isEqualTo(new ClusterMutationResult.Applied("delete-topic"));
                }
            }
            if (session.runtimeCapabilities().supports(MOVE_LEADER)) {
                assertThat(session.mutations().executeWithResult(new ClusterMutation.MoveLeader(new TopicPartition("contract-topic", 0), new BrokerId(1))))
                        .isEqualTo(new ClusterMutationResult.Applied("move-leader"));
            }
            if (session.runtimeCapabilities().supports(REMOVE_BROKER)) {
                assertThat(session.mutations().executeWithResult(new ClusterMutation.RemoveBroker(new BrokerId(1))))
                        .isEqualTo(new ClusterMutationResult.Applied("remove-broker"));
            }
        }
    }

    @Test
    default void aKindWithoutAResultCapabilityIsRefusedBeforeAnyChange() {
        try (ClusterSession session = createBackend().start(twoBrokers())) {
            Assumptions.assumeTrue(session.runtimeCapabilities().supports(ADD_BROKER) || session.runtimeCapabilities().supports(CREATE_TOPIC),
                    "no result capability advertised");
            assertThatThrownBy(() -> session.mutations().executeWithResult(new ClusterMutation.CompactLogs()))
                    .isInstanceOf(BackendError.CapabilityMissing.class);
        }
    }
}
