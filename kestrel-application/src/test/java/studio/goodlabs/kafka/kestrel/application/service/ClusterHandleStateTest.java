// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * B4b (#62): the cluster handle reads a state witness as a composition of the session's existing port (ADR-0014): it
 * adds no semantics, so a kind the session does not advertise is refused and never answered, and after the release it
 * throws Closed like every other port accessor.
 */
class ClusterHandleStateTest {

    private static final ClusterSpecification SPEC =
            new ClusterSpecification(1, List.of(new TopicSpec("t", 1)), KafkaTarget.of(3, 7));
    private static final TopicPartition TP = new TopicPartition("t", 0);

    private final ScriptedCluster cluster = new ScriptedCluster();
    private ClusterHandle handle;

    private ClusterHandle open() {
        handle = new ClusterOpeningService(cluster, CompatibilityRegistry.knowingNothing())
                .open(ClusterRequest.of(SPEC))
                .opened()
                .orElseThrow();
        return handle;
    }

    @AfterEach
    void release() {
        if (handle != null) {
            handle.close();
        }
    }

    @Test
    void givenASessionThatAnswersStateQueries_whenTheHandleIsAsked_thenItReturnsTheSessionsWitnessUnchanged() {
        StateSnapshot scripted = new StateSnapshot(
                new StateQuery.PartitionOffsets(Set.of(TP)),
                new StateAnswer.Present(new StateValue.PartitionOffsetsValue(
                        java.util.Map.of(TP, new StateValue.PartitionOffset(0, 3, OptionalLong.empty())))),
                OptionalLong.of(7),
                ConsistencyGuarantee.AT_LEAST_FRONTIER,
                "scripted");
        cluster.stateScript = request -> scripted;
        open();

        StateSnapshot read = handle.state()
                .snapshot(new StateRequest(new StateQuery.PartitionOffsets(Set.of(TP)), ConsistencyGuarantee.AT_LEAST_FRONTIER));

        assertThat(read).isSameAs(scripted);
    }

    @Test
    void givenASessionThatAdvertisesNoStateInspection_whenTheHandleIsAsked_thenItIsCapabilityMissingNeverAnEmptyWitness() {
        open();

        assertThatThrownBy(() -> handle.state().snapshot(StateRequest.unordered(StateQuery.CommittedOffsets.allOf("g"))))
                .isInstanceOf(BackendError.CapabilityMissing.class);
    }

    @Test
    void givenAReleasedHandle_whenStateIsRequested_thenItIsClosedAndTheSessionIsNotAsked() {
        cluster.stateScript = request -> {
            throw new AssertionError("a released session must not be read");
        };
        open();
        handle.close();

        assertThatThrownBy(() -> handle.state()).isInstanceOf(BackendError.Closed.class);
        assertThat(cluster.only().operations()).noneMatch(op -> op.startsWith("state:"));
    }

    @Test
    void aHandleImplementedOutsideTheLibraryThrowsCapabilityMissingRatherThanReadingNothing() {
        ClusterHandle bare = new ClusterHandle() {
            public studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSessionId id() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints bootstrapEndpoints() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities capabilities() {
                return null;
            }

            public java.util.Optional<studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility> compatibility() {
                return java.util.Optional.empty();
            }

            public studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle faults() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.application.port.in.ClusterSpi spi() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort mutations() {
                return null;
            }

            public studio.goodlabs.kafka.kestrel.application.port.out.ClusterObservationPort observations() {
                return null;
            }

            public void close() {}
        };

        assertThatThrownBy(bare::state).isInstanceOf(BackendError.CapabilityMissing.class);
    }
}
