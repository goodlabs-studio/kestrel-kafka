// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.in.ClusterHandle;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutationResult;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterRequest;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * A result-bearing mutation on the handle: the same conflict guard as the plain mutation, a per-kind result capability required
 * before anything is sent, the allocated identity preserved (zero included), and no guessed or mismatched result ever a success.
 */
class ClusterHandleMutationResultTest {
    private static final CapabilityId ADD_RESULT = new CapabilityId("cluster.mutation.result.add-broker");
    private final RecordingBackend backend = new RecordingBackend();

    private ClusterHandle open(CapabilityId... advertised) {
        backend.sessionCapabilities = BackendCapabilities.of(advertised);
        return new ClusterOpeningService(backend, CompatibilityRegistry.knowingNothing())
                .open(ClusterRequest.of(new ClusterSpecification(2, List.of(new TopicSpec("orders", 1)), KafkaTarget.of(3, 7))))
                .opened().orElseThrow();
    }

    private static ClusterMutation add() { return new ClusterMutation.AddBroker(java.util.OptionalInt.empty(), false); }

    @Test void theAllocatedIdentityIsReturnedAndZeroIsARealIdentity() {
        var handle = open(ADD_RESULT);
        backend.resultScript = m -> new ClusterMutationResult.BrokerAdded(new BrokerId(0));
        var result = handle.mutations().executeWithResult(add());
        assertThat(result).isEqualTo(new ClusterMutationResult.BrokerAdded(new BrokerId(0)));
        assertThat(backend.mutationsReceived).hasSize(1);
    }

    @Test void aSessionThatDoesNotAdvertiseTheResultRefusesBeforeAnythingIsSentOrRecorded() {
        var handle = open();
        backend.resultScript = m -> new ClusterMutationResult.BrokerAdded(new BrokerId(7));
        assertThatThrownBy(() -> handle.mutations().executeWithResult(add())).isInstanceOfSatisfying(BackendError.CapabilityMissing.class,
                e -> assertThat(e.missing()).containsExactly(ADD_RESULT));
        assertThat(backend.mutationsReceived).as("no mutation was sent, and no result was guessed").isEmpty();
        // No conflict was recorded either: the plain mutation is still free to run.
        handle.mutations().execute(add());
        assertThat(backend.mutationsReceived).hasSize(1);
    }

    @Test void aBackendWithoutResultSupportRefusesRatherThanRunningAndGuessing() {
        var handle = open(ADD_RESULT); // advertised, but this double's port does not implement the call
        backend.resultScript = null;
        assertThatThrownBy(() -> handle.mutations().executeWithResult(add())).isInstanceOf(BackendError.CapabilityMissing.class);
        assertThat(backend.mutationsReceived).isEmpty();
    }

    @Test void aResultOfAnotherKindIsAnUnknownEffectAndHoldsTheSameBoundaryAsAnUnresolvedMutation() {
        var handle = open(ADD_RESULT);
        backend.resultScript = m -> new ClusterMutationResult.Applied("remove-broker");
        assertThatThrownBy(() -> handle.mutations().executeWithResult(add())).isInstanceOf(BackendError.Unresolved.class);
        // Never retried automatically, and a conflicting mutation is refused on the same boundary.
        assertThatThrownBy(() -> handle.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(1))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("unresolved");
        assertThat(backend.mutationsReceived).hasSize(1);
    }

    @Test void aMalformedAcknowledgedResultIsAnUnknownEffectThatHoldsTheBoundaryAndForbidsAConflictingMutationOrRetry() {
        var handle = open(ADD_RESULT);
        // What an adapter that decodes an acknowledged answer throws when the effect is invalid, e.g. a negative broker id.
        backend.resultScript = m -> new ClusterMutationResult.BrokerAdded(new BrokerId(-1));
        assertThatThrownBy(() -> handle.mutations().executeWithResult(add())).isInstanceOf(BackendError.Unresolved.class);
        assertThatThrownBy(() -> handle.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(1))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("unresolved");
        assertThatThrownBy(() -> handle.mutations().executeWithResult(add())).as("never retried automatically")
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("unresolved");
        assertThat(backend.mutationsReceived).hasSize(1);
    }

    @Test void anUnresolvedEffectIsNeverTurnedIntoAResult() {
        var handle = open(ADD_RESULT);
        var unknown = new BackendError.Unresolved("executing mutation", BackendError.Unresolved.Cause.TIMEOUT, "no answer", null);
        backend.resultScript = m -> { throw unknown; };
        assertThatThrownBy(() -> handle.mutations().executeWithResult(add())).isSameAs(unknown);
        assertThatThrownBy(() -> handle.mutations().executeWithResult(add())).isInstanceOf(IllegalStateException.class);
    }

    @Test void theResultTypesRefuseAnAddThatClaimsNoIdentity() {
        assertThatThrownBy(() -> new ClusterMutationResult.Applied("add-broker")).isInstanceOf(IllegalArgumentException.class);
        assertThat(Set.of(new ClusterMutationResult.Applied("create-topic").kind())).containsExactly("create-topic");
    }
}
