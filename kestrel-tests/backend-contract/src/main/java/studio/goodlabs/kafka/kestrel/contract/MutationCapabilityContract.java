// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * Required of a backend that advertises {@link CoreCapabilities#CLUSTER_MUTATION}, which says only that
 * the mutation port exists: what it can do is one {@code cluster.mutation.<kind>} capability per kind,
 * each proven by its own contract. So a backend may mutate topics without moving leaders, or the other
 * way round, and this contract asks of it only that the kinds it does not advertise are refused, with the
 * capability that is missing, instead of being ignored. That a kind is never advertised without the general
 * capability is enforced by {@link HonestyCheck}, which runs even when this contract is not implemented.
 */
public interface MutationCapabilityContract extends BackendContractFixture {

    /** One mutation of every kind there is. */
    private static List<ClusterMutation> everyKind() {
        return List.of(
                new ClusterMutation.MoveLeader(new TopicPartition("contract-topic", 0), new BrokerId(0)),
                new ClusterMutation.CreateTopic(new TopicSpec("refused", 1)),
                new ClusterMutation.DeleteTopic("refused"),
                ClusterMutation.AddBroker.next(),
                new ClusterMutation.RemoveBroker(new BrokerId(0)),
                new ClusterMutation.ExpandPartitions("refused", 2),
                new ClusterMutation.AdvanceLogStart(new TopicPartition("contract-topic", 0), 0),
                new ClusterMutation.RehashCoordinators());
    }

    private static CapabilityId kindCapability(ClusterMutation mutation) {
        return new CapabilityId("cluster.mutation." + mutation.kind());
    }

    private void assumeMutationAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.CLUSTER_MUTATION),
                "cluster mutation is not advertised, so its contract does not apply");
    }

    @Test
    default void theGeneralMutationCapabilityIsBackedByAtLeastOneKind() {
        assumeMutationAdvertised();
        var capabilities = createBackend().capabilities();

        assertThat(everyKind()).as("kinds advertised next to cluster.mutation")
                .anyMatch(kind -> capabilities.supports(kindCapability(kind)));
    }

    @Test
    default void aKindTheBackendDoesNotAdvertiseIsRefusedNamingItNotIgnored() {
        assumeMutationAdvertised();
        var capabilities = createBackend().capabilities();

        for (ClusterMutation kind : everyKind()) {
            CapabilityId capability = kindCapability(kind);
            if (capabilities.supports(capability)) {
                continue;
            }
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                try {
                    session.mutations().execute(kind);
                    throw new AssertionError(capability + " is not advertised, yet " + kind + " was accepted");
                } catch (BackendError.CapabilityMissing refused) {
                    assertThat(refused.missing()).as("what is missing for %s", kind).contains(capability);
                }
            }
        }
    }
}
