// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * Required of a backend that advertises {@code cluster.mutation.rehash-coordinators} (D1-07, DEC-D02): the
 * mapping from groups to coordinator brokers is recomputed for the whole cluster. It is the global
 * redistribution, so what it proves is global and no more: the coordinator mapping of the groups taken
 * together changes, and the mutation is accepted on a running cluster. It does not promise which group
 * moves where, and a backend must not offer it as the movement of one named group, which is a different
 * capability. The mapping is read as a client reads it, through the {@link CoordinatorView} the backend's
 * test class supplies.
 */
public interface CoordinatorRehashContract extends BackendContractFixture {

    CapabilityId REHASH_COORDINATORS = new CapabilityId("cluster.mutation.rehash-coordinators");

    /** How a client of the cluster learns which broker coordinates a group. */
    interface CoordinatorView {
        int coordinatorOf(ClusterSession session, String group);

        /** Which broker coordinates the share partition with this complete wire key, as a client reads it (FindCoordinator v6 of key type 2). */
        default int coordinatorOfShare(ClusterSession session, String wireKey) {
            throw new AssertionError("the test class supplies no way to read a share coordinator");
        }

        /** Which broker coordinates the transactions of {@code transactionalId}, as a client reads it (FindCoordinator of key type 1). */
        default int coordinatorOfTransaction(ClusterSession session, String transactionalId) {
            throw new AssertionError("the test class supplies no way to read a transaction coordinator");
        }
    }

    default Optional<CoordinatorView> coordinatorView() {
        return Optional.empty();
    }

    private void assumeAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(REHASH_COORDINATORS),
                "rehashing coordinators is not advertised, so its contract does not apply");
    }

    private CoordinatorView requireView() {
        return coordinatorView().orElseThrow(() -> new AssertionError(
                "the backend advertises rehash-coordinators but its test class supplies no CoordinatorView to prove it"));
    }

    private ClusterSpecification threeBrokers() {
        return new ClusterSpecification(3, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    }

    private static List<String> groups() {
        List<String> groups = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            groups.add("rehash-group-" + i);
        }
        return groups;
    }

    private static Map<String, Integer> mapping(CoordinatorView view, ClusterSession session) {
        Map<String, Integer> mapping = new LinkedHashMap<>();
        for (String group : groups()) {
            mapping.put(group, view.coordinatorOf(session, group));
        }
        return mapping;
    }

    @Test
    default void rehashingChangesTheCoordinatorsOfTheGroupsTakenTogether() {
        assumeAdvertised();
        CoordinatorView view = requireView();
        try (ClusterSession session = createBackend().start(threeBrokers())) {
            Map<String, Integer> before = mapping(view, session);

            session.mutations().execute(new ClusterMutation.RehashCoordinators());

            assertThat(mapping(view, session)).as("the coordinator of each group, after the rehash")
                    .isNotEqualTo(before);
        }
    }

    @Test
    default void everyCoordinatorIsStillABrokerOfTheCluster() {
        assumeAdvertised();
        CoordinatorView view = requireView();
        try (ClusterSession session = createBackend().start(threeBrokers())) {
            session.mutations().execute(new ClusterMutation.RehashCoordinators());

            assertThat(mapping(view, session).values()).allMatch(broker -> broker >= 0 && broker < 3);
        }
    }
}
