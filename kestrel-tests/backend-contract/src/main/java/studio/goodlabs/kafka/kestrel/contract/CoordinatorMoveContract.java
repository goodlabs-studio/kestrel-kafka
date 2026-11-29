// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * Required of a backend that advertises {@code cluster.mutation.move-group-coordinator} or
 * {@code cluster.mutation.move-transaction-coordinator} (ADR-0015 amendment "coordinator moves", D1-07, DEC-D02): the coordinator
 * of <b>one</b> group or transactional id changes and no other key's does, which is what the global rehash
 * ({@link CoordinatorRehashContract}) is not and is never substituted for.
 *
 * <ul>
 *   <li>Given a cluster of three brokers and a set of keys, when one key's coordinator is moved without a destination, then a client
 *       that asks learns that the key is coordinated by the next broker (by id, wrapping) after the one that coordinated it, and the
 *       coordinator of every other key is where it was;
 *   <li>when a destination is named, the key is coordinated by exactly that broker;
 *   <li>a destination that already coordinates the key, and a broker the cluster does not have, are refused (invalid, not found) and
 *       change nothing: a move that would move nothing is never a no-op.
 * </ul>
 */
public interface CoordinatorMoveContract extends BackendContractFixture {

    CapabilityId MOVE_GROUP_COORDINATOR = new CapabilityId("cluster.mutation.move-group-coordinator");
    CapabilityId MOVE_TRANSACTION_COORDINATOR = new CapabilityId("cluster.mutation.move-transaction-coordinator");

    /** The view of coordinators the backend's test class supplies (the one of {@link CoordinatorRehashContract}). */
    default Optional<CoordinatorRehashContract.CoordinatorView> moveCoordinatorView() {
        return Optional.empty();
    }

    private ClusterSpecification threeBrokers() {
        return new ClusterSpecification(3, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    }

    private void prove(CapabilityId capability, String label,
            BiFunction<CoordinatorRehashContract.CoordinatorView, ClusterSession, BiFunction<Integer, String, Integer>> reader,
            Function<String, ClusterMutation> next, BiFunction<String, Integer, ClusterMutation> to) {
        Assumptions.assumeTrue(createBackend().capabilities().supports(capability), label + " is not advertised, so its contract does not apply");
        CoordinatorRehashContract.CoordinatorView view = moveCoordinatorView().orElseThrow(() -> new AssertionError(
                "the backend advertises " + capability + " but its test class supplies no CoordinatorView to prove it"));
        try (ClusterSession session = createBackend().start(threeBrokers())) {
            BiFunction<Integer, String, Integer> read = reader.apply(view, session);
            List<String> keys = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                keys.add("move-key-" + i);
            }
            Map<String, Integer> before = new LinkedHashMap<>();
            keys.forEach(k -> before.put(k, read.apply(0, k)));
            String moved = keys.get(3);

            session.mutations().execute(next.apply(moved));

            Map<String, Integer> after = new LinkedHashMap<>();
            keys.forEach(k -> after.put(k, read.apply(0, k)));
            assertThat(after.get(moved)).as("%s: the moved key is coordinated by the next broker after %d", label, before.get(moved))
                    .isEqualTo((before.get(moved) + 1) % 3);
            Map<String, Integer> others = new LinkedHashMap<>(after);
            others.remove(moved);
            Map<String, Integer> othersBefore = new LinkedHashMap<>(before);
            othersBefore.remove(moved);
            assertThat(others).as("%s: no other key's coordinator moved", label).isEqualTo(othersBefore);

            int destination = (after.get(moved) + 1) % 3;
            session.mutations().execute(to.apply(moved, destination));
            assertThat(read.apply(0, moved)).as("%s: the destination that was named", label).isEqualTo(destination);

            assertThatThrownBy(() -> session.mutations().execute(to.apply(moved, destination)))
                    .as("%s: a destination that already coordinates the key moves nothing", label)
                    .isInstanceOf(BackendError.InvalidArgument.class);
            assertThatThrownBy(() -> session.mutations().execute(to.apply(moved, 9)))
                    .as("%s: a broker the cluster does not have", label)
                    .isInstanceOf(BackendError.NotFound.class);
            assertThat(read.apply(0, moved)).as("%s: a refused move changes nothing", label).isEqualTo(destination);
        }
    }

    @Test
    default void aGroupCoordinatorMovesAloneToTheNextBrokerOrTheOneNamed() {
        prove(MOVE_GROUP_COORDINATOR, "move-group-coordinator",
                (view, session) -> (unused, key) -> view.coordinatorOf(session, key),
                ClusterMutation.MoveGroupCoordinator::of,
                (key, broker) -> new ClusterMutation.MoveGroupCoordinator(key, Optional.of(new BrokerId(broker))));
    }

    @Test
    default void aTransactionCoordinatorMovesAloneToTheNextBrokerOrTheOneNamed() {
        prove(MOVE_TRANSACTION_COORDINATOR, "move-transaction-coordinator",
                (view, session) -> (unused, key) -> view.coordinatorOfTransaction(session, key),
                ClusterMutation.MoveTransactionCoordinator::of,
                (key, broker) -> new ClusterMutation.MoveTransactionCoordinator(key, Optional.of(new BrokerId(broker))));
    }
}
