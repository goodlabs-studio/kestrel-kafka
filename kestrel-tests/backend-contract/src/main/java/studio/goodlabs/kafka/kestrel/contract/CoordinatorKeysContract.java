// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.DetailRequest;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.CoordinatorKeys;
import studio.goodlabs.kafka.kestrel.domain.event.RequestDetails;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The coordinator keys a FindCoordinator carried, with the key type the wire holds, are reported on its
 * {@code RequestObserved} (ADR-0006, amendment of #56). Required of a backend that advertises
 * {@link ObservationCapabilities#COORDINATOR_KEYS}.
 *
 * <p>The independent evidence is the request itself, written by hand with the Apache Kafka client's message classes
 * ({@link DetailRequest#carries()}), and an unmodified consumer's own lookup of the group it was configured with.
 */
public interface CoordinatorKeysContract extends RequestDetailsFixture {

    @Test
    default void aGroupLookupCarriesItsKeyAndTheGroupKeyType() {
        assumeAdvertised(ObservationCapabilities.COORDINATOR_KEYS);

        assertThat(detailsOf(DetailRequest.FIND_COORDINATOR_V1_GROUP).coordinatorKeys())
                .as("the one key of the request and key type 0, as the wire holds them")
                .isEqualTo(DetailRequest.FIND_COORDINATOR_V1_GROUP.carries().coordinatorKeys())
                .hasValueSatisfying(keys -> assertThat(keys.keyType()).hasValue(CoordinatorKeys.GROUP));
    }

    @Test
    default void aTransactionLookupIsToldFromAGroupLookupByItsKeyType() {
        assumeAdvertised(ObservationCapabilities.COORDINATOR_KEYS);

        List<ScenarioEvent.RequestObserved> observed =
                observedFor(DetailRequest.FIND_COORDINATOR_V1_GROUP, DetailRequest.FIND_COORDINATOR_V3_TRANSACTION);

        assertThat(observed.get(1).details().coordinatorKeys())
                .isEqualTo(DetailRequest.FIND_COORDINATOR_V3_TRANSACTION.carries().coordinatorKeys())
                .hasValueSatisfying(keys -> assertThat(keys.keyType()).hasValue(CoordinatorKeys.TRANSACTION));
        assertThat(observed.get(0).details().coordinatorKeys())
                .as("two requests with different keys are distinguishable")
                .isNotEqualTo(observed.get(1).details().coordinatorKeys());
    }

    @Test
    default void aVersionThatHasNoKeyTypeReportsNoneAndNotTheGroupType() {
        assumeAdvertised(ObservationCapabilities.COORDINATOR_KEYS);

        CoordinatorKeys keys = detailsOf(DetailRequest.FIND_COORDINATOR_V0_GROUP).coordinatorKeys()
                .orElseThrow(() -> new AssertionError("a version 0 lookup still names its key"));

        assertThat(keys.keyType()).as("version 0 has no key type on the wire, so none is reported, which is not 0").isEmpty();
        assertThat(keys.keys()).containsExactly("detail-group-a");
        assertThat(keys.truncated()).isFalse();
    }

    @Test
    default void aBatchedLookupCarriesEveryKeyInWireOrderUnderItsType() {
        assumeAdvertised(ObservationCapabilities.COORDINATOR_KEYS);

        List<ScenarioEvent.RequestObserved> observed = observedFor(
                DetailRequest.FIND_COORDINATOR_V4_TWO_GROUPS, DetailRequest.FIND_COORDINATOR_V4_TWO_TRANSACTIONS);

        assertThat(observed.get(0).details().coordinatorKeys())
                .isEqualTo(DetailRequest.FIND_COORDINATOR_V4_TWO_GROUPS.carries().coordinatorKeys());
        assertThat(observed.get(0).details().coordinatorKeys().orElseThrow().keys())
                .as("in the order the request named them, not sorted")
                .containsExactly("detail-group-b", "detail-group-a");
        assertThat(observed.get(1).details().coordinatorKeys())
                .isEqualTo(DetailRequest.FIND_COORDINATOR_V4_TWO_TRANSACTIONS.carries().coordinatorKeys());
        assertThat(observed.get(1).details().coordinatorKeys().orElseThrow().keyType())
                .as("the same shape of request for transactional ids is not a group lookup")
                .hasValue(CoordinatorKeys.TRANSACTION);
    }

    @Test
    default void aRequestThatIsNotAFindCoordinatorCarriesNoKeys() {
        assumeAdvertised(ObservationCapabilities.COORDINATOR_KEYS);

        List<ScenarioEvent.RequestObserved> observed = observedFor(
                DetailRequest.PRODUCE_ACKS_ALL, DetailRequest.END_TXN_COMMIT, DetailRequest.METADATA_TWO_TOPICS,
                DetailRequest.OFFSET_FETCH_V8_TWO_GROUPS, DetailRequest.LEAVE_GROUP_V3);

        assertThat(observed).allSatisfy(r -> assertThat(r.details().coordinatorKeys())
                .as("%s has no coordinator key, so none is reported (not an empty list)", r.api())
                .isEmpty());
    }

    @Test
    default void anUnmodifiedConsumersLookupNamesTheGroupItWasConfiguredWith() {
        assumeAdvertised(ObservationCapabilities.COORDINATOR_KEYS);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.runStaticGroupMember(session, GroupMemberContract.GROUP, GroupMemberContract.INSTANCE);

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            List<ScenarioEvent.RequestObserved> lookups = probe.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> r.api().value() == 10)
                    .toList();
            assertThat(lookups).as("the consumer looked up its group coordinator").isNotEmpty();
            assertThat(lookups).allSatisfy(lookup -> assertThat(lookup.details().coordinatorKeys())
                    .as("every lookup names its key, read from the request")
                    .isPresent());
            assertThat(lookups).anySatisfy(lookup -> {
                CoordinatorKeys keys = lookup.details().coordinatorKeys().orElseThrow();
                assertThat(keys.keys()).contains(GroupMemberContract.GROUP);
                assertThat(keys.keyType()).as("a consumer asks for a group coordinator").hasValue(CoordinatorKeys.GROUP);
            });
        }
    }

    /** A lookup that names thousands of keys produces a bounded event: a prefix, marked truncated, never offered as complete. */
    @Test
    default void aLookupNamingThousandsOfKeysReportsABoundedPrefixAndSaysItWasCut() {
        assumeAdvertised(ObservationCapabilities.COORDINATOR_KEYS);

        CoordinatorKeys keys = detailsOf(DetailRequest.FIND_COORDINATOR_V4_MANY_GROUPS).coordinatorKeys()
                .orElseThrow(() -> new AssertionError("a lookup that names keys reports them, bounded"));

        List<String> named = DetailRequest.FIND_COORDINATOR_V4_MANY_GROUPS.carries().coordinatorKeys().orElseThrow().keys();
        assertThat(keys.truncated()).isTrue();
        assertThat(keys.completeKeys()).as("a cut list is never offered as complete").isEmpty();
        assertThat(keys.keys()).isNotEmpty().hasSizeLessThanOrEqualTo(RequestDetails.MAX_LIST_ENTRIES);
        assertThat(keys.keys()).as("the first keys named, none shortened or reordered")
                .isEqualTo(named.subList(0, keys.keys().size()));
        assertThat(keys.keyType()).as("the key type is still what the wire held").hasValue(CoordinatorKeys.GROUP);
    }
}
