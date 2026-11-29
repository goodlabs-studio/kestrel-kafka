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
import studio.goodlabs.kafka.kestrel.domain.event.RequestGroups;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The consumer groups an OffsetFetch and a LeaveGroup named are reported on their {@code RequestObserved} (ADR-0006,
 * amendment of #56). Required of a backend that advertises {@link ObservationCapabilities#GROUPS}. It does not widen
 * {@link ObservationCapabilities#GROUP_MEMBER}, which reports the member identity of the group requests that have one and
 * none for a LeaveGroup from version 3.
 *
 * <p>The independent evidence is the request itself ({@link DetailRequest#carries()}) and an unmodified consumer's own
 * OffsetFetch for the group it was configured with.
 */
public interface RequestGroupsContract extends RequestDetailsFixture {

    @Test
    default void anOffsetFetchBeforeVersion8CarriesItsGroup() {
        assumeAdvertised(ObservationCapabilities.GROUPS);

        assertThat(detailsOf(DetailRequest.OFFSET_FETCH_V7_GROUP).groups())
                .isEqualTo(DetailRequest.OFFSET_FETCH_V7_GROUP.carries().groups());
    }

    @Test
    default void anOffsetFetchFromVersion8CarriesEveryGroupInWireOrder() {
        assumeAdvertised(ObservationCapabilities.GROUPS);

        RequestGroups groups = detailsOf(DetailRequest.OFFSET_FETCH_V8_TWO_GROUPS).groups()
                .orElseThrow(() -> new AssertionError("a batched OffsetFetch names its groups"));

        assertThat(groups.groups()).as("in the order named, none merged and none left out")
                .containsExactly("detail-group-b", "detail-group-a");
        assertThat(groups.truncated()).isFalse();
    }

    @Test
    default void aLeaveGroupCarriesItsGroupInEveryVersionIncludingTheOnesThatNameSeveralMembers() {
        assumeAdvertised(ObservationCapabilities.GROUPS);

        List<ScenarioEvent.RequestObserved> observed = observedFor(DetailRequest.LEAVE_GROUP_V2, DetailRequest.LEAVE_GROUP_V3);

        assertThat(observed.get(0).details().groups()).isEqualTo(DetailRequest.LEAVE_GROUP_V2.carries().groups());
        assertThat(observed.get(1).details().groups())
                .as("version 3 names a list of members and the group, which is reported")
                .isEqualTo(DetailRequest.LEAVE_GROUP_V3.carries().groups());
        assertThat(observed.get(1).groupMember())
                .as("what group-member covers is unchanged: it reports no identity for a LeaveGroup of several members")
                .isEmpty();
    }

    @Test
    default void aRequestThatIsNeitherAnOffsetFetchNorALeaveGroupCarriesNoGroups() {
        assumeAdvertised(ObservationCapabilities.GROUPS);

        List<ScenarioEvent.RequestObserved> observed = observedFor(
                DetailRequest.PRODUCE_ACKS_ALL, DetailRequest.END_TXN_COMMIT, DetailRequest.METADATA_TWO_TOPICS,
                DetailRequest.FIND_COORDINATOR_V4_TWO_GROUPS);

        assertThat(observed).allSatisfy(r -> assertThat(r.details().groups())
                .as("%s names no group of this kind, so none is reported (a FindCoordinator's key is not one)", r.api())
                .isEmpty());
    }

    @Test
    default void anUnmodifiedConsumersOffsetFetchNamesTheGroupItWasConfiguredWith() {
        assumeAdvertised(ObservationCapabilities.GROUPS);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.runStaticGroupMember(session, GroupMemberContract.GROUP, GroupMemberContract.INSTANCE);

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            List<ScenarioEvent.RequestObserved> fetches = probe.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> r.api().value() == 9)
                    .toList();
            assertThat(fetches).as("the member asked for its committed offsets").isNotEmpty();
            assertThat(fetches).allSatisfy(fetch -> assertThat(fetch.details().groups())
                    .as("every OffsetFetch names the group, read from the request")
                    .hasValueSatisfying(groups -> assertThat(groups.groups()).containsExactly(GroupMemberContract.GROUP)));
        }
    }
}
