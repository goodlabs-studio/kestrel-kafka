package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.GroupMember;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * The consumer group identity a group request carried is reported on its {@code RequestObserved},
 * read from the request and not made up (ADR-0006). Required of a backend that advertises
 * {@link ObservationCapabilities#GROUP_MEMBER}.
 *
 * <p>The independent evidence is what the client was told to be (the group id and the static
 * instance id the test configured) and the group protocol: the first JoinGroup of a member carries
 * the member id {@code ""}, the broker assigns one, and from then on every request of that member
 * carries the same one (a later JoinGroup too), with a generation of at least 1.
 */
public interface GroupMemberContract extends ObservationFixture {

    KafkaApiKey JOIN_GROUP = KafkaApiKey.of(11);
    KafkaApiKey SYNC_GROUP = KafkaApiKey.of(14);

    String GROUP = "contract-group";
    String INSTANCE = "contract-instance-1";

    @Test
    default void aStaticMemberCarriesItsGroupItsInstanceItsAssignedMemberIdAndGeneration() {
        assumeAdvertised(ObservationCapabilities.GROUP_MEMBER);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.runStaticGroupMember(session, GROUP, INSTANCE);

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            List<ScenarioEvent.RequestObserved> observed = probe.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .toList();

            List<ScenarioEvent.RequestObserved> joins =
                    observed.stream().filter(r -> r.api().equals(JOIN_GROUP)).toList();
            assertThat(joins).as("the member joined").isNotEmpty();
            for (ScenarioEvent.RequestObserved join : joins) {
                GroupMember member = join.groupMember()
                        .orElseThrow(() -> new AssertionError("a JoinGroup without its member: " + join));
                assertThat(member.groupId()).as("the group the client was configured with").isEqualTo(GROUP);
                assertThat(member.instanceId())
                        .as("the static instance id the client was configured with")
                        .contains(INSTANCE);
                assertThat(member.generation()).as("a JoinGroup carries no generation").isEmpty();
                assertThat(member.memberId()).as("a JoinGroup always carries a member id, possibly empty").isPresent();
            }
            assertThat(joins.get(0).groupMember().orElseThrow().memberId())
                    .as("the first JoinGroup of a member has no member id yet")
                    .contains("");

            List<GroupMember> syncs = observed.stream()
                    .filter(r -> r.api().equals(SYNC_GROUP))
                    .map(r -> r.groupMember()
                            .orElseThrow(() -> new AssertionError("a SyncGroup without its member: " + r)))
                    .toList();
            assertThat(syncs).as("the member synced").isNotEmpty();
            // A static member is given its id in the response to its first JoinGroup, so the id is first
            // seen on the requests that follow it.
            Optional<String> assigned = syncs.get(0).memberId();
            assertThat(assigned.orElseThrow()).as("the broker assigned a member id").isNotEmpty();
            for (ScenarioEvent.RequestObserved join : joins) {
                assertThat(join.groupMember().orElseThrow().memberId().orElseThrow())
                        .as("a JoinGroup carries no id yet, or the one assigned")
                        .isIn("", assigned.orElseThrow());
            }
            for (GroupMember sync : syncs) {
                assertThat(sync.groupId()).isEqualTo(GROUP);
                assertThat(sync.memberId()).as("the assigned member id").isEqualTo(assigned);
                assertThat(sync.instanceId()).contains(INSTANCE);
                assertThat(sync.generation().orElseThrow(() -> new AssertionError("a SyncGroup carries a generation")))
                        .as("the first generation of a group is 1")
                        .isGreaterThanOrEqualTo(1);
            }
        }
    }

    @Test
    default void aRequestThatIsNotAGroupRequestIsNeverGivenAMember() {
        assumeAdvertised(ObservationCapabilities.GROUP_MEMBER);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.sendRequest(session);

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            assertThat(probe.events())
                    .filteredOn(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .as("the Produce of the stimulus carries no group identity")
                    .isNotEmpty()
                    .allSatisfy(r -> assertThat(r.groupMember()).isEmpty());
        }
    }
}
