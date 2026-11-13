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

    KafkaApiKey CONSUMER_GROUP_HEARTBEAT = KafkaApiKey.of(68);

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

    /**
     * The consumer protocol of KIP-848 has no generation: its member carries an epoch, 0 in the
     * heartbeat that joins and positive once it is assigned. The two are never interchangeable, so a
     * request of this protocol reports an epoch and no generation.
     */
    @Test
    default void aMemberOfTheConsumerProtocolCarriesItsMemberEpochAndNoGeneration() {
        assumeAdvertised(ObservationCapabilities.GROUP_MEMBER);
        requireObservation();
        ObservationTraffic traffic = requireTraffic();

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            traffic.runConsumerProtocolMember(session, GROUP);

            long boundary = traffic.lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout())).isTrue();
            List<GroupMember> heartbeats = probe.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .filter(r -> r.api().equals(CONSUMER_GROUP_HEARTBEAT))
                    .map(r -> r.groupMember().orElseThrow(() ->
                            new AssertionError("a ConsumerGroupHeartbeat without its member: " + r)))
                    .toList();
            assertThat(heartbeats).as("the member heartbeated").hasSizeGreaterThanOrEqualTo(2);
            for (GroupMember heartbeat : heartbeats) {
                assertThat(heartbeat.groupId()).isEqualTo(GROUP);
                assertThat(heartbeat.generation()).as("the consumer protocol has no classic generation").isEmpty();
                assertThat(heartbeat.memberEpoch()).as("it carries an epoch").isPresent();
                assertThat(heartbeat.memberId()).as("a heartbeat always carries a member id, possibly empty").isPresent();
            }
            // The heartbeat that joins may not have an id yet; every one after it names the same member.
            List<String> ids = heartbeats.subList(1, heartbeats.size()).stream()
                    .map(h -> h.memberId().orElseThrow())
                    .toList();
            assertThat(ids).as("once joined, every heartbeat names the same non-empty member id")
                    .allSatisfy(id -> assertThat(id).isNotEmpty())
                    .containsOnly(ids.get(0));
            assertThat(heartbeats.get(0).memberEpoch()).as("the heartbeat that joins has epoch 0").hasValue(0);
            List<Integer> epochs = heartbeats.stream().map(h -> h.memberEpoch().getAsInt()).toList();
            assertThat(epochs).as("once assigned the member holds a positive epoch").anyMatch(e -> e > 0);
            // -1 (and -2 for a static member) is the epoch of the heartbeat that leaves; it can only be the
            // last one, which is what a consumer sends when it is closed.
            assertThat(epochs.subList(0, epochs.size() - 1))
                    .as("only the last heartbeat may leave")
                    .allSatisfy(e -> assertThat(e).isGreaterThanOrEqualTo(0));
            assertThat(epochs.get(epochs.size() - 1)).as("the last heartbeat holds an epoch or leaves").isGreaterThanOrEqualTo(-2);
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
