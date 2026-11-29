// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
    KafkaApiKey OFFSET_COMMIT = KafkaApiKey.of(8);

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

            diagnosing(probe, observed, () -> {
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
                // The commit's field is a generation under the classic protocol and a member epoch under the
                // consumer protocol, and the request does not say which. The classic member of this test
                // knows its generation from its SyncGroup; the observation must carry the value as the
                // ambiguous one, and claim to be neither.
                List<GroupMember> commits = observed.stream()
                        .filter(r -> r.api().equals(OFFSET_COMMIT))
                        .map(r -> r.groupMember().orElseThrow(() ->
                                new AssertionError("an OffsetCommit without its member: " + r)))
                        .toList();
                assertThat(commits).as("the member committed").isNotEmpty();
                for (GroupMember commit : commits) {
                    assertThat(commit.generationOrMemberEpoch())
                            .as("the commit carries the same number as the SyncGroup, as the ambiguous value")
                            .hasValue(syncs.get(0).generation().getAsInt());
                    assertThat(commit.generation()).as("not claimed to be a classic generation").isEmpty();
                    assertThat(commit.memberEpoch()).as("nor a KIP-848 member epoch").isEmpty();
                }
            });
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
            List<ScenarioEvent.RequestObserved> observed = probe.events().stream()
                    .filter(ScenarioEvent.RequestObserved.class::isInstance)
                    .map(ScenarioEvent.RequestObserved.class::cast)
                    .toList();
            diagnosing(probe, observed, () -> {
                List<GroupMember> heartbeats = observed.stream()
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
            });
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

    /**
     * Runs {@code assertions} and, if one fails, says what the trace actually held: every group
     * request with its API, version, member, instance, generation and epoch, whether the stream ended,
     * and any error of the subscription. A failure that cannot be reproduced has to be explainable from
     * its message. The assertions are never retried: a contract that fails once has failed.
     */
    private void diagnosing(ObservationProbe probe, List<ScenarioEvent.RequestObserved> observed, Runnable assertions) {
        try {
            assertions.run();
        } catch (AssertionError failure) {
            StringBuilder what = new StringBuilder(String.valueOf(failure.getMessage()));
            what.append("\n--- what the trace held ---");
            observed.stream().filter(r -> r.groupMember().isPresent()).forEach(r -> {
                GroupMember m = r.groupMember().orElseThrow();
                what.append("\n  ").append(r.requestId().value()).append(" api=").append(r.api().value())
                        .append(" v").append(r.version()).append(" group=").append(m.groupId())
                        .append(" member=").append(m.memberId().map(id -> "'" + id + "'").orElse("<absent>"))
                        .append(" instance=").append(m.instanceId().orElse("<absent>"))
                        .append(" generation=").append(m.generation().isPresent() ? m.generation().getAsInt() : "<absent>")
                        .append(" epoch=").append(m.memberEpoch().isPresent() ? m.memberEpoch().getAsInt() : "<absent>")
                        .append(" generationOrEpoch=")
                        .append(m.generationOrMemberEpoch().isPresent() ? m.generationOrMemberEpoch().getAsInt() : "<absent>");
            });
            what.append("\n  group requests: ").append(observed.stream().filter(r -> r.groupMember().isPresent()).count())
                    .append(" of ").append(observed.size()).append(" observed requests");
            what.append("\n  stream completed: ").append(probe.completed());
            what.append("\n  subscription error: ").append(probe.error().map(Throwable::toString).orElse("none"));
            throw new AssertionError(what.toString(), failure);
        }
    }
}
