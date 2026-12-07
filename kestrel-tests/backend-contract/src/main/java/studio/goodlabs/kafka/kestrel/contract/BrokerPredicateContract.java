// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultCapabilities;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * Required of a backend that advertises {@code fault.match.api-N.broker} (ADR-0005 and ADR-0015 amendment of #56): a rule may select
 * the requests that one broker received, so it can act on the leader's answers and leave a follower's untouched (ORKA
 * {@code set-preferred-read-replica} and {@code strip-records} on the leader only). The serving broker is a property of the connection
 * a request arrived on, so the predicate is the same for every API; a cell is advertised for the APIs this contract drives (Produce,
 * Fetch, Heartbeat and FindCoordinator, which any broker answers: a rule on one broker leaves the others' answers untouched; a Heartbeat
 * of an unknown member is answered by every broker with GROUP_ID_NOT_FOUND, so the injected UNKNOWN_MEMBER_ID tells the rule's own answer apart).
 *
 * <ul>
 *   <li>Given a partition led by one broker and followed by another, and a rule on the broker that LEADS, when both brokers are sent
 *       the same request written by hand, then the leader's answer is the error and the follower's is the cluster's own, and the
 *       follower's request is never matched by the rule (no {@code RuleMatched}), so it does not count towards the rule's occurrence;
 *   <li>given a rule on the broker that does not receive the request, the request is answered genuinely and never matched.
 * </ul>
 */
public interface BrokerPredicateContract extends ClusterMutationContract, ObservationFixture {

    Pattern BROKER_MATCH = Pattern.compile("fault\\.match\\.api-(\\d+)\\.broker");

    static boolean isBrokerMatchId(CapabilityId capability) {
        return BROKER_MATCH.matcher(capability.value()).matches();
    }

    /** One request of an API written by hand and sent to one broker of the cluster, its answer's error code read as encoded. */
    interface BrokerTraffic {

        /** The error code of {@code contract-topic}-0 in the answer of broker {@code broker} to one Fetch from offset 0. */
        int fetch(ClusterSession session, int broker);

        /** The error code of {@code contract-topic}-0 in the answer of broker {@code broker} to one Produce of one record. */
        int produce(ClusterSession session, int broker);

        /** The error code of the entry for group {@code contract-group} in the answer of broker {@code broker} to one FindCoordinator (any broker answers one). */
        default int findCoordinator(ClusterSession session, int broker) {
            throw new AssertionError("the backend advertises the broker predicate for FindCoordinator but its BrokerTraffic cannot send one");
        }

        /** The error code of one Heartbeat of an unknown member of group {@code contract-group} sent to broker {@code broker}; the cluster's own answer is not 0. */
        default int heartbeat(ClusterSession session, int broker) {
            throw new AssertionError("the backend advertises the broker predicate for Heartbeat but its BrokerTraffic cannot send one");
        }

        long lastRecordedSequence(ClusterSession session);
    }

    default Optional<BrokerTraffic> brokerTraffic() {
        return Optional.empty();
    }

    @Test
    default void aRuleThatNamesABrokerActsOnThatBrokersRequestsAndOnNoOthers() {
        List<CapabilityId> advertised = createBackend().capabilities().supported().stream()
                .filter(BrokerPredicateContract::isBrokerMatchId)
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(advertised.isEmpty(), "no broker predicate is advertised");
        requireObservation();
        requireArming();
        ClusterMutationContract.LeaderView view = leaderView().orElseThrow(() -> new AssertionError(
                "the backend advertises a broker predicate but its test class supplies no LeaderView to prove it"));
        BrokerTraffic traffic = brokerTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a broker predicate but its test class supplies no BrokerTraffic to prove it"));
        TopicPartition partition = new TopicPartition("contract-topic", 0);

        for (CapabilityId capability : advertised) {
            Matcher cell = BROKER_MATCH.matcher(capability.value());
            assertThat(cell.matches()).isTrue();
            int api = Integer.parseInt(cell.group(1));
            String id = capability.value();
            assertThat(api).as("%s: this contract has traffic for Produce, Fetch, Heartbeat and FindCoordinator", id).isIn(0, 1, 10, 12);
            ClusterSpecification three = new ClusterSpecification(3, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
            try (ClusterSession session = createBackend().start(three)) {
                int leader = view.leaderOf(session, partition);
                int follower = (leader + 1) % 3;
                if (api == 1) {
                    session.mutations().execute(new ClusterMutation.SetFollowers(partition, List.of(new BrokerId(follower))));
                }
                int code = api == 1 ? 29 : api == 10 ? 15 : api == 12 ? 25 : 6;
                java.util.function.IntUnaryOperator send = broker -> api == 1 ? traffic.fetch(session, broker)
                        : api == 10 ? traffic.findCoordinator(session, broker) : api == 12 ? traffic.heartbeat(session, broker) : traffic.produce(session, broker);
                // A FindCoordinator names no topic and partition: its occurrences are counted for the cluster.
                RequestSelector base = api == 10 || api == 12
                        ? new RequestSelector(new KafkaApiKey((short) api), Optional.empty(), Optional.empty(), Optional.empty(),
                                new Occurrence(1, OccurrenceScope.CLUSTER))
                        : RequestSelector.of(new KafkaApiKey((short) api), "contract-topic", 0,
                                new Occurrence(1, OccurrenceScope.TOPIC_PARTITION));

                // A rule on the broker that does not receive the request never matches it.
                int other = api == 1 ? follower : (leader + 1) % 3;
                FaultRule elsewhere = new FaultRule(new RuleId("elsewhere-" + api), base.onBroker(other), RequestPhase.BEFORE_APPLY,
                        new RuleAction.ReturnError(KafkaErrorCode.of(code)));
                assertThat(FaultCapabilities.required(elsewhere)).as("the rule built for %s needs that capability", id).contains(capability);
                ArmedRule armedElsewhere = session.faults().arm(elsewhere);
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(armedElsewhere.replayCursor().getAsLong()));
                if (api == 1 || api == 12) {
                    assertThat(send.applyAsInt(leader)).as("%s: the request is not the other broker's rule's", id).isNotEqualTo(code);
                } else {
                    assertThat(send.applyAsInt(leader)).as("%s: the request is not the other broker's rule's", id).isZero();
                }
                long boundary = traffic.lastRecordedSequence(session);
                assertThat(probe.awaitSequence(boundary, observationTimeout())).as("%s: the trace is delivered", id).isTrue();
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.RuleMatched).count())
                        .as("%s: a request another broker received is never matched", id).isZero();
                session.faults().disarm(elsewhere.id());

                // A rule on the broker that leads acts on its answer; the follower's answer (Fetch) is the cluster's own.
                FaultRule onLeader = new FaultRule(new RuleId("leader-" + api), base.onBroker(leader), RequestPhase.BEFORE_APPLY,
                        new RuleAction.ReturnError(KafkaErrorCode.of(code)));
                ArmedRule armed = session.faults().arm(onLeader);
                ObservationProbe leaderProbe = ObservationProbe.subscribe(session, ReplayPosition.from(armed.replayCursor().getAsLong()));
                if (api == 1) {
                    assertThat(send.applyAsInt(follower)).as("%s: the follower's answer is untouched", id).isZero();
                }
                assertThat(send.applyAsInt(leader)).as("%s: the leader's answer is the error", id).isEqualTo(code);
                assertThat(leaderProbe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout()))
                        .as("%s: the application is recorded", id).isPresent();
                assertThat(leaderProbe.events().stream().filter(e -> e instanceof ScenarioEvent.RuleMatched).count())
                        .as("%s: only the leader's request matched", id).isEqualTo(1);
            }
        }
    }
}
