// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * Required of a backend that advertises {@code cluster.mutation.set-controller} (ask 10): which broker is the controller is
 * <em>chosen</em>, natively, and the cluster behaves as one with that controller. The witnesses are requests written by hand to
 * each broker, read as encoded:
 *
 * <ul>
 *   <li>every broker reports the chosen controller in Metadata, and only the chosen controller serves a controller-only request
 *       (CreateTopics): the others answer NOT_CONTROLLER, the former controller included;
 *   <li>a broker the cluster does not have is an error and changes nothing;
 *   <li>the current controller cannot be removed, and the former one can.
 * </ul>
 *
 * <p>This is selection, not election: nothing else about the cluster changes, and a backend that cannot choose its controller
 * does not advertise it. A report of another controller made by rewriting an answer is a different capability (an advertised
 * override) and never proves this one.
 */
public interface ControllerContract extends ObservationFixture {

    CapabilityId SET_CONTROLLER = new CapabilityId("cluster.mutation.set-controller");

    /** Delegation of controller requests (a backend-local delegation, never Kafka's broker-to-broker forwarding). */
    CapabilityId SET_FORWARDING = new CapabilityId("cluster.mutation.set-controller-forwarding");

    /** Requests written by hand to the broker at an index of the bootstrap addresses. */
    interface ControllerTraffic {
        /** The controller id the broker reports in an answer to Metadata. */
        int controllerReportedBy(ClusterSession session, int broker);

        /** The error code the broker answers one CreateTopics for {@code topic} with (0: it created the topic). */
        int createTopicError(ClusterSession session, int broker, String topic);
    }

    default Optional<ControllerTraffic> controllerTraffic() {
        return Optional.empty();
    }

    private ControllerTraffic requireControllerTraffic() {
        return controllerTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a controller selection but its test class supplies no ControllerTraffic to prove it"));
    }

    private static ClusterSpecification three() {
        return new ClusterSpecification(3, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7));
    }

    private void assumeAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(SET_CONTROLLER), "no controller selection is advertised");
    }

    int NOT_CONTROLLER = 41;

    @Test
    default void aChosenControllerIsWhatEveryBrokerReportsAndItAloneServesControllerRequests() {
        assumeAdvertised();
        ControllerTraffic traffic = requireControllerTraffic();
        try (ClusterSession session = createBackend().start(three())) {
            int before = traffic.controllerReportedBy(session, 0);
            int target = (before + 1) % 3;
            assertThat(traffic.createTopicError(session, target, "before-switch"))
                    .as("a broker that is not the controller answers NOT_CONTROLLER").isEqualTo(NOT_CONTROLLER);

            session.mutations().execute(new ClusterMutation.SetController(new BrokerId(target)));

            for (int broker = 0; broker < 3; broker++) {
                assertThat(traffic.controllerReportedBy(session, broker))
                        .as("broker %d reports the chosen controller", broker).isEqualTo(target);
            }
            assertThat(traffic.createTopicError(session, target, "after-switch"))
                    .as("the chosen controller serves a controller request").isZero();
            assertThat(traffic.createTopicError(session, before, "refused-by-the-former"))
                    .as("the former controller answers NOT_CONTROLLER").isEqualTo(NOT_CONTROLLER);

            session.mutations().execute(new ClusterMutation.SetController(new BrokerId(before)));
            assertThat(traffic.controllerReportedBy(session, 1)).as("choosing the first again restores it").isEqualTo(before);
        }
    }

    @Test
    default void aBrokerTheClusterDoesNotHaveIsAnErrorAndChangesNothing() {
        assumeAdvertised();
        ControllerTraffic traffic = requireControllerTraffic();
        try (ClusterSession session = createBackend().start(three())) {
            int before = traffic.controllerReportedBy(session, 0);
            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.SetController(new BrokerId(9))))
                    .as("an unknown broker").isInstanceOf(BackendError.class);
            assertThat(traffic.controllerReportedBy(session, 0)).as("the controller is as it was").isEqualTo(before);
        }
    }

    @Test
    default void theCurrentControllerCanBeRemovedAndTheLowestSurvivingBrokerTakesItsPlace() {
        assumeAdvertised();
        Assumptions.assumeTrue(createBackend().capabilities().supports(BrokerLifecycleContract.REMOVE_BROKER), "broker removal is not advertised");
        ControllerTraffic traffic = requireControllerTraffic();
        try (ClusterSession session = createBackend().start(three())) {
            int before = traffic.controllerReportedBy(session, 0);
            int target = (before + 1) % 3;
            session.mutations().execute(new ClusterMutation.SetController(new BrokerId(target)));

            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(before)));
            assertThat(traffic.controllerReportedBy(session, target)).as("a broker that is not the controller left: the chosen controller stays")
                    .isEqualTo(target);

            int lowest = java.util.stream.IntStream.range(0, 3).filter(id -> id != before && id != target).min().orElseThrow();
            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(target)));
            assertThat(traffic.controllerReportedBy(session, lowest))
                    .as("the controller itself left: the cluster is led by the lowest surviving broker, never by a broker that is gone")
                    .isEqualTo(lowest);
        }
    }

    // ------------------------------------------------------------------------------------------------------
    // delegation of controller requests

    private void assumeDelegation() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(SET_FORWARDING), "no controller delegation is advertised");
        Assumptions.assumeTrue(createBackend().capabilities().supports(ObservationCapabilities.CONTROLLER_REQUEST_DELEGATED),
                "no delegation event is advertised");
        requireObservation();
    }

    /**
     * With delegation on, a controller request sent to a broker that is not the controller is executed by the controller and
     * answered with its answer (the topic exists afterwards, seen from the controller), and the delegation is one event, caused by
     * the client's request, naming the broker that received it and the controller. A request the controller serves itself is not a
     * delegation, and with delegation off the other broker answers NOT_CONTROLLER again.
     */
    @Test
    default void aControllerRequestToAnotherBrokerIsDelegatedAndRecordedOnceCausedByTheClientsRequest() {
        assumeDelegation();
        ControllerTraffic traffic = requireControllerTraffic();
        try (ClusterSession session = createBackend().start(three())) {
            int controller = traffic.controllerReportedBy(session, 0);
            int other = (controller + 1) % 3;
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.startOfSession());

            assertThat(traffic.createTopicError(session, other, "before-forwarding"))
                    .as("with delegation off a broker that is not the controller answers NOT_CONTROLLER").isEqualTo(NOT_CONTROLLER);
            session.mutations().execute(new ClusterMutation.SetControllerForwarding(true));
            assertThat(traffic.createTopicError(session, other, "delegated"))
                    .as("the controller's answer reaches the client of the other broker").isZero();
            assertThat(traffic.createTopicError(session, controller, "delegated"))
                    .as("the controller executed it: the topic exists, seen from the controller (TOPIC_ALREADY_EXISTS)").isEqualTo(36);
            assertThat(traffic.createTopicError(session, controller, "served-natively"))
                    .as("the controller serves its own request").isZero();

            long boundary = requireTraffic().lastRecordedSequence(session);
            assertThat(probe.awaitSequence(boundary, observationTimeout()))
                    .as("the trace is delivered; subscription error %s", probe.error()).isTrue();
            List<ScenarioEvent.ControllerRequestDelegated> delegations = probe.events().stream()
                    .filter(e -> e instanceof ScenarioEvent.ControllerRequestDelegated)
                    .map(e -> (ScenarioEvent.ControllerRequestDelegated) e).toList();
            assertThat(delegations).as("one delegation ran and one is recorded; nothing the controller served itself is one").hasSize(1);
            ScenarioEvent.ControllerRequestDelegated delegated = delegations.get(0);
            assertThat(delegated.apiKey()).as("it names the API").isEqualTo(19);
            assertThat(delegated.fromBroker()).as("it names the broker that received the request").isEqualTo(other);
            assertThat(delegated.toBroker()).as("it names the controller that executed it").isEqualTo(controller);
            ScenarioEvent observed = probe.events().stream()
                    .filter(e -> e instanceof ScenarioEvent.RequestObserved r && r.requestId().equals(delegated.requestId()))
                    .findFirst().orElseThrow(() -> new AssertionError("the request the delegation names was observed"));
            assertThat(delegated.causedBy()).as("it is caused by the RequestObserved of the client's request")
                    .contains(observed.eventId());
            ObservationAsserts.assertOrderAndCausality(probe.events());

            session.mutations().execute(new ClusterMutation.SetControllerForwarding(false));
            assertThat(traffic.createTopicError(session, other, "after-forwarding"))
                    .as("with delegation off again the other broker answers NOT_CONTROLLER").isEqualTo(NOT_CONTROLLER);
        }
    }
}
