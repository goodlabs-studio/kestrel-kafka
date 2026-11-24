package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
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
    default void theCurrentControllerCannotBeRemovedAndTheFormerOneCan() {
        assumeAdvertised();
        Assumptions.assumeTrue(createBackend().capabilities().supports(BrokerLifecycleContract.REMOVE_BROKER), "broker removal is not advertised");
        ControllerTraffic traffic = requireControllerTraffic();
        try (ClusterSession session = createBackend().start(three())) {
            int before = traffic.controllerReportedBy(session, 0);
            int target = (before + 1) % 3;
            session.mutations().execute(new ClusterMutation.SetController(new BrokerId(target)));

            assertThatThrownBy(() -> session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(target))))
                    .as("the controller leaves no cluster without one").isInstanceOf(BackendError.class);
            session.mutations().execute(new ClusterMutation.RemoveBroker(new BrokerId(before)));
            assertThat(traffic.controllerReportedBy(session, target)).as("the cluster is still led by the chosen controller").isEqualTo(target);
        }
    }
}
