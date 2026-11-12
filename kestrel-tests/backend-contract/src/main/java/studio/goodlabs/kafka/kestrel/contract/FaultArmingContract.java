package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * Required of a backend that advertises {@link CoreCapabilities#FAULT_ARMING}. It is skipped
 * only when the capability is not advertised; once advertised it always runs.
 *
 * <p>Contract tests that need Kafka traffic (occurrence counting, per-request event order)
 * are added with the first backend that processes requests.
 */
public interface FaultArmingContract extends BackendContractFixture {

    @Test
    default void armAcknowledgesTheRuleItInstalled() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));

            assertThat(armed.id()).isEqualTo(ContractSamples.faultRule("rule-1").id());
        }
    }

    @Test
    default void armedRuleCanBeDisarmed() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));

        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));

            assertThatCode(() -> session.faults().disarm(armed.id())).doesNotThrowAnyException();
        }
    }

    @Test
    default void theReplayCursorIsPresentExactlyWhenTheSessionSupportsObservation() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CoreCapabilities.FAULT_ARMING));

        ClusterBackend backend = createBackend();
        try (ClusterSession session = backend.start(sampleSpec())) {
            // What the session negotiated, not what the backend advertises in general.
            boolean observation = session.runtimeCapabilities().supports(CoreCapabilities.OBSERVATION);
            ArmedRule armed = session.faults().arm(ContractSamples.faultRule("rule-1"));

            assertThat(armed.replayCursor().isPresent())
                    .as("arm acknowledges always, and returns a cursor if and only if the session supports observation")
                    .isEqualTo(observation);
        }
    }
}
