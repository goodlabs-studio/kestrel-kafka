package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;

/**
 * Proves the faults that happen <em>after</em> a request took effect: {@code fault.<phase>.disconnect.<api>}
 * for a phase other than {@code BEFORE_APPLY}. {@link FaultExecutionContract} shows that the client's
 * connection is lost and the fault is recorded, which a fault before apply satisfies just as well. What
 * an after-apply fault promises is different and needs a witness that reads the log:
 *
 * <ol>
 *   <li>the request <em>was applied</em>: the log holds its record, read through a Kafka client;
 *   <li>the client was not acknowledged: its connection was lost;
 *   <li>the backend says so: the fault is recorded at its phase, no response is recorded as written for
 *       that request, and, when connections are observed, the close is the fault's;
 *   <li>the loss is that of one acknowledgment, not of the cluster: the rule fires once, the next
 *       request is acknowledged and is applied too.
 * </ol>
 *
 * <p>A backend whose fault applied before the request, or one that reported a fault it did not
 * apply, fails the first or the third. The backend's test class supplies {@link ObservationTraffic#produce}
 * and {@link ObservationTraffic#recordsInLog}.
 */
public interface AfterApplyFaultContract extends FaultExecutionContract {

    /** Whether {@code capability} is a disconnect or a reset at a phase after the request was applied. */
    static boolean isAfterApplyId(CapabilityId capability) {
        Matcher m = DISCONNECT.matcher(capability.value());
        return m.matches() && !m.group(1).equals("before-apply");
    }

    @Test
    default void everyAdvertisedAfterApplyFaultAppliesTheRequestAndLosesOnlyItsAcknowledgment() {
        List<CapabilityId> advertised = createBackend().capabilities().supported().stream()
                .filter(AfterApplyFaultContract::isAfterApplyId)
                .filter(id -> !TransactionAmbiguityContract.isEndTxnAfterApplyId(id))
                .sorted(Comparator.comparing(CapabilityId::value))
                .toList();
        Assumptions.assumeFalse(advertised.isEmpty(), "no after-apply fault is advertised");
        requireObservation();
        requireArming();

        for (CapabilityId capability : advertised) {
            FaultRule rule = FaultExecutionContract.ruleFor(capability);
            assertThat(rule.phase()).as("%s is a phase after the request took effect", capability)
                    .isNotEqualTo(RequestPhase.BEFORE_APPLY);
            try (ClusterSession session = createBackend().start(sampleSpec())) {
                ObservationTraffic traffic = requireTraffic();
                ArmedRule armed = session.faults().arm(rule);
                long cursor = armed.replayCursor().getAsLong();
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.from(cursor));
                String id = capability.value();

                assertThat(traffic.recordsInLog(session)).as("%s: an empty log to begin with", id).isZero();
                ObservationTraffic.ProduceResult first = traffic.produce(session);

                assertThat(first.connectionLost()).as("%s: the client was not acknowledged", id).isTrue();
                assertThat(traffic.recordsInLog(session))
                        .as("%s: the request was applied, so its record is in the log", id)
                        .isEqualTo(1);

                ScenarioEvent.FaultApplied applied =
                        probe.awaitFirst(ScenarioEvent.FaultApplied.class, observationTimeout())
                                .orElseThrow(() -> new AssertionError(id + ": no FaultApplied was recorded"));
                assertThat(applied.ruleId()).as("%s: the fault names its rule", id).isEqualTo(rule.id());
                assertThat(applied.phase()).as("%s: the fault names its phase", id).isEqualTo(rule.phase());
                if (id.contains(".reset.")) {
                    assertThat(applied.actionKind().toLowerCase(java.util.Locale.ROOT))
                            .as("%s: the fault is recorded as a reset", id)
                            .contains("reset");
                }

                if (createBackend().capabilities().supports(ObservationCapabilities.CONNECTION_CLOSED)) {
                    ScenarioEvent.ConnectionClosed closed =
                            probe.awaitFirst(
                                            ScenarioEvent.ConnectionClosed.class,
                                            c -> c.reason() == ConnectionCloseReason.FAULT,
                                            observationTimeout())
                                    .orElseThrow(() -> new AssertionError(id + ": no ConnectionClosed was recorded"));
                    assertThat(closed.reason()).as("%s: a fault closed it", id).isEqualTo(ConnectionCloseReason.FAULT);
                    assertThat(closed.causedBy()).as("%s: the close names the fault", id).contains(applied.eventId());
                }
                ObservationAsserts.assertOrderAndCausality(probe.events());

                ObservationTraffic.ProduceResult second = traffic.produce(session);
                assertThat(second.acknowledged())
                        .as("%s: the rule fires once, so the next request is acknowledged", id)
                        .isTrue();
                assertThat(traffic.recordsInLog(session)).as("%s: and applied", id).isEqualTo(2);

                // The lost acknowledgment is never recorded as a written response, whatever arrives later.
                if (createBackend().capabilities().supports(ObservationCapabilities.RESPONSE_WRITTEN)) {
                    probe.awaitFirst(ScenarioEvent.ResponseWritten.class, observationTimeout())
                            .orElseThrow(() -> new AssertionError(id + ": the acknowledged request has no ResponseWritten"));
                    assertThat(probe.events())
                            .as("%s: no response is recorded for the request whose acknowledgment was lost", id)
                            .noneMatch(e -> e instanceof ScenarioEvent.ResponseWritten w
                                    && w.requestId().equals(applied.requestId()));
                }
            }
        }
    }
}
