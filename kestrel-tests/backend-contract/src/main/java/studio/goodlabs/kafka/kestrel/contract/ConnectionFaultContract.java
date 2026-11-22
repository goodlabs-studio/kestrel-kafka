package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ArmedRule;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * Proves {@code fault.connection.refuse} (ADR-0015 amendment, D2-01): a connection rule closes the next {@code count}
 * connections the backend accepts after the arming, before any byte is read, and says so:
 *
 * <ul>
 *   <li>the first {@code count} connections attempted after the arming are not answered (the client sees its
 *       connection end or reset with no answer byte) and the next one is served: a rule acts exactly {@code count}
 *       times;
 *   <li>each refusal is one {@code ConnectionClosed(REFUSED)} that names its own, never reused connection, no request,
 *       and is caused by the {@code RuleArmed} of its rule; no request is recorded for a refused connection;
 *   <li>a connection that was open before the arming is not touched;
 *   <li>a disarmed rule refuses nothing, and a rule id armed twice is {@code AlreadyExists};
 *   <li>a selector the backend cannot honour (a broker-scoped one, unless advertised) is refused naming exactly the
 *       ids it lacks, never narrowed to any broker.
 * </ul>
 *
 * <p>The test class supplies a {@link ConnectionTraffic}: a real TCP client for a real backend.
 */
public interface ConnectionFaultContract extends ObservationFixture {

    CapabilityId REFUSE = new CapabilityId("fault.connection.refuse");
    CapabilityId MATCH_BROKER = new CapabilityId("fault.connection.match.broker");

    /** Whether {@code capability} is a connection fault cell this contract proves. */
    static boolean isConnectionFaultId(CapabilityId capability) {
        return capability.value().startsWith("fault.connection.");
    }

    default Optional<ConnectionTraffic> connectionTraffic() {
        return Optional.empty();
    }

    private ConnectionTraffic requireConnectionTraffic() {
        return connectionTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a connection fault but its test class supplies no ConnectionTraffic to prove it"));
    }

    private void requireEvidence() {
        requireObservation();
        requireArming();
        Set<CapabilityId> missing = new HashSet<>(List.of(
                ObservationCapabilities.RULE_ARMED,
                ObservationCapabilities.CONNECTION_CLOSED,
                ObservationCapabilities.CONNECTION_CLOSED_CONNECTION));
        missing.removeAll(createBackend().capabilities().supported());
        assertThat(missing)
                .as("a refusal is advertised only together with the evidence that makes it attributable: the arming, "
                        + "the close, and the connection the close names")
                .isEmpty();
    }

    private static ConnectionRule refuse(String id, int count) {
        return new ConnectionRule(new RuleId(id), ConnectionSelector.next(count), new ConnectionAction.Refuse());
    }

    private ObservationProbe watch(ClusterSession session) {
        return ObservationProbe.subscribe(session, ReplayPosition.startOfSession());
    }

    private static List<ScenarioEvent.ConnectionClosed> refusals(ObservationProbe probe) {
        return probe.events().stream()
                .filter(e -> e instanceof ScenarioEvent.ConnectionClosed c && c.reason() == ConnectionCloseReason.REFUSED)
                .map(e -> (ScenarioEvent.ConnectionClosed) e)
                .toList();
    }

    private void assumeAdvertised() {
        Assumptions.assumeTrue(createBackend().capabilities().supports(REFUSE), "no connection refusal is advertised");
    }

    @Test
    default void theNextConnectionsAreRefusedBeforeAnyByteIsServedAndTheOneAfterThemIsServed() {
        assumeAdvertised();
        requireEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        ConnectionRule rule = refuse("refuse-two", 2);
        assertThat(rule.required()).contains(REFUSE);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            ArmedRule armed = session.faults().armConnection(rule);
            assertThat(armed.id()).isEqualTo(rule.id());

            try (ConnectionTraffic.Connection first = traffic.connect(session);
                    ConnectionTraffic.Connection second = traffic.connect(session)) {
                assertThat(first.answered()).as("the first connection after the arming is refused").isFalse();
                assertThat(second.answered()).as("so is the second").isFalse();
            }
            try (ConnectionTraffic.Connection third = traffic.connect(session)) {
                assertThat(third.answered()).as("the rule acted twice and is spent: the third is served").isTrue();
            }

            assertThat(probe.awaitMatching(events -> refusals(probe).size() >= 2, observationTimeout()))
                    .as("each refusal is recorded").isTrue();
            List<ScenarioEvent.ConnectionClosed> refused = refusals(probe);
            assertThat(refused).as("exactly the refusals the rule made").hasSize(2);
            ScenarioEvent.RuleArmed armedEvent = probe.first(ScenarioEvent.RuleArmed.class, e -> e.ruleId().equals(rule.id()))
                    .orElseThrow(() -> new AssertionError("the arming of the rule was never recorded"));
            for (ScenarioEvent.ConnectionClosed closed : refused) {
                assertThat(closed.requestId()).as("a refusal acts before anything is read: it names no request").isEmpty();
                assertThat(closed.connection()).as("it names the connection it refused").isPresent();
                assertThat(closed.causedBy()).as("it is caused by the arming of its rule").contains(armedEvent.eventId());
            }
            assertThat(refused.get(0).connection()).as("two refusals, two connections").isNotEqualTo(refused.get(1).connection());
            assertThat(probe.events().stream()
                            .filter(e -> e instanceof ScenarioEvent.RequestObserved r
                                    && r.connection().isPresent()
                                    && refused.stream().anyMatch(c -> c.connection().equals(r.connection()))))
                    .as("nothing was read from a refused connection: no request is recorded for it").isEmpty();
            ObservationAsserts.assertOrderAndCausality(probe.events());
            EventTrace.snapshot(probe.events());
        }
    }

    @Test
    default void aConnectionOpenBeforeTheArmingIsNotTouched() {
        assumeAdvertised();
        requireEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec());
                ConnectionTraffic.Connection before = traffic.connect(session)) {
            assertThat(before.answered()).as("an ordinary connection is served").isTrue();
            session.faults().armConnection(refuse("refuse-new", 1));

            try (ConnectionTraffic.Connection refused = traffic.connect(session)) {
                assertThat(refused.answered()).as("a new connection is refused").isFalse();
            }
            assertThat(before.answered()).as("the connection that was open before the arming is still served").isTrue();
        }
    }

    @Test
    default void aDisarmedRuleRefusesNothingAndAnUnarmedBackendRecordsNoRefusal() {
        assumeAdvertised();
        requireEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        ConnectionRule rule = refuse("refuse-disarmed", 5);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            try (ConnectionTraffic.Connection plain = traffic.connect(session)) {
                assertThat(plain.answered()).as("no rule, no refusal").isTrue();
            }
            session.faults().armConnection(rule);
            session.faults().disarm(rule.id());

            try (ConnectionTraffic.Connection after = traffic.connect(session)) {
                assertThat(after.answered()).as("a disarmed rule refuses nothing").isTrue();
            }
            assertThat(refusals(probe)).as("and records no refusal").isEmpty();
            assertThatThrownBy(() -> session.faults().disarm(rule.id())).isInstanceOf(BackendError.NotFound.class);
        }
    }

    @Test
    default void aRuleIdIsArmedOnceAndAnArmingIsAcknowledgedBeforeTheNextConnection() {
        assumeAdvertised();
        requireEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            session.faults().armConnection(refuse("refuse-once", 1));
            assertThatThrownBy(() -> session.faults().armConnection(refuse("refuse-once", 1)))
                    .isInstanceOf(BackendError.AlreadyExists.class);
            try (ConnectionTraffic.Connection first = traffic.connect(session)) {
                assertThat(first.answered())
                        .as("a connection accepted after armConnection returned is considered against the rule")
                        .isFalse();
            }
        }
    }

    @Test
    default void aSelectorTheBackendCannotHonourIsRefusedNamingExactlyTheMissingIds() {
        assumeAdvertised();
        requireArming();
        ConnectionRule scoped = new ConnectionRule(
                new RuleId("refuse-broker"), ConnectionSelector.nextOn(new BrokerId(0), 1), new ConnectionAction.Refuse());
        Set<CapabilityId> missing = new HashSet<>(scoped.required());
        missing.removeAll(createBackend().capabilities().supported());
        Assumptions.assumeFalse(missing.isEmpty(), "the backend advertises broker-scoped refusal");
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            assertThatThrownBy(() -> session.faults().armConnection(scoped))
                    .as("a broker-scoped refusal is refused, never narrowed to any broker")
                    .isInstanceOfSatisfying(BackendError.CapabilityMissing.class, e ->
                            assertThat(e.missing()).isEqualTo(missing));
        }
    }
}
