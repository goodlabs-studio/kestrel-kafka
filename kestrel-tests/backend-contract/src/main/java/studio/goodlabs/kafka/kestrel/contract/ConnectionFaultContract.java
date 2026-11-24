package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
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

    // --- stalls (D2-04, D2-06, D2-07, D2-08) ---

    CapabilityId STOP_READING = new CapabilityId("fault.connection.stop-reading");
    CapabilityId STALL_INPUT = new CapabilityId("fault.connection.stall-input");
    CapabilityId STALL_OUTPUT = new CapabilityId("fault.connection.stall-output");
    CapabilityId BLACKHOLE = new CapabilityId("fault.connection.blackhole");

    /**
     * The release bound the stall tests use: long enough to see the stall, short enough to see its release. The bound runs
     * from the moment the stall begins (for a stall at an input boundary, when the request before it has been read), and the
     * test asserts "still held" a third of it later, so the margin is what a loaded host may lose between the two (#247):
     * about two seconds, where 800 ms left a third of a second and a CI pause released the stall before it was looked at.
     */
    Duration STALL_BOUND = Duration.ofSeconds(3);

    private void assumeStall(CapabilityId capability) {
        Assumptions.assumeTrue(createBackend().capabilities().supports(capability), capability + " is not advertised");
    }

    private void requireStallEvidence() {
        requireEvidence();
        Set<CapabilityId> missing = new HashSet<>(List.of(
                ObservationCapabilities.REQUEST_OBSERVED, ObservationCapabilities.RESPONSE_WRITTEN));
        missing.removeAll(createBackend().capabilities().supported());
        assertThat(missing)
                .as("a stall is advertised only together with the events that show what the broker did while it held")
                .isEmpty();
    }

    private static ConnectionRule stall(String id, ConnectionAction action) {
        return new ConnectionRule(new RuleId(id), ConnectionSelector.next(1), action);
    }

    private static List<ScenarioEvent.RequestObserved> requestsOf(ObservationProbe probe) {
        return probe.events().stream()
                .filter(e -> e instanceof ScenarioEvent.RequestObserved)
                .map(e -> (ScenarioEvent.RequestObserved) e)
                .toList();
    }

    private static List<ScenarioEvent.ResponseWritten> responsesOf(ObservationProbe probe) {
        return probe.events().stream()
                .filter(e -> e instanceof ScenarioEvent.ResponseWritten)
                .map(e -> (ScenarioEvent.ResponseWritten) e)
                .toList();
    }

    /** The size of a whole reply, learned on a session of its own so its traffic is not in the trace under test. */
    private int wholeReply(ConnectionTraffic traffic) {
        try (ClusterSession session = createBackend().start(sampleSpec());
                ConnectionTraffic.Connection connection = traffic.connect(session)) {
            connection.send();
            ConnectionTraffic.Reply reply = connection.awaitReply(Duration.ofSeconds(10));
            assertThat(reply.complete()).as("an ordinary connection is answered in full").isTrue();
            return reply.bytes();
        }
    }

    /**
     * The size of a request on the wire, learned on a session of its own. A connection opened on the session under test
     * before the rule is armed can be accepted after it, and a rule for the next connection is then spent on that one
     * and never reaches the connection under test (#257).
     */
    private long requestFrame(ConnectionTraffic traffic) {
        try (ClusterSession session = createBackend().start(sampleSpec());
                ConnectionTraffic.Connection sizing = traffic.connect(session)) {
            return sizing.requestBytes();
        }
    }

    /**
     * A stall held if no byte beyond the {@code allowed} ones reached the client before the release bound passed, judged on
     * when the bytes arrived (a reader that does not wait for the test thread stamps them), never on when the test thread
     * looked: a host that pauses it past the bound still sees the evidence of a hold, and a backend that released early
     * fails however late the test resumes (#257).
     */
    private static void assertHeld(ConnectionTraffic.Reply reply, long sentNanos, Duration bound, int allowed, String what) {
        assertThat(reply.ended()).as(what + ": the connection is not closed").isFalse();
        assertThat(reply.bytes()).as(what + ": the bytes before the boundary arrived").isGreaterThanOrEqualTo(allowed);
        if (reply.bytes() > allowed) {
            // The first byte beyond the boundary, not the last of the reply: bytes that leaked early and a rest that came
            // on time must not average out to a hold.
            long first = reply.arrivalOfByte(allowed + 1)
                    .orElseThrow(() -> new AssertionError(what + ": bytes beyond the boundary arrived with no arrival recorded"));
            assertThat(Duration.ofNanos(first - sentNanos))
                    .as(what + ": the first byte beyond the boundary arrived before the release bound")
                    .isGreaterThanOrEqualTo(bound);
        }
    }

    /** The rest of a reply that a stall held back: what {@code first} already holds, or the next reply if it was complete. */
    private static ConnectionTraffic.Reply restOf(ConnectionTraffic.Connection connection, ConnectionTraffic.Reply first) {
        return first.complete() ? first : connection.awaitReply(Duration.ofSeconds(10));
    }

    /** What the broker recorded between the request and the release bound, which a stall that held records none of. */
    private static <E extends ScenarioEvent> List<E> recordedWithinBound(List<E> events, Instant sent) {
        Instant end = sent.plus(STALL_BOUND);
        return events.stream().filter(e -> !e.timestamp().isBefore(sent) && e.timestamp().isBefore(end)).toList();
    }

    private static void assertAfterBound(long sentNanos, String what) {
        assertThat(Duration.ofNanos(System.nanoTime() - sentNanos).plus(Duration.ofMillis(300)))
                .as(what + ": nothing moved before the release bound")
                .isGreaterThanOrEqualTo(STALL_BOUND);
    }

    @Test
    default void stopReadingHoldsTheRequestUntilTheBoundAndKeepsTheConnectionOpen() {
        assumeStall(STOP_READING);
        requireStallEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        int whole = wholeReply(traffic);
        ConnectionRule rule = stall("stop-reading", new ConnectionAction.StopReading(STALL_BOUND));
        assertThat(rule.required()).contains(STOP_READING);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            session.faults().armConnection(rule);
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                long sent = System.nanoTime();
                Instant sentAt = Instant.now();
                connection.send();
                ConnectionTraffic.Reply held = connection.awaitReply(STALL_BOUND.dividedBy(3));
                assertHeld(held, sent, STALL_BOUND, 0, "a broker that stopped reading");
                assertThat(recordedWithinBound(requestsOf(probe), sentAt))
                        .as("nothing was read, so no request is recorded").isEmpty();

                ConnectionTraffic.Reply reply = restOf(connection, held);
                assertThat(reply.complete()).as("after the bound the request is read and answered").isTrue();
                assertThat(reply.bytes()).isEqualTo(whole);
                assertAfterBound(sent, "stop-reading");
                assertThat(probe.awaitMatching(e -> requestsOf(probe).size() == 1 && responsesOf(probe).size() == 1,
                                observationTimeout()))
                        .as("once released the request and its response are recorded").isTrue();
                assertThat(probe.events().stream().filter(e -> e instanceof ScenarioEvent.ConnectionClosed))
                        .as("the connection was never closed").isEmpty();
            }
            try (ConnectionTraffic.Connection spent = traffic.connect(session)) {
                assertThat(spent.answered()).as("the rule acted once and is spent: the next connection is served").isTrue();
            }
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    @Test
    default void stallOutputWritesUpToTheBoundaryAndHoldsTheRestUntilTheBound() {
        assumeStall(STALL_OUTPUT);
        requireStallEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        int whole = wholeReply(traffic);
        ConnectionRule rule = stall("stall-output", new ConnectionAction.StallOutput(6, STALL_BOUND));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            session.faults().armConnection(rule);
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                long sent = System.nanoTime();
                Instant sentAt = Instant.now();
                connection.send();
                ConnectionTraffic.Reply held = connection.awaitReply(STALL_BOUND.dividedBy(3));
                assertHeld(held, sent, STALL_BOUND, 6, "a response held back after 6 bytes");
                assertThat(recordedWithinBound(responsesOf(probe), sentAt))
                        .as("a response not written is not recorded as written").isEmpty();

                ConnectionTraffic.Reply reply = restOf(connection, held);
                assertThat(reply.complete()).as("the rest arrives after the bound").isTrue();
                assertThat(reply.bytes()).as("the whole frame").isEqualTo(whole);
                assertAfterBound(sent, "stall-output");
                assertThat(probe.awaitMatching(e -> responsesOf(probe).size() == 1, observationTimeout()))
                        .as("the response is recorded once it is written").isTrue();
            }
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    @Test
    default void stallInputReadsUpToTheBoundaryAndNoFurther() {
        assumeStall(STALL_INPUT);
        requireStallEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        int whole = wholeReply(traffic);
        long frame = requestFrame(traffic);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            session.faults().armConnection(stall("stall-input", new ConnectionAction.StallInput(frame, STALL_BOUND)));
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                connection.send();
                ConnectionTraffic.Reply first = connection.awaitReply(Duration.ofSeconds(10));
                assertThat(first.complete()).as("a request entirely before the boundary is answered").isTrue();
                assertThat(first.bytes()).isEqualTo(whole);

                int before = requestsOf(probe).size();
                long sent = System.nanoTime();
                Instant sentAt = Instant.now();
                connection.send();
                ConnectionTraffic.Reply held = connection.awaitReply(STALL_BOUND.dividedBy(3));
                assertHeld(held, sent, STALL_BOUND, 0, "a request beyond the input boundary");
                List<ScenarioEvent.RequestObserved> requests = requestsOf(probe);
                assertThat(recordedWithinBound(requests.subList(Math.min(before, requests.size()), requests.size()), sentAt))
                        .as("only the request before the boundary was read: the next is not recorded before the bound")
                        .isEmpty();

                ConnectionTraffic.Reply second = restOf(connection, held);
                assertThat(second.complete()).as("it is read and answered after the bound").isTrue();
                assertAfterBound(sent, "stall-input");
            }
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    @Test
    default void aBlackholeStopsBothDirectionsAtTheirBoundaries() {
        assumeStall(BLACKHOLE);
        requireStallEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        int whole = wholeReply(traffic);
        long frame = requestFrame(traffic);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            session.faults().armConnection(stall("blackhole", new ConnectionAction.Blackhole(frame, 0, STALL_BOUND)));
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                long sent = System.nanoTime();
                connection.send();
                ConnectionTraffic.Reply held = connection.awaitReply(STALL_BOUND.dividedBy(3));
                assertHeld(held, sent, STALL_BOUND, 0, "a blackhole");
                connection.send();

                ConnectionTraffic.Reply reply = restOf(connection, held);
                assertThat(reply.complete()).as("the first answer arrives after the bound").isTrue();
                assertThat(reply.bytes()).isEqualTo(whole);
                assertAfterBound(sent, "blackhole");
                ConnectionTraffic.Reply next = connection.awaitReply(Duration.ofSeconds(10));
                assertThat(next.complete()).as("so does the answer to the request that was not read").isTrue();
            }
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    @Test
    default void theCloseOfTheSessionReleasesAStallAndTheConnectionIsRecordedClosedOnce() {
        assumeStall(STOP_READING);
        requireStallEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        ClusterSession session = createBackend().start(sampleSpec());
        ObservationProbe probe = watch(session);
        session.faults().armConnection(stall("stall-until-close", new ConnectionAction.StopReading(Duration.ofSeconds(60))));
        try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
            long sent = System.nanoTime();
            connection.send();
            assertHeld(connection.awaitReply(STALL_BOUND.dividedBy(3)), sent, Duration.ofSeconds(60), 0,
                    "a stall with a long bound");

            session.close();
            assertThat(probe.awaitEnd(observationTimeout())).as("the close ends the trace: a stall never blocks it").isTrue();
            List<ScenarioEvent> closes = probe.events().stream()
                    .filter(e -> e instanceof ScenarioEvent.ConnectionClosed c && c.reason() == ConnectionCloseReason.SHUTDOWN)
                    .toList();
            assertThat(closes).as("the stalled connection is closed by the session close, once").hasSize(1);
            assertThat(requestsOf(probe)).as("a request that was never read is never recorded").isEmpty();
            assertThat(connection.awaitReply(Duration.ofSeconds(10)).ended())
                    .as("the client sees the connection end").isTrue();
        }
    }
}
