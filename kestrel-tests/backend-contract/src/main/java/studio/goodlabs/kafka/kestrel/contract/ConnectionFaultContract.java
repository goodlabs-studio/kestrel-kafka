// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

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
            ObservationAsserts.validTrace(probe.events());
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

    CapabilityId FRAGMENT_OUTPUT = new CapabilityId("fault.connection.fragment-output");
    CapabilityId THROTTLE_OUTPUT = new CapabilityId("fault.connection.throttle-output");

    /** The release bound of the pacing tests that must see the whole shaped answer: longer than any of them takes. */
    Duration PACE_BOUND = Duration.ofSeconds(10);

    /** The release bound of the test that shows a bound ending a throttle early: well under the seconds the throttle would take. */
    Duration PACE_RELEASE_BOUND = Duration.ofMillis(800);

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

    private static void assertHeldExactly(ConnectionTraffic.Reply reply, int bytes, String what) {
        assertThat(reply.ended()).as(what + ": the connection is not closed").isFalse();
        assertThat(reply.complete()).as(what + ": the reply is not complete").isFalse();
        assertThat(reply.bytes()).as(what + ": bytes that arrived").isEqualTo(bytes);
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

    /**
     * The held bytes were released no earlier than the bound, judged exactly on when the last of them arrived (the reader's own
     * stamp, on the traffic's clock) and not on when the test thread resumed: no allowance is added for the observer's lateness,
     * because a backend that released early arrives early whatever the test thread does afterwards, and a late resumption can
     * only make the thread's reading larger, never the arrival's.
     */
    private static void assertAfterBound(ConnectionTraffic.Reply reply, long sentNanos, String what) {
        assertThat(reply.arrivals()).as(what + ": the reply that ended the hold has arrivals recorded").isNotEmpty();
        long lastArrival = reply.arrivals().get(reply.arrivals().size() - 1).nanos();
        // The offsets of every arrival from the stamp taken before the request was sent are in the message, so that a failure shows
        // when the hold ended and when the bytes came, not only the last of them.
        List<Duration> offsets = reply.arrivals().stream().map(arrival -> Duration.ofNanos(arrival.nanos() - sentNanos)).toList();
        assertThat(Duration.ofNanos(lastArrival - sentNanos))
                .as(what + ": nothing moved before the release bound (arrivals, from the request being sent: " + offsets + ")")
                .isGreaterThanOrEqualTo(STALL_BOUND);
    }

    /**
     * Accept-then-silence leaves evidence: a connection a stall rule held back is recorded as {@code ConnectionStalled}, naming the
     * rule and the connection, caused by the rule's {@code RuleArmed}, once for the connection the rule stalled; the connection after it
     * is served and has no such record. Silence is therefore never the only trace of a stall.
     */
    @Test
    default void aStalledConnectionIsRecordedAsStalledCausedByTheArmingOfItsRule() {
        assumeStall(STOP_READING);
        Assumptions.assumeTrue(createBackend().capabilities().supports(ObservationCapabilities.CONNECTION_STALLED),
                "the stall of a connection is not advertised as an event");
        requireStallEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        ConnectionRule rule = stall("stalled-evidence", new ConnectionAction.StopReading(STALL_BOUND));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            session.faults().armConnection(rule);
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                connection.send();
                assertThat(probe.awaitMatching(events -> stalledOf(probe).size() >= 1, observationTimeout()))
                        .as("the stall is recorded while the connection is held").isTrue();
                connection.awaitReply(Duration.ofSeconds(10));
            }
            try (ConnectionTraffic.Connection spent = traffic.connect(session)) {
                assertThat(spent.answered()).as("the rule acted once and is spent: the next connection is served").isTrue();
            }
            List<ScenarioEvent.ConnectionStalled> stalled = stalledOf(probe);
            assertThat(stalled).as("exactly the connection the rule stalled").hasSize(1);
            ScenarioEvent.ConnectionStalled event = stalled.get(0);
            assertThat(event.ruleId()).as("it names its rule").isEqualTo(rule.id());
            assertThat(event.connection()).as("it names the connection it held").isPresent();
            ScenarioEvent.RuleArmed armedEvent = probe.first(ScenarioEvent.RuleArmed.class, e -> e.ruleId().equals(rule.id()))
                    .orElseThrow(() -> new AssertionError("the arming of the rule was never recorded"));
            assertThat(event.causedBy()).as("it is caused by the arming of its rule").contains(armedEvent.eventId());
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    CapabilityId MATCH_OPEN = new CapabilityId("fault.connection.match.open");

    private void assumeBrokerScopedStall() {
        assumeStall(STOP_READING);
        assumeStall(MATCH_BROKER);
        Assumptions.assumeTrue(createBackend().capabilities().supports(ObservationCapabilities.CONNECTION_STALLED),
                "the stall of a connection is not advertised as an event");
        requireStallEvidence();
    }

    /**
     * A stop-reading scoped to one broker acts on that broker's connections only (Q-10: a backend that stops draining its sockets blocks only
     * its own node): a new connection to the scoped broker is held, one to the other broker is served, and the stall is recorded for the
     * held connection alone.
     */
    @Test
    default void aStopReadingScopedToABrokerHoldsThatBrokersNewConnectionsAndNoOtherBrokers() {
        assumeBrokerScopedStall();
        ConnectionTraffic traffic = requireConnectionTraffic();
        ConnectionRule rule = new ConnectionRule(new RuleId("scoped-stop"), ConnectionSelector.nextOn(new BrokerId(1), 3),
                new ConnectionAction.StopReading(Duration.ofSeconds(30)));
        assertThat(rule.required()).contains(STOP_READING, MATCH_BROKER);
        try (ClusterSession session = createBackend().start(sampleSpec().withBrokers(2))) {
            List<String> addresses = session.bootstrapEndpoints().addresses();
            ObservationProbe probe = watch(session);
            session.faults().armConnection(rule);
            try (ConnectionTraffic.Connection other = traffic.connect(addresses.get(0));
                    ConnectionTraffic.Connection scoped = traffic.connect(addresses.get(1))) {
                assertThat(other.answered()).as("broker 0 is not the scoped broker: its new connection is served").isTrue();
                scoped.send();
                assertHeldExactly(scoped.awaitReply(Duration.ofMillis(700)), 0, "a new connection to the scoped broker");
                assertThat(probe.awaitMatching(events -> stalledOf(probe).size() == 1, observationTimeout()))
                        .as("the stall is recorded for the held connection").isTrue();
                assertThat(stalledOf(probe)).as("and for no other").hasSize(1);
                session.faults().disarm(rule.id());
            }
        }
    }

    /**
     * A stop-reading that includes open connections also holds the connections its broker already had open, which a rule that counts only new
     * connections never reaches (StallNodeReads): the other broker's open connection is served; the stall is recorded for the held connection,
     * caused by the arming; the held request completes once, in full, when the rule is disarmed.
     */
    @Test
    default void aStopReadingThatIncludesOpenConnectionsHoldsTheScopedBrokersOpenConnectionsAndIsReleasedByDisarming() {
        assumeBrokerScopedStall();
        assumeStall(MATCH_OPEN);
        ConnectionTraffic traffic = requireConnectionTraffic();
        ConnectionRule rule = new ConnectionRule(new RuleId("open-stop"), ConnectionSelector.nextOn(new BrokerId(0), 1).includingOpen(),
                new ConnectionAction.StopReading(Duration.ofSeconds(30)));
        assertThat(rule.required()).contains(STOP_READING, MATCH_BROKER, MATCH_OPEN);
        int whole = wholeReply(traffic);
        try (ClusterSession session = createBackend().start(sampleSpec().withBrokers(2))) {
            List<String> addresses = session.bootstrapEndpoints().addresses();
            ObservationProbe probe = watch(session);
            try (ConnectionTraffic.Connection held = traffic.connect(addresses.get(0));
                    ConnectionTraffic.Connection healthy = traffic.connect(addresses.get(1))) {
                assertThat(held.answered()).as("premise: the connection is open and served").isTrue();
                assertThat(healthy.answered()).as("premise: so is the other broker's").isTrue();

                ArmedRule armed = session.faults().armConnection(rule);
                assertThat(armed.id()).isEqualTo(rule.id());
                assertThat(probe.awaitMatching(events -> stalledOf(probe).size() == 1, observationTimeout()))
                        .as("the open connection is recorded as stalled").isTrue();
                ScenarioEvent.RuleArmed armedEvent = probe.first(ScenarioEvent.RuleArmed.class, e -> e.ruleId().equals(rule.id()))
                        .orElseThrow(() -> new AssertionError("the arming of the rule was never recorded"));
                ScenarioEvent.ConnectionStalled stalled = stalledOf(probe).get(0);
                assertThat(stalled.ruleId()).isEqualTo(rule.id());
                assertThat(stalled.connection()).as("it names the connection it holds").isPresent();
                assertThat(stalled.causedBy()).as("caused by the arming of its rule").contains(armedEvent.eventId());

                held.send();
                healthy.send();
                assertThat(healthy.awaitReply(Duration.ofSeconds(10)).complete()).as("the other broker's open connection is served").isTrue();
                assertHeldExactly(held.awaitReply(Duration.ofMillis(700)), 0, "the scoped broker's open connection");

                session.faults().disarm(rule.id());
                ConnectionTraffic.Reply released = held.awaitReply(Duration.ofSeconds(10));
                assertThat(released.complete()).as("disarming releases what the rule held back").isTrue();
                assertThat(released.bytes()).as("in full, once").isEqualTo(whole);
            }
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    /** The negative control: a rule that does not ask leaves the connections that are open alone, and only a stop-reading may ask. */
    @Test
    default void openConnectionsAreLeftAloneUnlessTheRuleAsksAndOnlyAStopReadingMayAsk() {
        assumeBrokerScopedStall();
        assumeStall(MATCH_OPEN);
        ConnectionTraffic traffic = requireConnectionTraffic();
        assertThatThrownBy(() -> new ConnectionRule(new RuleId("bad"), ConnectionSelector.next(1).includingOpen(), new ConnectionAction.Refuse()))
                .as("closing an open connection is not what the selector's open flag means")
                .isInstanceOf(IllegalArgumentException.class);
        ConnectionRule rule = new ConnectionRule(new RuleId("future-stop"), ConnectionSelector.next(1),
                new ConnectionAction.StopReading(Duration.ofSeconds(30)));
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            try (ConnectionTraffic.Connection open = traffic.connect(session)) {
                assertThat(open.answered()).isTrue();
                session.faults().armConnection(rule);
                assertThat(open.answered()).as("a rule that does not include open connections leaves them alone").isTrue();
                session.faults().disarm(rule.id());
            }
        }
    }

    private static List<ScenarioEvent.ConnectionStalled> stalledOf(ObservationProbe probe) {
        return probe.events().stream()
                .filter(e -> e instanceof ScenarioEvent.ConnectionStalled)
                .map(e -> (ScenarioEvent.ConnectionStalled) e)
                .toList();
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
            // A broker that stops reading starts its bound when the connection is accepted, before the request exists, so the
            // earliest instant it can have started is the client beginning to connect: that is the stamp the bound is measured from.
            long sent = traffic.nanoTime();
            Instant sentAt = traffic.now();
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                connection.send();
                ConnectionTraffic.Reply held = connection.awaitReply(STALL_BOUND.dividedBy(3));
                assertHeld(held, sent, STALL_BOUND, 0, "a broker that stopped reading");

                ConnectionTraffic.Reply reply = restOf(connection, held);
                assertThat(reply.complete()).as("after the bound the request is read and answered").isTrue();
                assertThat(reply.bytes()).isEqualTo(whole);
                assertAfterBound(reply, sent, "stop-reading");
                assertThat(probe.awaitMatching(e -> requestsOf(probe).size() == 1 && responsesOf(probe).size() == 1,
                                observationTimeout()))
                        .as("once released the request and its response are recorded").isTrue();
                // Judged on the complete evidence of the request, not on a look at the trace while it was held: the response is
                // recorded, so the request's own observation is too, and when it was recorded is its own stamp.
                assertThat(recordedWithinBound(requestsOf(probe), sentAt))
                        .as("nothing was read, so no request is recorded before the bound").isEmpty();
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
            long sent = traffic.nanoTime(); // before the connect: a bound that starts at accept cannot start earlier than this
            Instant sentAt = traffic.now();
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                connection.send();
                ConnectionTraffic.Reply held = connection.awaitReply(STALL_BOUND.dividedBy(3));
                assertHeld(held, sent, STALL_BOUND, 6, "a response held back after 6 bytes");

                ConnectionTraffic.Reply reply = restOf(connection, held);
                assertThat(reply.complete()).as("the rest arrives after the bound").isTrue();
                assertThat(reply.bytes()).as("the whole frame").isEqualTo(whole);
                assertAfterBound(reply, sent, "stall-output");
                assertThat(probe.awaitMatching(e -> responsesOf(probe).size() == 1, observationTimeout()))
                        .as("the response is recorded once it is written").isTrue();
                assertThat(recordedWithinBound(responsesOf(probe), sentAt))
                        .as("a response not written is not recorded as written, before the bound").isEmpty();
            }
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    @Test
    default void fragmentedOutputDeliversTheWholeAnswerInPiecesAndRecordsItOnceItsLastByteIsWritten() {
        assumeStall(FRAGMENT_OUTPUT);
        requireStallEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        int whole = wholeReply(traffic);
        int chunk = Math.max(1, whole / 5);
        Duration gap = Duration.ofMillis(120);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            session.faults().armConnection(stall("fragment-output", new ConnectionAction.FragmentOutput(chunk, gap, PACE_BOUND)));
            long sent = traffic.nanoTime(); // before the connect: a bound that starts at accept cannot start earlier than this
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                connection.send();
                ConnectionTraffic.Reply first = connection.awaitReply(gap.dividedBy(2));
                assertThat(first.complete()).as("the answer is not in at once: it comes in pieces").isFalse();
                assertThat(first.bytes()).as("the first piece is at most one fragment").isLessThanOrEqualTo(chunk);
                assertThat(responsesOf(probe)).as("a response not yet fully written is not recorded as written").isEmpty();

                ConnectionTraffic.Reply reply = connection.awaitReply(Duration.ofSeconds(10));
                assertThat(reply.complete()).as("every byte arrives").isTrue();
                assertThat(reply.bytes()).as("the broker's own frame, whole").isEqualTo(whole);
                assertThat(Duration.ofNanos(traffic.nanoTime() - sent))
                        .as("five pieces with a gap between them take at least four gaps").isGreaterThanOrEqualTo(gap.multipliedBy(4).minusMillis(60));
                assertThat(probe.awaitMatching(e -> responsesOf(probe).size() == 1, observationTimeout()))
                        .as("the response is recorded once its last byte is written").isTrue();
            }
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    @Test
    default void throttledOutputPacesTheAnswerWithoutChangingIt() {
        assumeStall(THROTTLE_OUTPUT);
        requireStallEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        int whole = wholeReply(traffic);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            ObservationProbe probe = watch(session);
            session.faults().armConnection(stall("throttle-output", new ConnectionAction.ThrottleOutput(whole, PACE_BOUND)));
            long sent = traffic.nanoTime(); // before the connect: a bound that starts at accept cannot start earlier than this
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                connection.send();
                assertThat(connection.awaitReply(Duration.ofMillis(100)).complete()).as("a throttled answer takes about a second").isFalse();
                assertThat(responsesOf(probe)).as("a response not yet fully written is not recorded as written").isEmpty();

                ConnectionTraffic.Reply reply = connection.awaitReply(Duration.ofSeconds(10));
                assertThat(reply.complete()).isTrue();
                assertThat(reply.bytes()).as("the broker's own frame, whole").isEqualTo(whole);
                assertThat(Duration.ofNanos(traffic.nanoTime() - sent))
                        .as("a rate of one frame a second is not a frame at once").isGreaterThanOrEqualTo(Duration.ofMillis(600));
                assertThat(probe.awaitMatching(e -> responsesOf(probe).size() == 1, observationTimeout())).isTrue();
            }
            ObservationAsserts.assertOrderAndCausality(probe.events());
        }
    }

    @Test
    default void pacingIsReleasedByItsBoundAndTheRestIsWrittenAtOnce() {
        assumeStall(THROTTLE_OUTPUT);
        requireStallEvidence();
        ConnectionTraffic traffic = requireConnectionTraffic();
        int whole = wholeReply(traffic);
        try (ClusterSession session = createBackend().start(sampleSpec())) {
            watch(session);
            // At this rate the whole answer takes four seconds; the bound is under one.
            session.faults().armConnection(stall("throttle-released", new ConnectionAction.ThrottleOutput(Math.max(1, whole / 4), PACE_RELEASE_BOUND)));
            long sent = traffic.nanoTime(); // before the connect: a bound that starts at accept cannot start earlier than this
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                connection.send();
                ConnectionTraffic.Reply reply = connection.awaitReply(Duration.ofSeconds(10));
                long elapsed = Duration.ofNanos(traffic.nanoTime() - sent).toMillis();
                assertThat(reply.complete()).isTrue();
                assertThat(reply.bytes()).isEqualTo(whole);
                assertThat(elapsed).as("not before the bound, which is when the pacing ends").isGreaterThan(500);
                assertThat(elapsed).as("and long before an unreleased throttle would have finished").isLessThan(3000);
            }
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
                // The first request is concluded once its response is recorded, and a response is recorded after the client has
                // it, so the count below is taken only then: sampling it as the reply returns can leave the first request's own
                // observation to be recorded inside the window of the second and be taken for it.
                assertThat(probe.awaitMatching(e -> responsesOf(probe).size() == 1, observationTimeout()))
                        .as("the request before the boundary is recorded, and answered").isTrue();

                int before = requestsOf(probe).size();
                long sent = traffic.nanoTime();
                Instant sentAt = traffic.now();
                connection.send();
                ConnectionTraffic.Reply held = connection.awaitReply(STALL_BOUND.dividedBy(3));
                assertHeld(held, sent, STALL_BOUND, 0, "a request beyond the input boundary");

                ConnectionTraffic.Reply second = restOf(connection, held);
                assertThat(second.complete()).as("it is read and answered after the bound").isTrue();
                assertAfterBound(second, sent, "stall-input");
                assertThat(probe.awaitMatching(e -> responsesOf(probe).size() == 2, observationTimeout()))
                        .as("the second request is concluded: its observation is in the trace").isTrue();
                List<ScenarioEvent.RequestObserved> requests = requestsOf(probe);
                assertThat(requests).as("exactly one request after the first: the second").hasSize(before + 1);
                assertThat(recordedWithinBound(requests.subList(before, requests.size()), sentAt))
                        .as("only the request before the boundary was read: the next is not recorded before the bound")
                        .isEmpty();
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
            long sent = traffic.nanoTime(); // before the connect: a bound that starts at accept cannot start earlier than this
            try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
                connection.send();
                ConnectionTraffic.Reply held = connection.awaitReply(STALL_BOUND.dividedBy(3));
                assertHeld(held, sent, STALL_BOUND, 0, "a blackhole");
                connection.send();

                ConnectionTraffic.Reply reply = restOf(connection, held);
                assertThat(reply.complete()).as("the first answer arrives after the bound").isTrue();
                assertThat(reply.bytes()).isEqualTo(whole);
                assertAfterBound(reply, sent, "blackhole");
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
        long sent = traffic.nanoTime(); // before the connect: a bound that starts at accept cannot start earlier than this
        try (ConnectionTraffic.Connection connection = traffic.connect(session)) {
            connection.send();
            assertHeld(connection.awaitReply(STALL_BOUND.dividedBy(3)), sent, Duration.ofSeconds(60), 0,
                    "a stall with a long bound");

            session.close();
            assertThat(probe.awaitEnd(observationTimeout())).as("the close ends the trace: a stall never blocks it").isTrue();
            assertThat(probe.error()).as("the observation stream completed without error").isEmpty();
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
