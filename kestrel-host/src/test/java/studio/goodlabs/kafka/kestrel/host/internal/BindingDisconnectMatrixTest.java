// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.EndKind;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.Host;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.Phase;
import studio.goodlabs.kafka.kestrel.host.internal.BindingMachine.Resolved;
import org.junit.jupiter.api.Tag;

/**
 * The disconnect matrix (consolidation design 8.8.1, "required, S7b"), generated from the state table: for every state of {@link Phase}, a drop before
 * the host's last message reached the consumer and a drop after it, each followed by a reattach of the same consumer instance, of a fresh one, and by no
 * reattach at all. A stub consumer with a journal and a product asserts, on every path, the state the session reaches, the events and the outcome and,
 * for the states that invoke, that the operation was performed at most once. A phase with no row fails the build, so a state added to the table is a
 * state the matrix has to answer for.
 */
@Tag("slice:S7b")
class BindingDisconnectMatrixTest {

    enum Drop { BEFORE_THE_HOSTS_LAST_MESSAGE, AFTER_THE_HOSTS_LAST_MESSAGE }

    enum Reattach { SAME_INSTANCE, FRESH_INSTANCE, NO_REATTACH }

    private static final String OPEN = BindingWorld.RUN + "/open";
    private static final String ACTION = BindingWorld.RUN + "/produce-1";
    private static final String INTERVENTION = BindingWorld.RUN + "/intervention/baseline";

    /** One cell: the world, the consumer before the drop and what is being decided. */
    private final class Cell {
        final BindingWorld w = new BindingWorld();
        final Map<String, Integer> product = new HashMap<>();
        final Drop drop;
        final Reattach reattach;
        StubConsumer consumer = new StubConsumer(w, "consumer-A", true, product);
        StubConsumer after;

        Cell(Drop drop, Reattach reattach) { this.drop = drop; this.reattach = reattach; }

        boolean before() { return drop == Drop.BEFORE_THE_HOSTS_LAST_MESSAGE; }

        void attachAndOpen() {
            w.awaitAttach();
            consumer.connect("s1", 1);
            consumer.pump();
            w.open();
            consumer.pump();
            assertThat(w.machine.phase()).isEqualTo(Phase.READY);
        }

        /** The stream drops. */
        void dropStream() { w.drop("s1"); }

        /** The consumer reconnects as the cell says, or does not. Returns the consumer that serves the rest of the run, or null. */
        StubConsumer reconnect() {
            if (reattach == Reattach.NO_REATTACH) {
                w.timers.advance(BindingWorld.BOUNDS.reattachMillis());
                return null;
            }
            after = reattach == Reattach.SAME_INSTANCE ? consumer : new StubConsumer(w, "consumer-B", false, product);
            after.stance = StubConsumer.Stance.PROMPT;
            after.muted = false;
            after.connect("s2", 2);
            after.pump();
            return after;
        }

        void atMostOnce() {
            product.forEach((subject, count) -> assertThat(count).as("the product performed %s", subject).isLessThanOrEqualTo(1));
            assertThat(product.keySet()).as("nothing was performed by a process that holds none of the session's client state").noneMatch(s -> s.startsWith("stateless:"));
        }

        int performed(String subject) { return product.getOrDefault(subject, 0); }
    }

    @FunctionalInterface
    private interface Script { void run(Cell cell); }

    private static final String LOST = "binding lost";

    /** The row of every state: how it is reached, and what each of the six cells must come to. */
    private final Map<Phase, Script> rows = new EnumMap<>(Phase.class);

    BindingDisconnectMatrixTest() {
        rows.put(Phase.AWAITING_BINDING, cell -> {
            // The consumer attached and nothing has been asked of it yet; the host's last message was its Attached.
            cell.w.awaitAttach();
            if (cell.before()) cell.w.wire.lossy.add("s1");
            cell.consumer.connect("s1", 1);
            cell.consumer.pump();
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.AWAITING_BINDING);
            cell.dropStream();
            var served = cell.reconnect();
            if (served == null) {
                assertThat(cell.w.machine.ending().detail()).isEqualTo(LOST);
                cell.w.open();
                assertThat(((Resolved.Ended) cell.w.resolved()).ending().detail()).isEqualTo(LOST);
                return;
            }
            cell.w.open();
            served.pump();
            assertThat(cell.w.machine.phase()).as("it opens, as if it had never been lost").isEqualTo(Phase.READY);
            assertThat(cell.w.machine.ending()).isNull();
        });

        rows.put(Phase.OPENING, cell -> {
            cell.w.awaitAttach();
            cell.consumer.connect("s1", 1);
            cell.consumer.pump();
            if (cell.before()) cell.w.wire.lossy.add("s1");
            else { cell.consumer.stance = StubConsumer.Stance.RECEIVE_ONLY; }
            cell.w.open();
            if (!cell.before()) { cell.consumer.pump(); cell.consumer.opened = true; } // its clients are open; the Opened never reached the host
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.OPENING);
            cell.dropStream();
            var served = cell.reconnect();
            if (served == null) { assertThat(cell.w.machine.ending().detail()).isEqualTo(LOST); return; }
            served.pump();
            assertThat(cell.w.resolved()).as("Open is idempotent, so whatever the consumer says it is opened").isInstanceOf(Resolved.Opened.class);
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.READY);
            // a consumer that says its clients are open is not asked again; one that cannot say, is (Open has no effect beyond connections)
            boolean attestedOpen = !cell.before() && cell.reattach == Reattach.SAME_INSTANCE;
            assertThat(cell.w.wire.deliveries(OPEN)).isEqualTo(attestedOpen ? 1 : 2);
        });

        rows.put(Phase.READY, cell -> {
            cell.attachAndOpen();
            cell.dropStream();
            var served = cell.reconnect();
            if (served == null) { assertThat(cell.w.machine.ending().detail()).isEqualTo(LOST); return; }
            if (cell.reattach == Reattach.FRESH_INSTANCE) {
                // transport reconnection is not replacement of the implementation: the clients that were opened (a producer's identity, pending sends)
                // are in the process that is gone, so a fresh one is refused and the run ends, never a pass
                assertThat(cell.w.wire.refused).containsEntry("s2", BindingMachine.Refusal.REPLACED);
                assertThat(cell.w.machine.ending().detail()).contains("binding session replaced");
                cell.w.invoke("produce-1");
                assertThat(cell.w.resolved()).isInstanceOf(Resolved.Ended.class);
                assertThat(cell.performed(ACTION)).isZero();
                return;
            }
            // nothing was outstanding: the host simply continues with the next action, which is performed once
            cell.w.invoke("produce-1");
            served.pump();
            assertThat(cell.w.resolved()).isInstanceOf(Resolved.Receipt.class);
            assertThat(cell.performed(ACTION)).isEqualTo(1);
        });

        rows.put(Phase.INVOKED, cell -> {
            cell.attachAndOpen();
            if (cell.before()) cell.w.wire.lossy.add("s1"); else cell.consumer.stance = StubConsumer.Stance.RECEIVE_ONLY;
            cell.w.invoke("produce-1");
            cell.consumer.pump();
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.INVOKED);
            cell.dropStream();
            var served = cell.reconnect();
            if (served == null) {
                assertThat(cell.w.machine.ending().detail()).isEqualTo(LOST);
                assertThat(cell.performed(ACTION)).as("never performed: not delivered, or not started").isZero();
                return;
            }
            if (cell.reattach == Reattach.SAME_INSTANCE) {
                // it attests from its own journal that it never acted: redelivered, the same invocation, performed once
                served.pump();
                assertThat(cell.w.wire.deliveries(ACTION)).isEqualTo(2);
                assertThat(cell.w.resolved()).isInstanceOf(Resolved.Receipt.class);
                assertThat(cell.performed(ACTION)).isEqualTo(1);
            } else {
                // a fresh process holds no journal and cannot attest: the effect is unknown and is never repeated
                assertThat(cell.w.wire.deliveries(ACTION)).isEqualTo(1);
                assertThat(((Resolved.Ended) cell.w.resolved()).ending().detail()).startsWith("unknown outcome: " + ACTION);
                assertThat(cell.performed(ACTION)).isZero();
            }
        });

        rows.put(Phase.ACKED, cell -> {
            cell.attachAndOpen();
            cell.consumer.stance = StubConsumer.Stance.ACT_AND_HOLD;
            cell.w.invoke("produce-1");
            cell.consumer.pump();
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.ACKED);
            if (cell.before()) cell.consumer.completeHeld(); // it finished, and the receipt was on the stream that dropped
            cell.dropStream();
            var served = cell.reconnect();
            if (served == null) {
                assertThat(cell.w.machine.ending().detail()).isEqualTo(LOST);
                assertThat(cell.performed(ACTION)).as("performed, and the run says it does not know what became of it").isEqualTo(1);
                return;
            }
            assertThat(cell.w.wire.deliveries(ACTION)).as("an acknowledged delivery is never redelivered").isEqualTo(1);
            if (cell.reattach == Reattach.FRESH_INSTANCE) {
                assertThat(((Resolved.Ended) cell.w.resolved()).ending().detail()).startsWith("unknown outcome: " + ACTION);
            } else if (cell.before()) {
                assertThat(cell.w.resolved()).as("admitted from the receipt it stored").isInstanceOf(Resolved.Receipt.class);
            } else {
                assertThat(cell.w.engine.isDone()).as("still running: the receipt is awaited").isFalse();
                served.release(ACTION, false);
                assertThat(cell.w.resolved()).isInstanceOf(Resolved.Receipt.class);
            }
            assertThat(cell.performed(ACTION)).isEqualTo(1);
        });

        rows.put(Phase.INTERVENING, cell -> {
            cell.attachAndOpen();
            if (cell.before()) cell.w.wire.lossy.add("s1"); else cell.consumer.stance = StubConsumer.Stance.RECEIVE_ONLY;
            cell.w.intervene("baseline");
            cell.consumer.pump();
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.INTERVENING);
            cell.dropStream();
            var served = cell.reconnect();
            if (served == null) {
                assertThat(cell.w.machine.ending().detail()).isEqualTo(LOST);
                assertThat(cell.performed(INTERVENTION)).isZero();
                return;
            }
            if (cell.reattach == Reattach.SAME_INSTANCE) {
                served.pump();
                assertThat(cell.w.wire.deliveries(INTERVENTION)).isEqualTo(2);
                assertThat(cell.w.resolved()).isInstanceOf(Resolved.Intervened.class);
                assertThat(cell.performed(INTERVENTION)).as("an intervention is performed at most once").isEqualTo(1);
            } else {
                assertThat(cell.w.wire.deliveries(INTERVENTION)).isEqualTo(1);
                assertThat(((Resolved.Ended) cell.w.resolved()).ending().detail()).startsWith("unknown outcome: " + INTERVENTION);
                assertThat(cell.performed(INTERVENTION)).isZero();
            }
        });

        rows.put(Phase.INTERVENING_ACKED, cell -> {
            cell.attachAndOpen();
            cell.consumer.stance = StubConsumer.Stance.ACT_AND_HOLD;
            cell.w.intervene("baseline");
            cell.consumer.pump();
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.INTERVENING_ACKED);
            if (cell.before()) cell.consumer.completeHeld();
            cell.dropStream();
            var served = cell.reconnect();
            if (served == null) {
                assertThat(cell.w.machine.ending().detail()).isEqualTo(LOST);
                assertThat(cell.performed(INTERVENTION)).isEqualTo(1);
                return;
            }
            assertThat(cell.w.wire.deliveries(INTERVENTION)).as("an acknowledged intervention is never redelivered").isEqualTo(1);
            if (cell.reattach == Reattach.FRESH_INSTANCE) {
                assertThat(((Resolved.Ended) cell.w.resolved()).ending().detail()).startsWith("unknown outcome: " + INTERVENTION);
            } else if (cell.before()) {
                assertThat(cell.w.resolved()).isInstanceOf(Resolved.Intervened.class);
            } else {
                assertThat(cell.w.engine.isDone()).isFalse();
                served.release(INTERVENTION, true);
                assertThat(cell.w.resolved()).isInstanceOf(Resolved.Intervened.class);
            }
            assertThat(cell.performed(INTERVENTION)).isEqualTo(1);
        });

        rows.put(Phase.FINISHING, cell -> {
            cell.attachAndOpen();
            if (cell.before()) cell.w.wire.lossy.add("s1"); else cell.consumer.muted = true; // released, but the Closed never reached the host
            cell.w.finish();
            cell.consumer.pump();
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.FINISHING);
            cell.dropStream();
            var served = cell.reconnect();
            if (served == null) {
                // a success is never synthesized when the release cannot be confirmed
                assertThat(cell.w.resolved()).isEqualTo(new Resolved.Closed(false));
                assertThat(cell.w.machine.ending().detail()).isEqualTo("binding lost during cleanup");
                return;
            }
            if (cell.reattach == Reattach.FRESH_INSTANCE) {
                assertThat(cell.w.wire.refused).containsEntry("s2", BindingMachine.Refusal.REPLACED);
                assertThat(cell.w.resolved()).as("the release of clients only the lost process had cannot be confirmed").isEqualTo(new Resolved.Closed(false));
                assertThat(cell.w.machine.ending().detail()).contains("replaced");
                return;
            }
            served.pump();
            assertThat(cell.w.resolved()).as("Finish is idempotent: it is sent again and the consumer answers Closed again").isEqualTo(new Resolved.Closed(true));
            assertThat(cell.w.machine.ending()).isNull();
        });

        rows.put(Phase.CANCELLING, cell -> {
            cell.attachAndOpen();
            cell.w.invoke("produce-1");
            if (cell.before()) cell.w.wire.lossy.add("s1"); else cell.consumer.muted = true;
            cell.w.cancel();
            cell.consumer.pump();
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.CANCELLING);
            cell.dropStream();
            var served = cell.reconnect();
            // the outcome was decided by the cancel and stays the cancel, whatever becomes of the consumer
            if (served == null) {
                assertThat(cell.w.machine.ending().kind()).isEqualTo(EndKind.CANCELLED);
                assertThat(cell.w.machine.released()).isTrue();
                return;
            }
            if (cell.reattach == Reattach.FRESH_INSTANCE) {
                assertThat(cell.w.wire.refused).containsEntry("s2", BindingMachine.Refusal.REPLACED);
                assertThat(cell.w.machine.ending().kind()).as("the first reason stands").isEqualTo(EndKind.CANCELLED);
                return;
            }
            served.pump();
            assertThat(cell.w.machine.released()).as("told again on the new stream, it released").isTrue();
            assertThat(cell.w.machine.ending().kind()).isEqualTo(EndKind.CANCELLED);
        });

        rows.put(Phase.TERMINAL, cell -> {
            cell.attachAndOpen();
            cell.w.runEnds();
            assertThat(cell.w.machine.phase()).isEqualTo(Phase.TERMINAL);
            cell.dropStream();
            var served = cell.reconnect();
            if (served == null) { assertThat(cell.w.timers.pending()).isZero(); return; }
            assertThat(cell.w.wire.to("s2")).as("told the run is over, with nothing redelivered").singleElement().isEqualTo(new Host.Attached(500, 2_000, true, false));
            assertThat(cell.w.wire.deliveries(ACTION)).isZero();
        });
    }

    @Test void everyStateOfTheTableHasARowAndAStateAddedWithoutOneFailsTheBuild() {
        assertThat(rows.keySet()).containsExactlyInAnyOrder(Phase.values());
    }

    @TestFactory Stream<DynamicTest> everyStateAgainstEveryDropAndEveryReattachPerformsAnEffectAtMostOnceAndEndsAsTheTableSays() {
        var tests = new ArrayList<DynamicTest>();
        for (var phase : Phase.values())
            for (var drop : Drop.values())
                for (var reattach : Reattach.values())
                    tests.add(DynamicTest.dynamicTest(phase + " / " + drop + " / " + reattach, () -> {
                        var cell = new Cell(drop, reattach);
                        rows.get(phase).run(cell);
                        cell.atMostOnce();
                    }));
        return tests.stream();
    }

    /**
     * The negative control of rule D3. A consumer that performs the effect and drops without ever acknowledging is the case a host must not redeliver
     * on: acknowledged or not, it may have acted. The real session says nothing is known and does not repeat it; a host that redelivered on the missing
     * acknowledgement alone would make the product perform twice, and the at-most-once check must catch exactly that.
     */
    @Test void aConsumerThatActsAndDropsWithoutAcknowledgingIsNeverRedeliveredAndAHostThatDidWouldBeCaught() {
        var cell = new Cell(Drop.AFTER_THE_HOSTS_LAST_MESSAGE, Reattach.SAME_INSTANCE);
        cell.attachAndOpen();
        cell.consumer.stance = StubConsumer.Stance.ACT_WITHOUT_ACK;
        cell.w.invoke("produce-1");
        cell.consumer.pump();
        assertThat(cell.w.machine.phase()).as("the host heard nothing: no acknowledgement").isEqualTo(Phase.INVOKED);
        assertThat(cell.performed(ACTION)).isEqualTo(1);
        cell.dropStream();
        var served = cell.reconnect();
        assertThat(served).isNotNull();
        // the consumer is honest about its journal: it started. The host therefore does not redeliver.
        assertThat(cell.w.wire.deliveries(ACTION)).isEqualTo(1);
        cell.atMostOnce();

        // the same history on a naive host that redelivers whenever no acknowledgement arrived: the product acts twice and the check says so
        served.handle(new Host.Invoke(ACTION, "request", 4_000, 2));
        assertThat(cell.performed(ACTION)).isEqualTo(2);
        assertThatThrownBy(cell::atMostOnce).isInstanceOf(AssertionError.class).hasMessageContaining(ACTION);
    }
}
