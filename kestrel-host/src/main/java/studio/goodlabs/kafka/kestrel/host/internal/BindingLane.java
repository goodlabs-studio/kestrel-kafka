// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import studio.goodlabs.kafka.kestrel.host.BindingTimers;

/**
 * The single event lane of one bound run's binding session: every message, timer, command of the engine, cancel and end of the run is an event
 * handed to {@link #submit}, processed one at a time, in the order handed over, by whichever thread finds the lane idle, and the effects of each
 * are carried out before the next is taken. There is no lock a submitter can block on (a submitter that finds the lane busy only enqueues), so no
 * thread holding a run's monitor can ever deadlock with the lane, and the order of two events is exactly the order of two calls of {@link #submit},
 * which a test with a hand-driven {@link BindingTimers} fixes.
 */
final class BindingLane {

    /** Where the lane's effects go: the stream of the consumer. A failure to write is a drop of that stream, never an exception of the lane. */
    interface Transport {
        void send(String stream, long epoch, BindingMachine.Host message);
        void refuse(String stream, BindingMachine.Refusal why, String detail);
        void close(String stream);
    }

    private final BindingMachine machine;
    private final Transport transport;
    private final BindingTimers timers;
    private final Consumer<BindingMachine.Ev> events;
    private final Queue<BindingMachine.In> queue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean draining = new AtomicBoolean();
    private final Map<BindingMachine.TimerKind, BindingTimers.Cancellable> armed = new EnumMap<>(BindingMachine.TimerKind.class);
    private volatile CompletableFuture<BindingMachine.Resolved> waiting;

    BindingLane(BindingMachine machine, Transport transport, BindingTimers timers, Consumer<BindingMachine.Ev> events) {
        this.machine = Objects.requireNonNull(machine);
        this.transport = Objects.requireNonNull(transport);
        this.timers = Objects.requireNonNull(timers);
        this.events = Objects.requireNonNull(events);
    }

    /** Hands an event to the lane: processed after every event handed over before it. */
    void submit(BindingMachine.In in) {
        queue.add(Objects.requireNonNull(in));
        drain();
    }

    /** Issues the engine's one command and returns what it will resolve to. */
    CompletableFuture<BindingMachine.Resolved> command(BindingMachine.In command) {
        var future = new CompletableFuture<BindingMachine.Resolved>();
        var previous = waiting;
        if (previous != null && !previous.isDone()) {
            // The engine was interrupted out of its last command: the event that ends it is already on the lane, so this only waits for the lane to reach it.
            try { previous.get(5, java.util.concurrent.TimeUnit.SECONDS); }
            catch (java.util.concurrent.TimeoutException | java.util.concurrent.ExecutionException unresolved) { throw new IllegalStateException("the engine issues one command at a time", unresolved); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new IllegalStateException("interrupted while the last command was still open", interrupted); }
        }
        waiting = future;
        submit(command);
        return future;
    }

    /** The machine, for assertions of a test and for reading its phase: never to be driven from outside the lane. */
    BindingMachine machine() { return machine; }

    private void drain() {
        while (true) {
            if (!draining.compareAndSet(false, true)) return;
            try {
                BindingMachine.In in;
                while ((in = queue.poll()) != null) {
                    try {
                        apply(machine.on(in));
                    } catch (RuntimeException failed) {
                        // A defect of the machine is the end of the command that met it, never a hung engine.
                        var waiter = waiting;
                        if (waiter != null) waiter.completeExceptionally(failed);
                    }
                }
            } finally {
                draining.set(false);
            }
            if (queue.isEmpty()) return;
        }
    }

    private void apply(java.util.List<BindingMachine.Out> outs) {
        for (var out : outs) {
            if (out instanceof BindingMachine.Out.Send send) transport.send(send.stream(), send.epoch(), send.message());
            else if (out instanceof BindingMachine.Out.RefuseStream refuse) transport.refuse(refuse.stream(), refuse.why(), refuse.detail());
            else if (out instanceof BindingMachine.Out.CloseStream close) transport.close(close.stream());
            else if (out instanceof BindingMachine.Out.Emit emit) events.accept(emit.event());
            else if (out instanceof BindingMachine.Out.Arm arm) {
                var previous = armed.remove(arm.kind());
                if (previous != null) previous.cancel();
                armed.put(arm.kind(), timers.schedule(arm.delayMillis(), () -> submit(new BindingMachine.In.Timer(arm.kind(), arm.token()))));
            } else if (out instanceof BindingMachine.Out.Disarm disarm) {
                var previous = armed.remove(disarm.kind());
                if (previous != null) previous.cancel();
            } else if (out instanceof BindingMachine.Out.Resolve resolve) {
                var waiter = waiting;
                if (waiter != null) waiter.complete(resolve.resolved());
            }
        }
    }
}
