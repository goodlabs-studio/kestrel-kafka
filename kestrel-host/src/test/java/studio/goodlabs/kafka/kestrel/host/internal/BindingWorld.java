// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import studio.goodlabs.kafka.kestrel.host.ManualBindingTimers;

/**
 * The world of one bound run's binding session for a test: the real machine on the real lane, a clock and scheduler that move only when the test
 * moves them (so the order of a timer and a message is chosen, never raced), a transport that records what the host sent and can lose it, and the
 * engine's commands. No thread, no sleep and no real time: a test says what happens and in what order, and the lane does exactly that.
 */
final class BindingWorld {
    static final String RUN = "run-1";
    static final String DIGEST = "digest-1";
    static final BindingMachine.Bounds BOUNDS = new BindingMachine.Bounds(1_000, 2_000, 500, 3, 3_000, 1_500);

    /** What the host wrote, by stream; a stream marked lossy swallows what the host writes to it, as a connection that dropped does. */
    final class Wire implements BindingLane.Transport {
        final Map<String, List<BindingMachine.Host>> inbox = new LinkedHashMap<>();
        final Map<String, List<BindingMachine.Host>> lost = new LinkedHashMap<>();
        final List<String> closed = new ArrayList<>();
        final Map<String, BindingMachine.Refusal> refused = new LinkedHashMap<>();
        final java.util.Set<String> lossy = new java.util.HashSet<>();

        @Override public void send(String stream, long epoch, BindingMachine.Host message) {
            (lossy.contains(stream) ? lost : inbox).computeIfAbsent(stream, s -> new ArrayList<>()).add(message);
        }

        @Override public void refuse(String stream, BindingMachine.Refusal why, String detail) { refused.put(stream, why); }

        @Override public void close(String stream) { closed.add(stream); }

        List<BindingMachine.Host> to(String stream) { return inbox.getOrDefault(stream, List.of()); }

        /** How many times the host delivered {@code subject} on any stream (and how many it wrote that were lost). */
        long deliveries(String subject) {
            long n = 0;
            for (var messages : List.of(inbox, lost))
                for (var list : messages.values())
                    for (var m : list) {
                        if (m instanceof BindingMachine.Host.Open o && o.subject().equals(subject)) n++;
                        if (m instanceof BindingMachine.Host.Invoke i && i.subject().equals(subject)) n++;
                        if (m instanceof BindingMachine.Host.Intervene i && i.subject().equals(subject)) n++;
                    }
            return n;
        }

        <T extends BindingMachine.Host> List<T> all(Class<T> type) {
            var out = new ArrayList<T>();
            for (var list : inbox.values()) for (var m : list) if (type.isInstance(m)) out.add(type.cast(m));
            return out;
        }
    }

    final ManualBindingTimers timers = new ManualBindingTimers();
    final Wire wire = new Wire();
    final List<BindingMachine.Ev> events = new ArrayList<>();
    /** What the receipt contract was asked, in order, and the reason it refuses with (null: it admits). */
    final List<String> admitted = new ArrayList<>();
    String refuseWith;
    final BindingMachine machine = new BindingMachine(BOUNDS, (subject, body) -> {
        if (refuseWith != null) return refuseWith;
        admitted.add(subject);
        return null;
    }, DIGEST);
    final BindingLane lane = new BindingLane(machine, wire, timers, events::add);
    /** What the engine's last command resolved to; null while it is open. */
    CompletableFuture<BindingMachine.Resolved> engine;

    // ---- the engine ----

    CompletableFuture<BindingMachine.Resolved> awaitAttach() { return engine = lane.command(new BindingMachine.In.AwaitAttach()); }

    CompletableFuture<BindingMachine.Resolved> open() { return engine = lane.command(new BindingMachine.In.OpenCommand(RUN + "/open", "endpoints", BOUNDS.openMillis())); }

    CompletableFuture<BindingMachine.Resolved> invoke(String action) {
        return engine = lane.command(new BindingMachine.In.InvokeCommand(RUN + "/" + action, "request-" + action, 4_000));
    }

    CompletableFuture<BindingMachine.Resolved> intervene(String checkpoint) {
        return engine = lane.command(new BindingMachine.In.IntervenCommand(RUN + "/intervention/" + checkpoint, "choice-" + checkpoint, 4_000));
    }

    CompletableFuture<BindingMachine.Resolved> finish() { return engine = lane.command(new BindingMachine.In.FinishCommand()); }

    void cancel() { lane.submit(new BindingMachine.In.CancelRequested()); }

    void runEnds() { lane.submit(new BindingMachine.In.RunEnded()); }

    // ---- the consumer ----

    void attach(String stream, long epoch, String consumer) { lane.submit(new BindingMachine.In.Attach(stream, epoch, consumer, DIGEST)); }

    void say(String stream, long epoch, BindingMachine.Msg msg) { lane.submit(new BindingMachine.In.Client(stream, epoch, msg)); }

    void drop(String stream) { lane.submit(new BindingMachine.In.Dropped(stream, "the connection dropped")); }

    /** Moves the clock {@code millis} forward in heartbeat steps, the consumer on {@code stream} answering every ping it is sent: a session that stays attached. */
    void advanceAnswering(String stream, long epoch, long millis) {
        long step = BOUNDS.heartbeatMillis();
        for (long moved = 0; moved < millis; moved += step) {
            timers.advance(Math.min(step, millis - moved));
            var pings = all(stream, BindingMachine.Host.Ping.class);
            if (!pings.isEmpty()) say(stream, epoch, new BindingMachine.Msg.Pong(pings.get(pings.size() - 1).nonce()));
        }
    }

    private <T extends BindingMachine.Host> List<T> all(String stream, Class<T> type) {
        var out = new ArrayList<T>();
        for (var m : wire.to(stream)) if (type.isInstance(m)) out.add(type.cast(m));
        return out;
    }

    // ---- reading it back ----

    BindingMachine.Resolved resolved() {
        if (engine == null || !engine.isDone()) throw new AssertionError("the engine's command is still open");
        return engine.join();
    }

    boolean open_() { return engine != null && !engine.isDone(); }

    <T extends BindingMachine.Ev> List<T> events(Class<T> type) {
        var out = new ArrayList<T>();
        for (var e : events) if (type.isInstance(e)) out.add(type.cast(e));
        return out;
    }

    /** The story of the session as the run records it, one word per event, for an assertion on the order. */
    List<String> story() {
        var out = new ArrayList<String>();
        for (var e : events) out.add(e.getClass().getSimpleName() + (e instanceof BindingMachine.Ev.Sent s ? ":" + s.subject() + "#" + s.delivery()
                : e instanceof BindingMachine.Ev.Admitted a ? ":" + a.subject() : e instanceof BindingMachine.Ev.Acked a ? ":" + a.subject() + "#" + a.delivery()
                : e instanceof BindingMachine.Ev.Late l ? ":" + l.subject() : e instanceof BindingMachine.Ev.Unknown u ? ":" + u.subject() : ""));
        return out;
    }
}
