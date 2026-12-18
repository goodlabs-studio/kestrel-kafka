// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The host-side state machine of one bound run's binding session (consolidation design 8.8.1, C1). It is a pure function of the events it is
 * given: it has no thread, no clock and no transport. Everything that can happen to the session (a message of the consumer, a dropped stream, a
 * timer, a command of the engine, {@code CancelRun}, the end of the run) is an {@link In} event, they are processed one at a time in the order the
 * {@link BindingLane} hands them over (arrival timestamps are never used for ordering), and everything the host then does (send a message, record a
 * run event, arm a timer, answer the engine) is an {@link Out} the lane carries out. Every race of the design therefore has one result, decided by
 * lane order, and a test can fix that order.
 *
 * <p><b>What it guarantees.</b> One outstanding invocation. An invocation id that never changes. A delivery is redelivered only when the consumer
 * attests, from the journal of the very process that holds it, that it never acted on it (D3); in every other case an ambiguous effect is
 * {@code UNKNOWN_OUTCOME} and ends the run, and is never repeated or fabricated (D4). A receipt is admitted by the one receipt contract
 * ({@link Admitter}) or refused; one that arrives after the host decided otherwise is recorded as late and never admitted. A higher epoch fences a
 * lower one.
 *
 * <p>The table of states is {@link Phase}; {@code detached} (the stream is lost or fenced while in a phase) is not a state, because every phase has
 * the same two bounds to meet (the reattach bound and the run's deadline).
 */
final class BindingMachine {

    /** The states of the design's table. Adding one without a row in the disconnect matrix fails the matrix test. */
    enum Phase {
        /** Admitted by {@code CreateBoundRun}; nothing provisioned. Exits when the engine asks the consumer to open. */
        AWAITING_BINDING,
        /** The host sent {@code Open}. */
        OPENING,
        /** Nothing outstanding. */
        READY,
        /** An {@code Invoke} was sent and no acknowledgement of this delivery is known. */
        INVOKED,
        /** The consumer acknowledged the delivery (or attested it started): the operation may have been performed and is never redelivered. */
        ACKED,
        /** An {@code Intervene} was sent, not yet acknowledged. */
        INTERVENING,
        /** The consumer acknowledged the intervention: at most once, never redelivered. */
        INTERVENING_ACKED,
        /** All actions admitted, {@code Finish} sent. */
        FINISHING,
        /** The run is being cancelled, or has already ended for a reason the machine recorded, and the consumer is asked to release. */
        CANCELLING,
        /** The run's outcome is recorded. */
        TERMINAL
    }

    /** The bounds the machine meets, in milliseconds, supplied by the host. */
    record Bounds(long attachMillis, long reattachMillis, long heartbeatMillis, int missBudget, long openMillis, long cleanupMillis) {}

    enum TimerKind { ATTACH, REATTACH, RESUME, OPEN, DEADLINE, CLEANUP, HEARTBEAT }

    enum ResumeState { NOT_SEEN, RECEIVED_NOT_STARTED, STARTED, COMPLETED, UNKNOWN, OPEN_DONE }

    enum FailureKind { UNSUPPORTED, UNKNOWN_OUTCOME, INTERNAL }

    enum Refusal { ALREADY_EXISTS, INVALID_ARGUMENT, REPLACED }

    /** How the run is ended by the session, for the outcome the engine reports. */
    enum EndKind { INFRASTRUCTURE, INVALID, CANCELLED, DEADLINE }

    record Ending(EndKind kind, String detail) {}

    // ---- what happens to the session ----------------------------------------------------------------------------------

    /** The messages of the consumer once attached. */
    sealed interface Msg {
        record Ack(String subject, int delivery) implements Msg {}
        record Opened(String openId) implements Msg {}
        record Receipt(String subject, Object body) implements Msg {}
        record Failure(String subject, FailureKind kind, String detail) implements Msg {}
        record Intervened(Object receipt) implements Msg {}
        record Barrier(String name) implements Msg {}
        record Pong(long nonce) implements Msg {}
        record Resume(String subject, ResumeState state, Object receipt) implements Msg {}
        record Closed() implements Msg {}
        record Detach() implements Msg {}
    }

    sealed interface In {
        /** An {@code Attach} on {@code stream}. */
        record Attach(String stream, long epoch, String consumer, String digest) implements In {}
        /** Any other message of the consumer, on the stream and at the epoch it carried. */
        record Client(String stream, long epoch, Msg msg) implements In {}
        /** The stream ended (the transport dropped, or the consumer completed it). */
        record Dropped(String stream, String cause) implements In {}
        /** The engine waits for the first attach, for at most the attach bound. */
        record AwaitAttach() implements In {}
        /** The cluster is provisioned: ask the consumer to open its clients. */
        record OpenCommand(String subject, Object endpoints, long boundMillis) implements In {}
        record InvokeCommand(String subject, Object request, long deadlineMillis) implements In {}
        record IntervenCommand(String subject, Object choice, long boundMillis) implements In {}
        /** The engine has finished with the consumer: release it (or release it after the run ended for another reason). */
        record FinishCommand() implements In {}
        /** {@code CancelRun} was processed. */
        record CancelRequested() implements In {}
        /** The engine's thread was interrupted without a cancel: the run's deadline. */
        record RunDeadline() implements In {}
        /** The run's outcome is recorded. */
        record RunEnded() implements In {}
        /** The host is closing: the consumer is told to stop and is not waited for. */
        record HostClosing() implements In {}
        record Timer(TimerKind kind, long token) implements In {}
    }

    /** What the engine's one outstanding command resolves to. */
    sealed interface Resolved {
        record Attached() implements Resolved {}
        record Opened() implements Resolved {}
        record Receipt(Object body) implements Resolved {}
        record Intervened(Object receipt) implements Resolved {}
        /** {@code released}: the consumer confirmed it released its clients. */
        record Closed(boolean released) implements Resolved {}
        record Ended(Ending ending) implements Resolved {}
    }

    /** The messages of the host. */
    sealed interface Host {
        record Attached(long heartbeatMillis, long reattachMillis, boolean terminal, boolean resumeExpected) implements Host {}
        record Open(String subject, Object endpoints, long boundMillis, int delivery) implements Host {}
        record Invoke(String subject, Object request, long deadlineMillis, int delivery) implements Host {}
        record Intervene(String subject, Object choice, long boundMillis, int delivery) implements Host {}
        record Ping(long nonce) implements Host {}
        record Cancel(String subject, String reason) implements Host {}
        record Finish() implements Host {}
        record Fence(long currentEpoch) implements Host {}
    }

    /** The run events the session records. */
    sealed interface Ev {
        record Attached(long epoch, String consumer) implements Ev {}
        record Lost(long epoch, Phase phase, String cause) implements Ev {}
        record Reattached(long epoch, String consumer) implements Ev {}
        record Sent(String subject, int delivery, long epoch) implements Ev {}
        record Admitted(String subject, long epoch) implements Ev {}
        record Acked(String subject, int delivery, long epoch) implements Ev {}
        record Late(String subject, long epoch, String reason) implements Ev {}
        record Unknown(String subject, String reason) implements Ev {}
    }

    sealed interface Out {
        record Send(String stream, long epoch, Host message) implements Out {}
        record RefuseStream(String stream, Refusal why, String detail) implements Out {}
        record CloseStream(String stream) implements Out {}
        record Emit(Ev event) implements Out {}
        record Arm(TimerKind kind, long delayMillis, long token) implements Out {}
        record Disarm(TimerKind kind) implements Out {}
        record Resolve(Resolved resolved) implements Out {}
    }

    /** The one receipt contract: admits what the consumer reported for {@code subject}, or refuses it. */
    interface Admitter {
        /** @return null when admitted, otherwise why it was not (the run is then {@code Invalid}) */
        String admit(String subject, Object body);
    }

    // ---- the state ------------------------------------------------------------------------------------------------------

    private enum Kind { OPEN, INVOKE, INTERVENE, FINISH }

    private static final class Pending {
        final Kind kind;
        final String subject;
        final Object payload;
        final long boundMillis;
        int delivery;
        int acked;
        Pending(Kind kind, String subject, Object payload, long boundMillis) { this.kind = kind; this.subject = subject; this.payload = payload; this.boundMillis = boundMillis; }
    }

    private final Bounds bounds;
    private final Admitter admitter;
    private final String declarationDigest;
    private volatile Phase phase = Phase.AWAITING_BINDING;
    private volatile long epoch;
    private String stream;
    private String journalHolder;
    private String consumer;
    private boolean awaitingResume;
    private boolean released;
    /** The consumer opened its clients: the session now holds state (clients, producer identities, pending sends) that only the process that opened them has. */
    private boolean stateful;
    private boolean waitingForAttach;
    /** The consumer was told to stop on the current stream (a reattach is a new stream and is told again). */
    private boolean cancelSent;
    private volatile Ending ending;
    private Pending pending;
    private long nonce;
    private boolean pingOutstanding;
    private int missed;
    private long nextToken;
    private final Map<TimerKind, Long> armed = new EnumMap<>(TimerKind.class);
    private final Map<String, Object> admittedReceipts = new HashMap<>();
    /** Subjects the host has settled (an open completed, a receipt admitted, an intervention done): a consumer that reports one as its latest holds nothing newer. */
    private final java.util.Set<String> settled = new java.util.HashSet<>();

    BindingMachine(Bounds bounds, Admitter admitter, String declarationDigest) {
        this.bounds = Objects.requireNonNull(bounds);
        this.admitter = Objects.requireNonNull(admitter);
        this.declarationDigest = Objects.requireNonNull(declarationDigest);
    }

    Phase phase() { return phase; }
    long epoch() { return epoch; }
    boolean attached() { return stream != null && !released; }
    boolean detached() { return epoch > 0 && stream == null && !released && phase != Phase.TERMINAL; }
    Ending ending() { return ending; }
    boolean released() { return released; }

    // ---- the one entry point --------------------------------------------------------------------------------------------

    List<Out> on(In in) {
        var out = new ArrayList<Out>();
        if (in instanceof In.Attach a) attach(a, out);
        else if (in instanceof In.Client c) client(c, out);
        else if (in instanceof In.Dropped d) dropped(d, out);
        else if (in instanceof In.AwaitAttach) awaitAttach(out);
        else if (in instanceof In.OpenCommand c) open(c, out);
        else if (in instanceof In.InvokeCommand c) command(Phase.INVOKED, new Pending(Kind.INVOKE, c.subject(), c.request(), c.deadlineMillis()), out);
        else if (in instanceof In.IntervenCommand c) command(Phase.INTERVENING, new Pending(Kind.INTERVENE, c.subject(), c.choice(), c.boundMillis()), out);
        else if (in instanceof In.FinishCommand) finish(out);
        else if (in instanceof In.CancelRequested) cancel(true, out);
        else if (in instanceof In.RunDeadline) cancel(false, out);
        else if (in instanceof In.RunEnded) runEnded(out);
        else if (in instanceof In.HostClosing) hostClosing(out);
        else if (in instanceof In.Timer t) timer(t, out);
        else throw new IllegalArgumentException("unknown event " + in);
        return out;
    }

    // ---- attach -----------------------------------------------------------------------------------------------------------

    private void attach(In.Attach a, List<Out> out) {
        if (phase == Phase.TERMINAL) {
            // The run is over: the consumer is told so, with nothing redelivered, and the session is closed.
            out.add(new Out.Send(a.stream(), epoch, new Host.Attached(bounds.heartbeatMillis(), bounds.reattachMillis(), true, false)));
            out.add(new Out.CloseStream(a.stream()));
            return;
        }
        if (a.epoch() < 1) { out.add(new Out.RefuseStream(a.stream(), Refusal.INVALID_ARGUMENT, "an epoch of at least 1 is claimed")); return; }
        if (!declarationDigest.equals(a.digest())) { out.add(new Out.RefuseStream(a.stream(), Refusal.INVALID_ARGUMENT, "the declaration digest is not the run's")); return; }
        if (a.epoch() < epoch || released) {
            // A lower epoch is a session that was replaced; once the consumer confirmed its release nothing is left to attach to.
            out.add(new Out.Send(a.stream(), epoch, new Host.Fence(epoch)));
            out.add(new Out.CloseStream(a.stream()));
            return;
        }
        if (a.epoch() == epoch) { out.add(new Out.RefuseStream(a.stream(), Refusal.ALREADY_EXISTS, "a session already holds epoch " + epoch)); return; }
        boolean first = epoch == 0;
        if (!first && stateful && !a.consumer().equals(journalHolder)) {
            replaced(a, out);
            return;
        }
        if (stream != null) {
            // Taking over a live session: the one before is fenced, and its stream ended.
            out.add(new Out.Emit(new Ev.Lost(epoch, phase, "fenced by epoch " + a.epoch())));
            out.add(new Out.Send(stream, epoch, new Host.Fence(a.epoch())));
            out.add(new Out.CloseStream(stream));
        }
        epoch = a.epoch();
        stream = a.stream();
        consumer = a.consumer();
        if (first) journalHolder = a.consumer();
        pingOutstanding = false;
        missed = 0;
        cancelSent = false;
        out.add(new Out.Emit(first ? new Ev.Attached(epoch, consumer) : new Ev.Reattached(epoch, consumer)));
        disarm(TimerKind.ATTACH, out);
        disarm(TimerKind.REATTACH, out);
        arm(TimerKind.HEARTBEAT, bounds.heartbeatMillis(), out);
        out.add(new Out.Send(stream, epoch, new Host.Attached(bounds.heartbeatMillis(), bounds.reattachMillis(), false, !first)));
        if (first) {
            if (waitingForAttach) { waitingForAttach = false; out.add(new Out.Resolve(new Resolved.Attached())); }
            deliverPending(out);
        } else {
            awaitingResume = true;
            arm(TimerKind.RESUME, bounds.reattachMillis(), out);
        }
    }

    /**
     * A different process asks to serve a session whose clients were opened by another. A Kafka client is stateful (producer identity and epoch, pending
     * sends, transactions, assignments, the product's own state), and an invocation not being outstanding does not mean that state is not needed, so
     * transport reconnection is not replacement of the implementation: the stranger is refused, and nothing re-opens clients on its behalf. If the
     * session that held the state is still attached it is left alone; if it is lost, the state is lost with it and the run ends, never a pass.
     */
    private void replaced(In.Attach a, List<Out> out) {
        out.add(new Out.RefuseStream(a.stream(), Refusal.REPLACED, "the session's clients were opened by another process: a different process cannot continue it"));
        if (stream != null || released) return;
        var why = "the process that opened the session's clients is gone and another cannot recover their state";
        if (ambiguous()) unknown(pending.subject, why, out);
        else end(new Ending(EndKind.INFRASTRUCTURE, "binding session replaced: " + why), out);
        releaseGone(out);
    }

    private void awaitAttach(List<Out> out) {
        if (ending != null) { out.add(new Out.Resolve(new Resolved.Ended(ending))); return; }
        if (epoch > 0) { out.add(new Out.Resolve(new Resolved.Attached())); return; }
        waitingForAttach = true;
        arm(TimerKind.ATTACH, bounds.attachMillis(), out);
    }

    // ---- the engine's commands ----------------------------------------------------------------------------------------------

    private void open(In.OpenCommand c, List<Out> out) {
        if (refuseCommand(out)) return;
        if (phase != Phase.AWAITING_BINDING) throw new IllegalStateException("open while " + phase);
        phase = Phase.OPENING;
        pending = new Pending(Kind.OPEN, c.subject(), c.endpoints(), c.boundMillis());
        arm(TimerKind.OPEN, c.boundMillis(), out);
        deliverPending(out);
    }

    private void command(Phase into, Pending command, List<Out> out) {
        if (refuseCommand(out)) return;
        if (phase != Phase.READY) throw new IllegalStateException("a command while " + phase + ": the engine issues one command at a time, after the last was resolved");
        phase = into;
        pending = command;
        arm(TimerKind.DEADLINE, command.boundMillis, out);
        deliverPending(out);
    }

    /** The engine asks for something after the run was already ended or cancelled: it is told, and nothing is sent. */
    private boolean refuseCommand(List<Out> out) {
        if (ending != null) { out.add(new Out.Resolve(new Resolved.Ended(ending))); return true; }
        return false;
    }

    private void finish(List<Out> out) {
        if (released || epoch == 0) {
            // Nothing to release: no consumer ever attached, or it already confirmed.
            out.add(new Out.Resolve(new Resolved.Closed(released)));
            return;
        }
        pending = new Pending(Kind.FINISH, "finish", null, bounds.cleanupMillis());
        if (phase != Phase.TERMINAL) phase = ending == null ? Phase.FINISHING : Phase.CANCELLING;
        armIfAbsent(TimerKind.CLEANUP, bounds.cleanupMillis(), out);
        deliverPending(out);
    }

    /** Sends what the engine asked for, when there is a stream to send it on and the consumer has said where it stands (after a reattach). */
    private void deliverPending(List<Out> out) {
        if (pending == null || stream == null || released || awaitingResume) return;
        var p = pending;
        switch (p.kind) {
            case OPEN -> out.add(new Out.Send(stream, epoch, new Host.Open(p.subject, p.payload, p.boundMillis, ++p.delivery)));
            case INVOKE -> out.add(new Out.Send(stream, epoch, new Host.Invoke(p.subject, p.payload, p.boundMillis, ++p.delivery)));
            case INTERVENE -> out.add(new Out.Send(stream, epoch, new Host.Intervene(p.subject, p.payload, p.boundMillis, ++p.delivery)));
            case FINISH -> {
                // A run that is ending for another reason tells the consumer to stop, once on each stream; one that finished well tells it so.
                if (ending == null) out.add(new Out.Send(stream, epoch, new Host.Finish()));
                else if (!cancelSent) { cancelSent = true; out.add(new Out.Send(stream, epoch, new Host.Cancel("", reason()))); }
                return;
            }
        }
        out.add(new Out.Emit(new Ev.Sent(p.subject, p.delivery, epoch)));
    }

    private String reason() { return ending != null ? ending.detail() : "the run was cancelled"; }

    // ---- the consumer's messages --------------------------------------------------------------------------------------------

    private void client(In.Client c, List<Out> out) {
        var msg = c.msg();
        if (phase == Phase.TERMINAL || !c.stream().equals(stream) || c.epoch() != epoch) {
            // A message of a fenced or lost session, or of an ended run: refused and recorded, never acted on.
            if (msg instanceof Msg.Receipt r) out.add(new Out.Emit(new Ev.Late(r.subject(), c.epoch(), phase == Phase.TERMINAL ? "the run has ended" : "the session is not the current one")));
            out.add(new Out.Send(c.stream(), epoch, new Host.Fence(epoch)));
            out.add(new Out.CloseStream(c.stream()));
            return;
        }
        if (awaitingResume && !(msg instanceof Msg.Resume) && !(msg instanceof Msg.Pong) && !(msg instanceof Msg.Detach)) {
            // A reattach must say where the consumer stands before anything else: without it nothing outstanding can be decided.
            awaitingResume = false;
            disarm(TimerKind.RESUME, out);
            if (ambiguous()) unknown(pending.subject, "the consumer reattached without saying where it stands", out);
            else end(new Ending(EndKind.INFRASTRUCTURE, "binding protocol violation: a reattach is followed by a resume"), out);
            return;
        }
        if (msg instanceof Msg.Ack a) ack(a, out);
        else if (msg instanceof Msg.Opened o) opened(o, out);
        else if (msg instanceof Msg.Receipt r) receipt(r.subject(), r.body(), out);
        else if (msg instanceof Msg.Intervened i) intervened(i, out);
        else if (msg instanceof Msg.Failure f) failure(f, out);
        else if (msg instanceof Msg.Barrier b) end(new Ending(EndKind.INFRASTRUCTURE, "binding protocol violation: the plan awaits no barrier, yet barrier '" + b.name() + "' was reached"), out);
        else if (msg instanceof Msg.Pong p) { if (p.nonce() == nonce) { pingOutstanding = false; missed = 0; } }
        else if (msg instanceof Msg.Resume r) resume(r, out);
        else if (msg instanceof Msg.Closed) closed(out);
        else if (msg instanceof Msg.Detach) dropped(new In.Dropped(c.stream(), "the consumer detached"), out);
    }

    private boolean ambiguous() {
        return pending != null && (phase == Phase.INVOKED || phase == Phase.ACKED || phase == Phase.INTERVENING || phase == Phase.INTERVENING_ACKED);
    }

    private void ack(Msg.Ack a, List<Out> out) {
        if (pending == null || !pending.subject.equals(a.subject())) return;
        if (a.delivery() > pending.acked) pending.acked = a.delivery();
        out.add(new Out.Emit(new Ev.Acked(a.subject(), a.delivery(), epoch)));
        if (a.delivery() != pending.delivery) return; // an acknowledgement of an earlier delivery: recorded, not a state change
        if (phase == Phase.INVOKED) phase = Phase.ACKED;
        else if (phase == Phase.INTERVENING) phase = Phase.INTERVENING_ACKED;
    }

    private void opened(Msg.Opened o, List<Out> out) {
        if (pending == null || pending.kind != Kind.OPEN || !pending.subject.equals(o.openId())) return;
        completeOpen(out);
    }

    private void completeOpen(List<Out> out) {
        stateful = true;
        disarm(TimerKind.OPEN, out);
        settled.add(pending.subject);
        pending = null;
        phase = Phase.READY;
        out.add(new Out.Resolve(new Resolved.Opened()));
    }

    private void receipt(String subject, Object body, List<Out> out) {
        if (pending == null || pending.kind != Kind.INVOKE || !pending.subject.equals(subject)) {
            if (admittedReceipts.containsKey(subject)) {
                // The same receipt again is acknowledged without effect; a different one for an admitted invocation is a conflict.
                if (!Objects.equals(admittedReceipts.get(subject), body)) end(new Ending(EndKind.INFRASTRUCTURE, "conflicting receipt for " + subject), out);
                return;
            }
            out.add(new Out.Emit(new Ev.Late(subject, epoch, ending != null ? "the run was already ending" : "the invocation is not outstanding")));
            return;
        }
        var refusal = admitter.admit(subject, body);
        disarm(TimerKind.DEADLINE, out);
        pending = null;
        phase = Phase.READY;
        if (refusal != null) {
            ending = new Ending(EndKind.INVALID, refusal);
            out.add(new Out.Resolve(new Resolved.Ended(ending)));
            return;
        }
        admittedReceipts.put(subject, body);
        settled.add(subject);
        out.add(new Out.Emit(new Ev.Admitted(subject, epoch)));
        out.add(new Out.Resolve(new Resolved.Receipt(body)));
    }

    private void intervened(Msg.Intervened i, List<Out> out) {
        if (pending == null || pending.kind != Kind.INTERVENE) {
            out.add(new Out.Emit(new Ev.Late("intervention", epoch, "no intervention is outstanding")));
            return;
        }
        completeIntervention(i.receipt(), out);
    }

    private void completeIntervention(Object receipt, List<Out> out) {
        disarm(TimerKind.DEADLINE, out);
        out.add(new Out.Emit(new Ev.Admitted(pending.subject, epoch)));
        settled.add(pending.subject);
        pending = null;
        phase = Phase.READY;
        out.add(new Out.Resolve(new Resolved.Intervened(receipt)));
    }

    private void failure(Msg.Failure f, List<Out> out) {
        if (f.kind() == FailureKind.UNKNOWN_OUTCOME) {
            unknown(f.subject(), "the consumer cannot say whether it performed the operation: " + f.detail(), out);
            return;
        }
        end(new Ending(EndKind.INFRASTRUCTURE, "binding failed (" + f.kind().name().toLowerCase() + "): " + f.detail()), out);
    }

    private void closed(List<Out> out) {
        if (pending != null && pending.kind == Kind.FINISH || ending != null) {
            released = true;
            if (stream != null) out.add(new Out.CloseStream(stream));
            stream = null;
            for (var kind : new TimerKind[] {TimerKind.CLEANUP, TimerKind.HEARTBEAT, TimerKind.REATTACH, TimerKind.RESUME}) disarm(kind, out);
            if (pending != null && pending.kind == Kind.FINISH) { pending = null; out.add(new Out.Resolve(new Resolved.Closed(true))); }
            return;
        }
        end(new Ending(EndKind.INFRASTRUCTURE, "binding closed before it was asked to finish"), out);
    }

    // ---- resume: what a reattach decides -------------------------------------------------------------------------------------

    private void resume(Msg.Resume r, List<Out> out) {
        if (!awaitingResume) return;
        awaitingResume = false;
        disarm(TimerKind.RESUME, out);
        if (pending != null && pending.delivery == 0 && pending.kind != Kind.FINISH) { deliverPending(out); return; } // never delivered: nothing can have happened
        switch (phase) {
            case OPENING -> {
                if (r.state() == ResumeState.OPEN_DONE) completeOpen(out);
                else deliverPending(out); // Open is idempotent by contract: opening clients has no Kafka effect beyond connections
            }
            case INVOKED, INTERVENING -> decide(r, false, out);
            case ACKED, INTERVENING_ACKED -> decide(r, true, out);
            case FINISHING -> deliverPending(out); // Finish is idempotent: already released is a success
            case CANCELLING -> {
                if (pending != null) deliverPending(out);
                else if (!cancelSent) { cancelSent = true; out.add(new Out.Send(stream, epoch, new Host.Cancel("", reason()))); }
            }
            case AWAITING_BINDING, READY, TERMINAL -> { /* nothing outstanding: the host simply continues */ }
        }
    }

    /** Rules D1 to D4 of the design for one outstanding invocation or intervention after a reattach. */
    private void decide(Msg.Resume r, boolean acked, List<Out> out) {
        var p = pending;
        // A consumer reports on the latest delivery it holds. When that is one the host has already settled, it holds nothing newer than that: it never saw
        // the outstanding delivery, which is exactly NOT_SEEN (attested by the same consumer instance only, as ever).
        if (!r.subject().isEmpty() && !p.subject.equals(r.subject()) && settled.contains(r.subject())
                && (r.state() == ResumeState.COMPLETED || r.state() == ResumeState.OPEN_DONE)) r = new Msg.Resume("", ResumeState.NOT_SEEN, null);
        // A consumer that never saw the delivery cannot name it: it says NOT_SEEN (or UNKNOWN) about nothing in particular. Every other state names the subject.
        boolean named = !r.subject().isEmpty();
        if (named && !p.subject.equals(r.subject())) { unknown(p.subject, "the consumer reported on '" + r.subject() + "' and not on the outstanding '" + p.subject + "'", out); return; }
        if (!named && r.state() != ResumeState.NOT_SEEN && r.state() != ResumeState.UNKNOWN) { unknown(p.subject, "the consumer reported " + r.state() + " without naming what it is about", out); return; }
        switch (r.state()) {
            case COMPLETED -> {
                if (r.receipt() == null) { unknown(p.subject, "the consumer reported the operation completed and gave no receipt", out); return; }
                if (p.kind == Kind.INVOKE) receipt(p.subject, r.receipt(), out);
                else completeIntervention(r.receipt(), out);
            }
            case STARTED -> {
                // It is performing it and will send the receipt: the delivery is as good as acknowledged, and the deadline keeps running.
                if (p.acked < p.delivery) p.acked = p.delivery;
                phase = p.kind == Kind.INVOKE ? Phase.ACKED : Phase.INTERVENING_ACKED;
            }
            case NOT_SEEN, RECEIVED_NOT_STARTED -> {
                if (acked) {
                    unknown(p.subject, "the delivery was acknowledged, yet the consumer reports it as not acted on (" + r.state() + "): its effect cannot be known", out);
                } else if (consumer == null || !consumer.equals(journalHolder)) {
                    unknown(p.subject, "a fresh consumer process cannot attest from a journal it does not hold that it never acted on the delivery", out);
                } else {
                    // Provably not acted on: the same invocation, once more.
                    deliverPending(out);
                }
            }
            case UNKNOWN, OPEN_DONE -> unknown(p.subject, "the consumer cannot say whether it performed the operation", out);
        }
    }

    private void unknown(String subject, String reason, List<Out> out) {
        out.add(new Out.Emit(new Ev.Unknown(subject, reason)));
        end(new Ending(EndKind.INFRASTRUCTURE, "unknown outcome: " + subject + ": " + reason), out);
    }

    // ---- ending, cancelling, losing -------------------------------------------------------------------------------------------

    /**
     * The session decides the run ends. The engine's outstanding call is answered, the consumer is asked to release what it holds, and every later
     * command is refused with the same ending: the first reason stands.
     */
    private void end(Ending why, List<Out> out) {
        if (ending == null) ending = why;
        windDown(out);
    }

    private void cancel(boolean explicit, List<Out> out) {
        if (phase == Phase.TERMINAL) return;
        if (ending == null) ending = explicit ? new Ending(EndKind.CANCELLED, "the run was cancelled") : new Ending(EndKind.DEADLINE, "the run's deadline passed");
        windDown(out);
    }

    /** Answers the engine's outstanding call with the ending, tells the consumer to stop and gives it the cleanup bound to release. */
    private void windDown(List<Out> out) {
        disarm(TimerKind.DEADLINE, out);
        disarm(TimerKind.OPEN, out);
        var outstanding = pending;
        boolean finishing = outstanding != null && outstanding.kind == Kind.FINISH;
        if (!finishing) pending = null;
        if (phase != Phase.TERMINAL) phase = Phase.CANCELLING;
        if (stream != null && !released) {
            if (!cancelSent) {
                cancelSent = true;
                out.add(new Out.Send(stream, epoch, new Host.Cancel(outstanding == null || finishing ? "" : outstanding.subject, reason())));
            }
            armIfAbsent(TimerKind.CLEANUP, bounds.cleanupMillis(), out);
        }
        if (waitingForAttach) { waitingForAttach = false; out.add(new Out.Resolve(new Resolved.Ended(ending))); }
        else if (outstanding != null && !finishing) out.add(new Out.Resolve(new Resolved.Ended(ending)));
    }

    /** The host is shutting down: what was cancelled is released at once, because there is no host left to wait for it. */
    private void hostClosing(List<Out> out) {
        if (phase == Phase.TERMINAL || released) return;
        if (ending == null) ending = new Ending(EndKind.CANCELLED, "the host is closing");
        windDown(out);
        if (stream != null) { out.add(new Out.CloseStream(stream)); stream = null; }
        releaseGone(out);
    }

    private void dropped(In.Dropped d, List<Out> out) {
        if (!d.stream().equals(stream)) return; // a stream that is no longer the session's: nothing to lose
        stream = null;
        awaitingResume = false;
        disarm(TimerKind.HEARTBEAT, out);
        disarm(TimerKind.RESUME, out);
        if (released || phase == Phase.TERMINAL) return;
        out.add(new Out.Emit(new Ev.Lost(epoch, phase, d.cause())));
        arm(TimerKind.REATTACH, bounds.reattachMillis(), out);
    }

    private void runEnded(List<Out> out) {
        if (phase == Phase.TERMINAL) return;
        phase = Phase.TERMINAL;
        for (var kind : TimerKind.values()) disarm(kind, out);
        if (waitingForAttach || pending != null) {
            waitingForAttach = false;
            pending = null;
            out.add(new Out.Resolve(new Resolved.Ended(ending != null ? ending : new Ending(EndKind.INFRASTRUCTURE, "the run ended"))));
        }
        if (stream != null) { out.add(new Out.CloseStream(stream)); stream = null; }
    }

    // ---- timers --------------------------------------------------------------------------------------------------------------

    private void timer(In.Timer t, List<Out> out) {
        if (!Objects.equals(armed.get(t.kind()), t.token())) return; // stale: its subject was settled before it fired
        armed.remove(t.kind());
        switch (t.kind()) {
            case ATTACH -> { if (epoch == 0 && waitingForAttach) end(new Ending(EndKind.INFRASTRUCTURE, "binding never attached"), out); }
            case REATTACH -> reattachExpired(out);
            case RESUME -> {
                awaitingResume = false;
                if (ambiguous()) unknown(pending.subject, "the consumer reattached and never said where it stands", out);
                else end(new Ending(EndKind.INFRASTRUCTURE, "binding lost: no resume after the reattach"), out);
            }
            case OPEN -> { if (pending != null && pending.kind == Kind.OPEN) end(new Ending(EndKind.INFRASTRUCTURE, "binding did not open within its bound"), out); }
            case DEADLINE -> { if (pending != null && (pending.kind == Kind.INVOKE || pending.kind == Kind.INTERVENE)) end(new Ending(EndKind.INFRASTRUCTURE, "binding exceeded bound: " + pending.subject), out); }
            case CLEANUP -> cleanupExpired(out);
            case HEARTBEAT -> heartbeat(out);
        }
    }

    private void reattachExpired(List<Out> out) {
        if (stream != null || released) return;
        boolean cleanup = phase == Phase.FINISHING || phase == Phase.CANCELLING;
        if (ending == null) ending = new Ending(EndKind.INFRASTRUCTURE, cleanup ? "binding lost during cleanup" : "binding lost");
        windDown(out);
        // The consumer is gone and will not be told: whatever it held, the host can no longer ask it to release.
        releaseGone(out);
    }

    private void cleanupExpired(List<Out> out) {
        if (released) return;
        // A consumer that is gone is lost, not slow: the reason reports which it is.
        if (ending == null) ending = new Ending(EndKind.INFRASTRUCTURE, stream == null ? "binding lost during cleanup" : "binding did not close within the cleanup bound");
        windDown(out);
        if (stream != null) { out.add(new Out.CloseStream(stream)); stream = null; }
        releaseGone(out);
    }

    /** The consumer did not confirm its release within the bound the host allows: the host stops waiting. */
    private void releaseGone(List<Out> out) {
        released = true;
        for (var kind : new TimerKind[] {TimerKind.CLEANUP, TimerKind.HEARTBEAT, TimerKind.REATTACH, TimerKind.RESUME}) disarm(kind, out);
        if (pending != null && pending.kind == Kind.FINISH) { pending = null; out.add(new Out.Resolve(new Resolved.Closed(false))); }
    }

    private void heartbeat(List<Out> out) {
        if (stream == null || released) return;
        if (pingOutstanding) missed++;
        if (missed >= bounds.missBudget()) {
            // A miss budget exhausted is a drop: the session is lost, not the run.
            var lost = stream;
            out.add(new Out.CloseStream(lost));
            dropped(new In.Dropped(lost, "heartbeat: " + missed + " consecutive pings unanswered"), out);
            return;
        }
        pingOutstanding = true;
        out.add(new Out.Send(stream, epoch, new Host.Ping(++nonce)));
        arm(TimerKind.HEARTBEAT, bounds.heartbeatMillis(), out);
    }

    private void arm(TimerKind kind, long delayMillis, List<Out> out) {
        long token = ++nextToken;
        armed.put(kind, token);
        out.add(new Out.Arm(kind, delayMillis, token));
    }

    private void armIfAbsent(TimerKind kind, long delayMillis, List<Out> out) {
        if (!armed.containsKey(kind)) arm(kind, delayMillis, out);
    }

    private void disarm(TimerKind kind, List<Out> out) {
        if (armed.remove(kind) != null) out.add(new Out.Disarm(kind));
    }
}
