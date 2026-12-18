// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A consumer, as a state machine of its own with a journal and a product it acts on, for the disconnect matrix. It does what the protocol asks of a
 * consumer: journal a delivery, acknowledge it, then act, then report; and on a reattach it says where it stands from that journal. The product counts
 * how many times it performed each operation, which is the quantity the matrix bounds: an effect is performed at most once on every path.
 */
final class StubConsumer {

    /** What the consumer does with a delivery it receives. */
    enum Stance {
        /** Journal, acknowledge, act, report at once. */
        PROMPT,
        /** Journal and nothing else: it has not started. */
        RECEIVE_ONLY,
        /** Journal, acknowledge, act and hold the report back (it is still running as far as the host can tell). */
        ACT_AND_HOLD,
        /** The negative control: act and drop without ever acknowledging. */
        ACT_WITHOUT_ACK
    }

    private final BindingWorld world;
    final String instance;
    Stance stance = Stance.PROMPT;
    String stream;
    long epoch;
    /** Deliveries received, as {@code subject#delivery}: this is the journal the consumer attests from. */
    final List<String> journal = new ArrayList<>();
    /** The product's own count of each operation it performed, shared by every process of the consumer: the quantity the matrix bounds. */
    final Map<String, Integer> performed;
    final Set<String> started = new HashSet<>();
    final Map<String, Object> reports = new HashMap<>();
    final Set<String> settled = new HashSet<>();
    boolean opened;
    /** What a Kafka client is: state only the process that opened it has (a producer identity here). Nothing can be performed without it. */
    final Map<String, Long> clients = new HashMap<>();
    private static long identities;
    boolean released;
    boolean fenced;
    /** A consumer whose replies are lost on the way: it does everything and the host hears nothing. */
    boolean muted;
    /** Whether this process holds the journal of the first session: a fresh process after a crash holds none. */
    final boolean holdsJournal;
    private final Map<String, Integer> handled = new HashMap<>();
    private String unsettled;

    StubConsumer(BindingWorld world, String instance, boolean holdsJournal, Map<String, Integer> product) {
        this.world = world;
        this.performed = product;
        this.instance = instance;
        this.holdsJournal = holdsJournal;
    }

    /** Opens a stream at {@code epoch} and attaches; the reply is handled by {@link #pump}. */
    StubConsumer connect(String stream, long epoch) {
        this.stream = stream;
        this.epoch = epoch;
        world.attach(stream, epoch, instance);
        return this;
    }

    /** Handles everything the host wrote to this stream since the last call, in order. */
    void pump() {
        var messages = new ArrayList<>(world.wire.to(stream));
        int from = handled.getOrDefault(stream, 0);
        for (int i = from; i < messages.size(); i++) {
            handled.put(stream, i + 1);
            handle(messages.get(i));
        }
    }

    void handle(BindingMachine.Host m) {
        if (m instanceof BindingMachine.Host.Attached attached) {
            if (epoch > 1 && !attached.terminal()) send(resume());
        } else if (m instanceof BindingMachine.Host.Open o) {
            journal.add(o.subject() + "#" + o.delivery());
            unsettled = o.subject();
            if (stance == Stance.RECEIVE_ONLY) return;
            ack(o.subject(), o.delivery());
            opened = true; // opening clients is idempotent: it closes what it opened under the prefix and opens again
            clients.clear();
            clients.put("producer", ++identities);
            settled.add(o.subject());
            send(new BindingMachine.Msg.Opened(o.subject()));
        } else if (m instanceof BindingMachine.Host.Invoke i) {
            deliver(i.subject(), i.delivery(), false);
        } else if (m instanceof BindingMachine.Host.Intervene i) {
            deliver(i.subject(), i.delivery(), true);
        } else if (m instanceof BindingMachine.Host.Ping p) {
            send(new BindingMachine.Msg.Pong(p.nonce()));
        } else if (m instanceof BindingMachine.Host.Finish || m instanceof BindingMachine.Host.Cancel) {
            released = true;
            send(new BindingMachine.Msg.Closed());
        } else if (m instanceof BindingMachine.Host.Fence) {
            fenced = true;
        }
    }

    private void deliver(String subject, int delivery, boolean intervention) {
        journal.add(subject + "#" + delivery);
        unsettled = subject;
        switch (stance) {
            case RECEIVE_ONLY -> { }
            case PROMPT -> { ack(subject, delivery); act(subject); report(subject, intervention); }
            case ACT_AND_HOLD -> { ack(subject, delivery); act(subject); }
            case ACT_WITHOUT_ACK -> act(subject);
        }
    }

    void send(BindingMachine.Msg msg) { if (!muted) world.say(stream, epoch, msg); }

    private void ack(String subject, int delivery) { send(new BindingMachine.Msg.Ack(subject, delivery)); }

    private void act(String subject) {
        if (clients.isEmpty()) performed.merge("stateless:" + subject, 1, Integer::sum); // an operation with no client to perform it on: never to be reached
        performed.merge(subject, 1, Integer::sum);
        started.add(subject);
        reports.put(subject, "receipt-" + subject);
    }

    private void report(String subject, boolean intervention) {
        settled.add(subject);
        send(intervention ? new BindingMachine.Msg.Intervened(reports.get(subject)) : new BindingMachine.Msg.Receipt(subject, reports.get(subject)));
    }

    /** Sends the receipt the consumer was holding back. */
    void release(String subject, boolean intervention) { report(subject, intervention); }

    /** Where the consumer stands, from its journal alone: a fresh process holds none and cannot attest to anything. */
    BindingMachine.Msg resume() {
        if (!holdsJournal) return new BindingMachine.Msg.Resume("", BindingMachine.ResumeState.UNKNOWN, null);
        if (unsettled == null || settled.contains(unsettled)) {
            return opened ? new BindingMachine.Msg.Resume("", BindingMachine.ResumeState.NOT_SEEN, null)
                    : new BindingMachine.Msg.Resume("", BindingMachine.ResumeState.NOT_SEEN, null);
        }
        var subject = unsettled;
        if (subject.endsWith("/open")) return new BindingMachine.Msg.Resume(subject, opened ? BindingMachine.ResumeState.OPEN_DONE : BindingMachine.ResumeState.RECEIVED_NOT_STARTED, null);
        if (!started.contains(subject)) return new BindingMachine.Msg.Resume(subject, BindingMachine.ResumeState.RECEIVED_NOT_STARTED, null);
        if (reports.containsKey(subject) && completed)
            return new BindingMachine.Msg.Resume(subject, BindingMachine.ResumeState.COMPLETED, new BindingMachine.Msg.Receipt(subject, reports.get(subject)).body());
        return new BindingMachine.Msg.Resume(subject, BindingMachine.ResumeState.STARTED, null);
    }

    private boolean completed;

    /** The consumer finished the work it was holding the report of: a reattach now says COMPLETED, with the stored receipt. */
    void completeHeld() { completed = true; }

    int performedCount(String subject) { return performed.getOrDefault(subject, 0); }

    Set<String> subjectsPerformed() { return performed.keySet(); }

    boolean sawDelivery(String subject, int delivery) { return journal.contains(subject + "#" + delivery); }
}
