// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;

/**
 * A relay between the system under test and one broker of a real Kafka cluster (ADR-0021). It reads each frame with
 * the Kafka client's own protocol classes, records what it saw, and acts only at the two points it controls:
 *
 * <ul>
 *   <li><b>P1</b>, a request read in full from the client and not yet forwarded: {@code BEFORE_APPLY}. Nothing has
 *       reached the broker, so the request has had no effect there, by construction.
 *   <li><b>P2</b>, the broker's genuine response read in full and not yet written to the client: {@code BEFORE_SEND}
 *       (ADR-0015 section 2). A response exists and can be held.
 * </ul>
 *
 * <p>It has no point between the broker finishing a request and writing its response, so it offers no other phase.
 * What the broker did with a request is established by what the independent witness reads from the log, never by
 * this class. A response held at P2 blocks the later responses of its connection, as on a real broker, and is
 * discarded, never written, when the connection ends or the session closes.
 */
final class KafkaInterposer implements AutoCloseable {

    /** The largest frame relayed: the broker's own default for {@code socket.request.max.bytes}. */
    static final int MAX_FRAME_BYTES = 100 * 1024 * 1024;

    private final InetSocketAddress upstream;
    private final int brokerId;
    private final EventLog log;
    private final RuleEngine rules;
    private final ServerSocket server;
    private final Map<ConnectionId, Connection> connections = new ConcurrentHashMap<>();
    private final List<ConnectionId> accepted = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final Map<HoldId, Hold> holds = new ConcurrentHashMap<>();
    /** The outcome each hold reached, by rule, in the order the holds were made: a release asked again returns what was established. */
    private final Map<RuleId, List<HoldOutcome>> established = new ConcurrentHashMap<>();
    private final AtomicLong connectionSequence = new AtomicLong();
    private final AtomicLong requestSequence = new AtomicLong();
    private final AtomicLong holdSequence = new AtomicLong();
    private final AtomicInteger unattributed = new AtomicInteger();
    private final AtomicBoolean closed = new AtomicBoolean();
    /** The pump threads still running: closing waits for them, so what they were about to record is recorded before the log closes. */
    final java.util.Set<Thread> pumps = ConcurrentHashMap.newKeySet();
    private final Thread acceptor;
    /** Run by the acceptor between accepting a socket and registering it; a test places a barrier here. */
    volatile Runnable afterAccept = () -> {};
    /** How long close() waits for the acceptor and the relay threads before it reports the teardown as incomplete. */
    volatile java.time.Duration drainBound = java.time.Duration.ofSeconds(5);

    /** Reserves the listening port before the cluster exists, because the cluster has to advertise it. */
    static ServerSocket reserve(InetSocketAddress listen) {
        ServerSocket socket = null;
        try {
            socket = new ServerSocket();
            socket.setReuseAddress(false);
            socket.bind(listen);
            return socket;
        } catch (IOException e) {
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // The reservation failed; nothing is left to release.
                }
            }
            throw new BackendError.ResourceExhausted("the interposer cannot listen on " + listen + ": " + e.getMessage());
        }
    }

    /** Starts relaying on a port reserved with {@link #reserve}, to the broker at {@code upstream}. */
    KafkaInterposer(ServerSocket reserved, InetSocketAddress upstream, int brokerId, EventLog log, RuleEngine rules) {
        this.upstream = upstream;
        this.brokerId = brokerId;
        this.log = log;
        this.rules = rules;
        this.server = reserved;
        this.acceptor = new Thread(this::acceptLoop, "kestrel-interposer-accept-" + server.getLocalPort());
        acceptor.setDaemon(true);
        acceptor.start();
    }

    int port() {
        return server.getLocalPort();
    }

    /** How many requests were relayed without being decoded, because their API or version is not one this parser knows. */
    int unattributedRequests() {
        return unattributed.get();
    }

    /** Every connection accepted so far, which a witness-isolation check compares with what it expects. */
    List<ConnectionId> acceptedConnections() {
        return List.copyOf(accepted);
    }

    private void acceptLoop() {
        while (!closed.get()) {
            Socket client;
            try {
                client = server.accept();
            } catch (IOException e) {
                return;
            }
            afterAccept.run();
            // Accepted while the interposer was closing: it is not part of what close() drains, so it is never registered.
            if (closed.get()) {
                closeQuietly(client);
                return;
            }
            ConnectionId id = new ConnectionId("conn-" + connectionSequence.incrementAndGet());
            Connection connection = new Connection(id, client);
            accepted.add(id);
            connections.put(id, connection);
            connection.start();
        }
    }

    /** Releases the responses held by {@code rule}; the outcomes of every hold this resolved. */
    List<HoldOutcome> release(RuleId rule) {
        for (Hold hold : List.copyOf(holds.values())) {
            if (hold.rule.equals(rule)) {
                hold.resolve(HoldState.RELEASED, HoldCause.RELEASE_REQUESTED);
            }
        }
        // Whatever the holds of the rule reached, now or before: a hold resolves once, and asking again does not change it.
        return List.copyOf(established.getOrDefault(rule, List.of()));
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            server.close();
        } catch (IOException ignored) {
            // The listener is going away; there is nothing more to release on it.
        }
        // The acceptor stops first: a connection it was about to register would otherwise be missing from the set drained below.
        long deadline = System.nanoTime() + drainBound.toNanos();
        List<String> incomplete = new ArrayList<>();
        if (!joinUntil(acceptor, deadline)) {
            incomplete.add(acceptor.getName());
        }
        for (Connection connection : List.copyOf(connections.values())) {
            connection.close(ConnectionCloseReason.SHUTDOWN, Optional.empty(), Optional.empty());
        }
        // A response held on a connection is discarded when the connection closes, and the thread that was waiting records the
        // terminal ResponseReleased. The session closes its event log next, so the close does not return until those threads are done:
        // otherwise the record could meet a closed log and the trace would lose the end of the hold.
        for (Thread pump : List.copyOf(pumps)) {
            if (!joinUntil(pump, deadline)) {
                incomplete.add(pump.getName());
            }
        }
        if (!incomplete.isEmpty()) {
            // Not a complete shutdown: what these threads were about to record may be missing from the trace.
            throw new IllegalStateException("the interposer on port " + server.getLocalPort() + " did not stop within "
                    + drainBound + "; still running: " + incomplete);
        }
    }

    /** Whether {@code thread} ended before {@code deadline} (a {@link System#nanoTime} value); an interrupt is restored and counts as not ended. */
    private static boolean joinUntil(Thread thread, long deadline) {
        try {
            long remaining = deadline - System.nanoTime();
            if (remaining > 0) {
                thread.join(Math.max(1, remaining / 1_000_000));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return !thread.isAlive();
    }

    /** One response held at P2, resolved exactly once. */
    private final class Hold {
        final HoldId id;
        final RuleId rule;
        final RequestId request;
        private HoldState state;
        private HoldCause cause;

        Hold(HoldId id, RuleId rule, RequestId request) {
            this.id = id;
            this.rule = rule;
            this.request = request;
        }

        synchronized Optional<HoldOutcome> resolve(HoldState newState, HoldCause newCause) {
            if (state != null) {
                return Optional.empty();
            }
            state = newState;
            cause = newCause;
            holds.remove(id);
            HoldOutcome outcome = new HoldOutcome(id, request, newState, newCause);
            established.compute(rule, (key, outcomes) -> {
                List<HoldOutcome> updated = outcomes == null ? new ArrayList<>() : new ArrayList<>(outcomes);
                updated.add(outcome);
                return List.copyOf(updated);
            });
            notifyAll();
            return Optional.of(outcome);
        }

        synchronized void await(Duration bound) throws InterruptedException {
            long deadline = bound == null ? Long.MAX_VALUE : System.nanoTime() + bound.toNanos();
            while (state == null) {
                if (bound == null) {
                    wait();
                    continue;
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    resolve(HoldState.RELEASED, HoldCause.BOUND_EXPIRED);
                    break;
                }
                wait(Math.max(1, remaining / 1_000_000));
            }
        }

        synchronized HoldState state() {
            return state;
        }

        synchronized HoldCause cause() {
            return cause;
        }
    }

    /** A request forwarded and not yet answered, with what a response needs to be attributed. */
    private record Pending(
            int correlationId,
            Optional<RequestId> request,
            Optional<EventId> observed,
            List<RuleEngine.Match> sendMatches,
            List<EventId> matchEvents,
            byte[] syntheticFrame,
            EventId syntheticCause) {

        Pending(
                int correlationId,
                Optional<RequestId> request,
                Optional<EventId> observed,
                List<RuleEngine.Match> sendMatches,
                List<EventId> matchEvents) {
            this(correlationId, request, observed, sendMatches, matchEvents, null, null);
        }
    }

    private final class Connection {
        private final ConnectionId id;
        private final Socket client;
        private volatile Socket broker;
        private final Deque<Pending> pending = new ArrayDeque<>();
        private final AtomicBoolean closing = new AtomicBoolean();
        private volatile Hold activeHold;

        Connection(ConnectionId id, Socket client) {
            this.id = id;
            this.client = client;
        }

        void start() {
            pump("kestrel-interposer-" + id + "-requests", this::pumpRequests).start();
        }

        private void pumpRequests() {
            try {
                Socket upstreamSocket = new Socket();
                upstreamSocket.connect(upstream, 10_000);
                broker = upstreamSocket;
                pump("kestrel-interposer-" + id + "-responses", this::pumpResponses).start();
                InputStream in = client.getInputStream();
                while (true) {
                    byte[] frame = readFrame(in);
                    if (frame == null) {
                        close(ConnectionCloseReason.PEER, Optional.empty(), Optional.empty());
                        return;
                    }
                    if (!handleRequest(frame)) {
                        return;
                    }
                }
            } catch (IOException | RuntimeException e) {
                close(closing.get() ? ConnectionCloseReason.SHUTDOWN : ConnectionCloseReason.PEER, Optional.empty(), Optional.empty());
            }
        }

        /** Returns false when the connection was closed by a fault and nothing more is read from it. */
        private boolean handleRequest(byte[] frame) throws IOException {
            RequestDecoder.Decoded decoded;
            try {
                decoded = RequestDecoder.decode(frame);
            } catch (IllegalArgumentException tooShort) {
                // Not even a header: nothing can be correlated, so the connection ends rather than guess.
                close(ConnectionCloseReason.PEER, Optional.empty(), Optional.empty());
                return false;
            }
            if (!decoded.attributed()) {
                unattributed.incrementAndGet();
                synchronized (pending) {
                    pending.addLast(new Pending(decoded.correlationId(), Optional.empty(), Optional.empty(), List.of(), List.of()));
                }
                forward(frame);
                return true;
            }
            RequestId requestId = new RequestId("req-" + requestSequence.incrementAndGet());
            final RequestDecoder.Decoded request = decoded;
            ScenarioEvent.RequestObserved observed = log.record((eventId, sequence, timestamp) -> new ScenarioEvent.RequestObserved(
                    eventId, sequence, timestamp, requestId, KafkaApiKey.of(request.apiKey()), request.version(), brokerId,
                    request.produce().map(RequestDecoder.Produce::partitions).orElse(List.of()),
                    request.produce().map(RequestDecoder.Produce::partitionsTruncated).orElse(false),
                    request.produce().map(RequestDecoder.Produce::producer), Optional.empty(), Optional.empty(),
                    OptionalInt.of(request.frameBytes()), false, Optional.of(id),
                    request.produce().map(RequestDecoder.Produce::acksValue).orElse(OptionalInt.empty()),
                    Optional.empty()));
            List<RuleEngine.Match> sendMatches = new ArrayList<>();
            List<EventId> sendMatchEvents = new ArrayList<>();
            // Every rule the request matched records its own match first; only then do actions apply, and the first one that
            // ends the request (a disconnect, a reset, a synthetic answer) is the only one that does.
            List<RuleEngine.Match> matches = rules.match(decoded, brokerId);
            List<ScenarioEvent.RuleMatched> matchedEvents = new ArrayList<>();
            for (RuleEngine.Match match : matches) {
                var matchedRule = match.armed().rule();
                matchedEvents.add(log.record((eventId, sequence, timestamp) -> new ScenarioEvent.RuleMatched(
                        eventId, sequence, timestamp, matchedRule.id(), requestId, match.scopeKey(), Optional.of(observed.eventId()),
                        OptionalLong.of(match.armed().arming()))));
            }
            for (int index = 0; index < matches.size(); index++) {
                RuleEngine.Match match = matches.get(index);
                ScenarioEvent.RuleMatched matched = matchedEvents.get(index);
                var rule = match.armed().rule();
                RuleAction action = rule.action();
                if (action instanceof RuleAction.Observe) {
                    continue;
                }
                if (rule.phase() == RequestPhase.BEFORE_APPLY
                        && (action instanceof RuleAction.DisconnectConnection || action instanceof RuleAction.ResetConnection)) {
                    boolean reset = action instanceof RuleAction.ResetConnection;
                    ScenarioEvent.FaultApplied applied = log.record((eventId, sequence, timestamp) -> new ScenarioEvent.FaultApplied(
                            eventId, sequence, timestamp, rule.id(), requestId, RequestPhase.BEFORE_APPLY,
                            reset ? "reset" : "disconnect", Optional.of(matched.eventId()),
                            OptionalLong.of(match.armed().arming())));
                    if (reset) {
                        try {
                            client.setSoLinger(true, 0);
                        } catch (IOException ignored) {
                            // The reset is best effort at the socket; the close below still ends the connection.
                        }
                    }
                    close(ConnectionCloseReason.FAULT, Optional.of(requestId), Optional.of(applied.eventId()));
                    return false;
                }
                if (rule.phase() == RequestPhase.BEFORE_APPLY && action instanceof RuleAction.ReturnError error) {
                    // A synthetic response: it is fabricated here and the broker never sees the request. The capability id names
                    // the origin (ADR-0015 section 5); this is never a response of the broker.
                    ScenarioEvent.FaultApplied applied = log.record((eventId, sequence, timestamp) -> new ScenarioEvent.FaultApplied(
                            eventId, sequence, timestamp, rule.id(), requestId, RequestPhase.BEFORE_APPLY, "return-error",
                            Optional.of(matched.eventId()), OptionalLong.of(match.armed().arming())));
                    if (decoded.produceRequest().isPresent() && request.produce().get().acks() != 0) {
                        byte[] answer = ResponseFrames.produceError(
                                decoded.produceRequest().get(), decoded.correlationId(), error.error().value());
                        answerSynthetically(decoded, requestId, answer, applied.eventId());
                    }
                    return true;
                }
                if (rule.phase() == RequestPhase.BEFORE_SEND && action instanceof RuleAction.WithholdResponse) {
                    sendMatches.add(match);
                    sendMatchEvents.add(matched.eventId());
                }
            }
            // A Produce with acks=0 has no response: nothing can be withheld, so nothing is waited for.
            boolean answered = decoded.produce().map(p -> p.acks() != 0).orElse(true);
            if (answered) {
                synchronized (pending) {
                    pending.addLast(new Pending(decoded.correlationId(), Optional.of(requestId), Optional.of(observed.eventId()),
                            sendMatches, sendMatchEvents));
                }
            }
            forward(frame);
            return true;
        }

        /** Answers the request with a response made here, in the order the responses of the connection are owed. */
        private void answerSynthetically(RequestDecoder.Decoded decoded, RequestId requestId, byte[] frame, EventId cause)
                throws IOException {
            synchronized (pending) {
                if (!pending.isEmpty()) {
                    // Responses of earlier requests are still owed: a connection answers in order, so this one waits behind them.
                    pending.addLast(new Pending(decoded.correlationId(), Optional.of(requestId), Optional.empty(), List.of(),
                            List.of(), frame, cause));
                    return;
                }
                writeFrame(client.getOutputStream(), frame);
            }
            recordWritten(requestId, frame.length, cause);
        }

        private void recordWritten(RequestId requestId, int bytes, EventId cause) {
            log.record((eventId, sequence, timestamp) -> new ScenarioEvent.ResponseWritten(
                    eventId, sequence, timestamp, requestId, Optional.empty(), Optional.empty(),
                    OptionalInt.of(bytes), Optional.of(id), Optional.of(cause)));
        }

        /** Removes the answered entry and writes the synthetic responses that were queued directly behind it. */
        private void completeAndFlush(Pending answered, OutputStream out) throws IOException {
            Pending done = answered;
            while (true) {
                Pending next;
                synchronized (pending) {
                    pending.remove(done);
                    next = pending.peekFirst();
                    if (next == null || next.syntheticFrame() == null) {
                        return;
                    }
                    pending.removeFirst();
                }
                writeFrame(out, next.syntheticFrame());
                recordWritten(next.request().get(), next.syntheticFrame().length, next.syntheticCause());
                done = next;
            }
        }

        private void forward(byte[] frame) throws IOException {
            writeFrame(broker.getOutputStream(), frame);
        }

        private void pumpResponses() {
            try {
                InputStream in = broker.getInputStream();
                OutputStream out = client.getOutputStream();
                while (true) {
                    byte[] frame = readFrame(in);
                    if (frame == null) {
                        close(ConnectionCloseReason.BROKER_UNAVAILABLE, Optional.empty(), Optional.empty());
                        return;
                    }
                    if (!relayResponse(frame, out)) {
                        return;
                    }
                }
            } catch (IOException | RuntimeException e) {
                close(closing.get() ? ConnectionCloseReason.SHUTDOWN : ConnectionCloseReason.BROKER_UNAVAILABLE,
                        Optional.empty(), Optional.empty());
            }
        }

        private boolean relayResponse(byte[] frame, OutputStream out) throws IOException {
            if (frame.length < 4) {
                close(ConnectionCloseReason.BROKER_UNAVAILABLE, Optional.empty(), Optional.empty());
                return false;
            }
            int correlationId = ByteBuffer.wrap(frame).getInt(0);
            Pending answered = null;
            synchronized (pending) {
                for (Pending candidate : pending) {
                    if (candidate.correlationId() == correlationId && candidate.syntheticFrame() == null) {
                        answered = candidate;
                        break;
                    }
                }
            }
            if (answered == null) {
                // A response nothing here asked for: relayed untouched, never recorded as ours.
                writeFrame(out, frame);
                return true;
            }
            if (answered.request().isEmpty()) {
                // An unattributed request: relayed untouched.
                writeFrame(out, frame);
                completeAndFlush(answered, out);
                return true;
            }
            RequestId requestId = answered.request().get();
            EventId cause = answered.observed().get();
            if (answered.sendMatches().isEmpty()) {
                writeFrame(out, frame);
                recordWritten(requestId, frame.length, cause);
                completeAndFlush(answered, out);
                return true;
            }
            RuleEngine.Match match = answered.sendMatches().get(0);
            EventId matchedEvent = answered.matchEvents().get(0);
            var rule = match.armed().rule();
            RuleAction.WithholdResponse withhold = (RuleAction.WithholdResponse) rule.action();
            ScenarioEvent.FaultApplied applied = log.record((eventId, sequence, timestamp) -> new ScenarioEvent.FaultApplied(
                    eventId, sequence, timestamp, rule.id(), requestId, RequestPhase.BEFORE_SEND, "withhold-response",
                    Optional.of(matchedEvent), OptionalLong.of(match.armed().arming())));
            Hold hold = new Hold(new HoldId("hold-" + holdSequence.incrementAndGet()), rule.id(), requestId);
            holds.put(hold.id, hold);
            activeHold = hold;
            ScenarioEvent.ResponseWithheld withheld = log.record((eventId, sequence, timestamp) -> new ScenarioEvent.ResponseWithheld(
                    eventId, sequence, timestamp, hold.id, rule.id(), requestId, Optional.of(applied.eventId()),
                    OptionalLong.of(match.armed().arming())));
            try {
                // A connection that ended while the hold was being set up has already missed its discard: resolve it now.
                if (closing.get()) {
                    hold.resolve(HoldState.DISCARDED, HoldCause.CONNECTION_LOST);
                }
                hold.await(withhold.releaseAfter().orElse(null));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                hold.resolve(HoldState.DISCARDED, HoldCause.SESSION_CLOSED);
            }
            activeHold = null;
            HoldState state = hold.state();
            HoldCause holdCause = hold.cause();
            try {
                log.record((eventId, sequence, timestamp) -> new ScenarioEvent.ResponseReleased(
                        eventId, sequence, timestamp, hold.id, requestId, state, holdCause, Optional.of(withheld.eventId()),
                        Optional.empty()));
            } catch (BackendError.Closed sessionEnded) {
                return false;
            }
            if (state != HoldState.RELEASED) {
                return false;
            }
            writeFrame(out, frame);
            recordWritten(requestId, frame.length, applied.eventId());
            completeAndFlush(answered, out);
            return true;
        }

        /** Ends the connection once, records why, and discards any response held on it. */
        void close(ConnectionCloseReason reason, Optional<RequestId> request, Optional<EventId> causedBy) {
            if (!closing.compareAndSet(false, true)) {
                return;
            }
            connections.remove(id);
            closeQuietly(client);
            closeQuietly(broker);
            Hold hold = activeHold;
            if (hold != null) {
                hold.resolve(HoldState.DISCARDED,
                        reason == ConnectionCloseReason.SHUTDOWN ? HoldCause.SESSION_CLOSED : HoldCause.CONNECTION_LOST);
            }
            try {
                log.record((eventId, sequence, timestamp) -> new ScenarioEvent.ConnectionClosed(
                        eventId, sequence, timestamp, reason, request, Optional.of(id), causedBy));
            } catch (BackendError.Closed alreadyClosed) {
                // The session ended first; its end is the record.
            }
        }
    }

    /** A daemon thread for one pump of a connection, tracked until it ends. */
    private Thread pump(String name, Runnable body) {
        Thread thread = new Thread(() -> {
            try {
                body.run();
            } finally {
                pumps.remove(Thread.currentThread());
            }
        }, name);
        thread.setDaemon(true);
        pumps.add(thread);
        return thread;
    }

    private static void closeQuietly(Socket socket) {
        if (socket == null) {
            return;
        }
        try {
            socket.close();
        } catch (IOException ignored) {
            // Closing a socket that is already gone has nothing left to report.
        }
    }

    /** Reads one length-prefixed frame; null at a clean end of stream between frames. */
    static byte[] readFrame(InputStream raw) throws IOException {
        DataInputStream in = new DataInputStream(raw);
        int first = in.read();
        if (first < 0) {
            return null;
        }
        int size = (first << 24) | (in.readUnsignedByte() << 16) | (in.readUnsignedByte() << 8) | in.readUnsignedByte();
        if (size < 0 || size > MAX_FRAME_BYTES) {
            throw new IOException("frame of " + size + " bytes is outside what a broker accepts");
        }
        byte[] frame = new byte[size];
        in.readFully(frame);
        return frame;
    }

    static void writeFrame(OutputStream out, byte[] frame) throws IOException {
        byte[] header = {(byte) (frame.length >>> 24), (byte) (frame.length >>> 16), (byte) (frame.length >>> 8), (byte) frame.length};
        synchronized (out) {
            out.write(header);
            out.write(frame);
            out.flush();
        }
    }
}
