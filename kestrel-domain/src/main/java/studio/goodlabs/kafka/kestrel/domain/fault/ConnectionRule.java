// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

/**
 * A fault that acts on a <em>connection</em>, not on a request (ADR-0015, amendment of D2-01): it has no API key, no
 * phase and no {@code RuleMatched} or {@code FaultApplied}, because nothing has been read when it acts. It is armed
 * through {@code FaultInjectionPort.armConnection} and removed with {@code disarm}; its rule id shares the namespace
 * of request rules.
 *
 * <p>The selector counts connections the backend accepted after the arming, never requests, so ADR-0005's occurrence
 * semantics are untouched. The capabilities it needs are derived like a request rule's: {@link #required()}.
 */
public record ConnectionRule(RuleId id, ConnectionSelector selector, ConnectionAction action) {

    public ConnectionRule {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(selector, "selector");
        Objects.requireNonNull(action, "action");
        if (selector.includeOpen() && !(action instanceof ConnectionAction.StopReading)) {
            throw new IllegalArgumentException("a rule that includes open connections is a stop-reading: " + action.getClass().getSimpleName());
        }
    }

    /** Which connections a rule acts on: the next {@code count} accepted after the arming, optionally of one broker. */
    public record ConnectionSelector(Optional<BrokerId> broker, int count, boolean includeOpen) {
        public static final int MAX_COUNT = 1000;

        public ConnectionSelector(Optional<BrokerId> broker, int count) {
            this(broker, count, false);
        }

        /**
         * The same selection that also acts on the connections the broker (every broker when none is named) already has open when the rule
         * is armed, not only on those accepted afterwards. Only for {@link ConnectionAction.StopReading}: a boundary counted from accept has no
         * meaning for a connection that is already open. A stalled open connection is recorded as {@code ConnectionStalled} caused by the
         * rule's arming, and disarming the rule releases what it holds back. Needs {@code fault.connection.match.open}.
         */
        public ConnectionSelector includingOpen() {
            return new ConnectionSelector(broker, count, true);
        }

        public ConnectionSelector {
            Objects.requireNonNull(broker, "broker");
            if (count < 1 || count > MAX_COUNT) {
                throw new IllegalArgumentException("a connection rule acts on 1 to " + MAX_COUNT + " connections: " + count);
            }
        }

        /** The next {@code count} connections accepted by any broker. */
        public static ConnectionSelector next(int count) {
            return new ConnectionSelector(Optional.empty(), count);
        }

        /** The next {@code count} connections accepted by one broker. Needs {@code fault.connection.match.broker}. */
        public static ConnectionSelector nextOn(BrokerId broker, int count) {
            return new ConnectionSelector(Optional.of(broker), count);
        }
    }

    /** What a connection rule does. Closed: a new action ships with its capability and its contract. */
    public sealed interface ConnectionAction {

        /**
         * Accept the connection at the TCP level and close it with a reset before any byte is read and before the
         * backend's request loop sees it: the client's connect succeeds and its first read or write fails with a
         * connection reset. It is a close at accept, not an {@code ECONNREFUSED}. Capability
         * {@code fault.connection.refuse}; recorded as {@code ConnectionClosed(REFUSED)}.
         */
        record Refuse() implements ConnectionAction {}

        /**
         * The broker stops reading the connection from accept (D2-04): bytes the client sends are accepted by the
         * kernel and never processed, and the connection stays open (no close, no reset). Released when
         * {@code releaseAfter} has passed since the stall first held something back, or the session closes.
         * Capability {@code fault.connection.stop-reading}.
         */
        record StopReading(java.time.Duration releaseAfter) implements ConnectionAction {
            public StopReading {
                StallBound.check(releaseAfter);
            }
        }

        /**
         * The broker reads {@code afterBytes} bytes of the connection (counted from accept) and then stops reading, in
         * the middle of a frame if the boundary falls there (D2-07). Capability {@code fault.connection.stall-input}.
         */
        record StallInput(long afterBytes, java.time.Duration releaseAfter) implements ConnectionAction {
            public StallInput {
                if (afterBytes < 1) {
                    throw new IllegalArgumentException("a stall after no input at all is StopReading: " + afterBytes);
                }
                StallBound.check(releaseAfter);
            }
        }

        /**
         * The broker writes {@code afterBytes} bytes of its responses on the connection (counted from accept, size
         * prefixes included) and holds the rest, mid-frame if the boundary falls there (D2-08); with 0 the whole first
         * response is held after the request was processed. Capability {@code fault.connection.stall-output}.
         */
        record StallOutput(long afterBytes, java.time.Duration releaseAfter) implements ConnectionAction {
            public StallOutput {
                if (afterBytes < 0) {
                    throw new IllegalArgumentException("a byte boundary is not negative: " + afterBytes);
                }
                StallBound.check(releaseAfter);
            }
        }

        /**
         * The broker writes every response on the connection in pieces of at most {@code chunkBytes}, with {@code gap}
         * between pieces, until {@code releaseAfter} has passed since the first piece was shaped, or the session closes;
         * the bytes are the broker's own, in order and whole, so the answer is complete and late and arrives in
         * fragments. The response is recorded when its last byte is written. Capability
         * {@code fault.connection.fragment-output}.
         */
        record FragmentOutput(int chunkBytes, java.time.Duration gap, java.time.Duration releaseAfter) implements ConnectionAction {
            public static final int MAX_CHUNK_BYTES = 1 << 20;
            public static final java.time.Duration MAX_GAP = java.time.Duration.ofSeconds(5);

            public FragmentOutput {
                if (chunkBytes < 1 || chunkBytes > MAX_CHUNK_BYTES) {
                    throw new IllegalArgumentException("a fragment is 1 to " + MAX_CHUNK_BYTES + " bytes: " + chunkBytes);
                }
                Objects.requireNonNull(gap, "gap");
                if (gap.toMillis() < 1 || gap.compareTo(MAX_GAP) > 0) {
                    throw new IllegalArgumentException("the gap between fragments is 1 ms to " + MAX_GAP + ": " + gap);
                }
                StallBound.check(releaseAfter);
            }
        }

        /**
         * The broker writes its responses on the connection no faster than {@code bytesPerSecond}, until
         * {@code releaseAfter} has passed since the first write was shaped, or the session closes; the bytes are whole
         * and in order. Capability {@code fault.connection.throttle-output}.
         */
        record ThrottleOutput(long bytesPerSecond, java.time.Duration releaseAfter) implements ConnectionAction {
            public static final long MAX_BYTES_PER_SECOND = 1_000_000_000L;

            public ThrottleOutput {
                if (bytesPerSecond < 1 || bytesPerSecond > MAX_BYTES_PER_SECOND) {
                    throw new IllegalArgumentException("a throttle is 1 to " + MAX_BYTES_PER_SECOND + " bytes per second: " + bytesPerSecond);
                }
                StallBound.check(releaseAfter);
            }
        }

        /**
         * Both directions stop, each at its own boundary (D2-06): the broker reads {@code inputAfterBytes} and writes
         * {@code outputAfterBytes}, and neither moves again until the release. Capability
         * {@code fault.connection.blackhole}.
         */
        record Blackhole(long inputAfterBytes, long outputAfterBytes, java.time.Duration releaseAfter)
                implements ConnectionAction {
            public Blackhole {
                if (inputAfterBytes < 0 || outputAfterBytes < 0) {
                    throw new IllegalArgumentException("a byte boundary is not negative");
                }
                StallBound.check(releaseAfter);
            }
        }
    }

    /** The release bound of a stall: always present and finite, so a stall can never leak. */
    static final class StallBound {
        static final java.time.Duration MAX = java.time.Duration.ofSeconds(60);

        private StallBound() {}

        static void check(java.time.Duration releaseAfter) {
            Objects.requireNonNull(releaseAfter, "releaseAfter");
            if (releaseAfter.toMillis() < 1 || releaseAfter.compareTo(MAX) > 0) {
                throw new IllegalArgumentException("a stall is released after 1 ms to " + MAX + ": " + releaseAfter);
            }
        }
    }

    /** The capabilities the rule needs: arming, its action and its predicates. Never fewer. */
    public java.util.Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId> required() {
        java.util.Set<studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId> required = new java.util.LinkedHashSet<>();
        required.add(studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities.FAULT_ARMING);
        if (action instanceof ConnectionAction.Refuse) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.refuse"));
        } else if (action instanceof ConnectionAction.StopReading) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.stop-reading"));
        } else if (action instanceof ConnectionAction.StallInput) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.stall-input"));
        } else if (action instanceof ConnectionAction.StallOutput) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.stall-output"));
        } else if (action instanceof ConnectionAction.FragmentOutput) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.fragment-output"));
        } else if (action instanceof ConnectionAction.ThrottleOutput) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.throttle-output"));
        } else if (action instanceof ConnectionAction.Blackhole) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.blackhole"));
        } else {
            throw new IllegalStateException("no capability mapping for connection action " + action.getClass().getName());
        }
        if (selector.broker().isPresent()) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.match.broker"));
        }
        if (selector.includeOpen()) {
            required.add(new studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId("fault.connection.match.open"));
        }
        return java.util.Set.copyOf(required);
    }
}
