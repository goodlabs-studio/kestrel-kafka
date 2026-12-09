// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * What a matched rule does. Add variants when a scenario needs them.
 *
 * <p>An action executes at the rule's {@link RequestPhase}, atomically with the one request that matched. Each variant
 * states which phases it is valid in; a phase it does not admit is refused when the {@link FaultRule} is built. A backend
 * advertises each action per API, phase and, for errors, code, so an action it cannot honour is refused when armed, never
 * approximated: a backend that cannot reset a connection refuses the rule and never substitutes an orderly close.
 */
public sealed interface RuleAction {

    /** Respond with a Kafka error code. */
    record ReturnError(KafkaErrorCode error) implements RuleAction {
        public ReturnError {
            Objects.requireNonNull(error, "error");
        }
    }

    /**
     * Respond with a Kafka error code for the <em>selected</em> partitions of the request only (ADR-0015 amendment, "scoped
     * errors"). The request is still one request for counting; what changes is the scope of the effect. Before apply, the
     * selected partitions are not applied while the others execute normally, so the answer reports the error for the selected
     * ones and the genuine outcome for the rest. A selector that names no partition selects every partition of the request, and
     * the rule is then the same as {@link ReturnError}.
     */
    record ReturnPartitionError(KafkaErrorCode error) implements RuleAction {
        public ReturnPartitionError {
            Objects.requireNonNull(error, "error");
        }
    }

    /**
     * Change what the genuine response of the request reports, after the request was handled natively, and nothing of the
     * cluster. Only at {@code BEFORE_SEND}, where a response exists; its capabilities are
     * {@code fault.before-send.patch.api-N.<op>}, one per operation. See {@link ResponsePatch}.
     */
    record PatchResponse(java.util.List<ResponsePatch> patches) implements RuleAction {
        public PatchResponse {
            patches = java.util.List.copyOf(patches);
            if (patches.isEmpty()) {
                throw new IllegalArgumentException("a patch names at least one operation");
            }
            if (patches.size() > 1 && patches.stream().anyMatch(p -> p instanceof ResponsePatch.CorruptFrame)) {
                throw new IllegalArgumentException("a frame corruption spoils the encoded frame, so it is the only patch of its rule");
            }
        }
    }

    /** Close the connection the request arrived on, with an orderly close. At {@code AFTER_APPLY_BEFORE_RESPONSE} the
     * request has been applied and its acknowledgment is lost. Capability {@code fault.<phase>.disconnect.<api>}. */
    record DisconnectConnection() implements RuleAction {}

    /**
     * Close the connection the request arrived on abruptly, with a TCP reset (RST) instead of an orderly close (FIN),
     * so the peer sees "connection reset" and not a clean end of stream (ADR-0015 section 11, D2-03). Same phases
     * as {@link DisconnectConnection}; at {@code AFTER_APPLY_BEFORE_RESPONSE} the request is applied and its
     * acknowledgment is lost. Capability {@code fault.<phase>.reset.<api>}. A backend that cannot reset a
     * connection refuses the rule; it never substitutes an orderly close.
     */
    record ResetConnection() implements RuleAction {}

    /**
     * Do nothing but be counted. The rule still matches (ADR-0005) and the backend still records
     * {@code RuleMatched}; no fault is applied, so there is no {@code FaultApplied}. This is the
     * backend-side trigger behind {@code PrepareObservation} and {@code AwaitObservation}: its {@code RuleMatched} event is the barrier,
     * so the engine never counts occurrences itself.
     */
    record Observe() implements RuleAction {}

    /**
     * Delay the <em>processing</em> of the matched request until it is released on signal ({@code FaultHandle.release}),
     * or discard it, without it ever being processed, when the SUT's data-plane connection is definitively lost or the
     * session closes (ADR-0015 section 3a). Valid only at {@code BEFORE_APPLY}: nothing has changed broker state. A
     * hold resolves exactly once; releasing it is not the same as the request having taken effect. Capability
     * {@code fault.before-apply.hold.<api>.signal}.
     *
     * <p>With a {@code releaseAfter} bound the hold also ends by itself, released (cause {@code BOUND_EXPIRED}) once
     * the bound has passed since it was established, if nothing else resolved it first (D2-09, D2-10; ADR-0015
     * section 3, "after a bound"): a delay of the request's processing. The bound is a clock, so a contract asserts
     * bounds and never an exact interleaving. Capability {@code fault.before-apply.hold.<api>.bound}; an explicit
     * release still works.
     */
    record HoldRequest(Optional<Duration> releaseAfter, Optional<KafkaErrorCode> answerOnRelease) implements RuleAction {
        public HoldRequest {
            Objects.requireNonNull(releaseAfter, "releaseAfter");
            Objects.requireNonNull(answerOnRelease, "answerOnRelease");
            releaseAfter.ifPresent(RuleAction::checkBound);
        }

        /** A hold that, once released, lets the request be processed; released only on signal or after {@code releaseAfter}. */
        public HoldRequest(Optional<Duration> releaseAfter) {
            this(releaseAfter, Optional.empty());
        }

        /** A hold released only on signal. */
        public HoldRequest() {
            this(Optional.empty());
        }

        /** A hold released on signal or when {@code bound} has passed. */
        public static HoldRequest after(Duration bound) {
            return new HoldRequest(Optional.of(bound));
        }

        /**
         * A hold whose release does not let the request be processed: it is answered with {@code error} and never applied, the answer
         * being the typed error of a {@link ReturnError} decided from the request alone, so no change of the cluster while it was held
         * (a leader moved, a coordinator moved) reaches it. Capabilities {@code fault.before-apply.hold.<api>.answer-error} and the
         * error's own cell {@code fault.before-apply.error.<api>.<code>}.
         */
        public static HoldRequest answeringWith(KafkaErrorCode error) {
            return new HoldRequest(Optional.empty(), Optional.of(error));
        }
    }

    /**
     * Let the matched request be processed and retain its genuine response until it is released on signal, or drop it
     * when the connection is lost or the session closes; the effect of the request is never undone (ADR-0015
     * sections 3 and 7). Valid only at {@code BEFORE_SEND}. A withheld response blocks later responses on the same
     * connection, as on a real broker; a scenario that needs a request to overtake it uses another connection.
     * Capability {@code fault.before-send.withhold.<api>.signal}.
     *
     * <p>With a {@code releaseAfter} bound the response is written once the bound has passed since it was withheld,
     * if nothing else resolved the hold first (cause {@code BOUND_EXPIRED}): a bounded latency of the response
     * (D2-09, D2-10). Capability {@code fault.before-send.withhold.<api>.bound}.
     */
    record WithholdResponse(Optional<Duration> releaseAfter, Optional<String> replaceWithSnapshot, Optional<Duration> retainOnPeerClose)
            implements RuleAction {
        public WithholdResponse {
            Objects.requireNonNull(releaseAfter, "releaseAfter");
            Objects.requireNonNull(replaceWithSnapshot, "replaceWithSnapshot");
            Objects.requireNonNull(retainOnPeerClose, "retainOnPeerClose");
            releaseAfter.ifPresent(RuleAction::checkBound);
            replaceWithSnapshot.ifPresent(name -> {
                if (name.isBlank()) {
                    throw new IllegalArgumentException("a snapshot has a name");
                }
            });
            retainOnPeerClose.ifPresent(bound -> {
                if (bound.isNegative() || bound.isZero() || bound.compareTo(MAX_RETENTION) > 0 || bound.toMillis() < 1) {
                    throw new IllegalArgumentException("a retention bound is at least 1 ms and at most " + MAX_RETENTION + ": " + bound);
                }
                if (releaseAfter.isPresent() || replaceWithSnapshot.isPresent()) {
                    throw new IllegalArgumentException("a response retained across the peer's close is released on signal: "
                            + "it has no release bound and no replacement");
                }
            });
        }

        /** A response released only on signal. */
        public WithholdResponse() {
            this(Optional.empty(), Optional.empty(), Optional.empty());
        }

        public WithholdResponse(Optional<Duration> releaseAfter) {
            this(releaseAfter, Optional.empty(), Optional.empty());
        }

        public WithholdResponse(Optional<Duration> releaseAfter, Optional<String> replaceWithSnapshot) {
            this(releaseAfter, replaceWithSnapshot, Optional.empty());
        }

        /**
         * A response released on signal that a close of the peer's end does not discard: the backend records the close, keeps its
         * own end of the connection open, and a release attempts the write and records what became of it ({@link
         * studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery}); nothing is ever claimed on a connection whose close was
         * observed first. Without this the default of ADR-0015 section 3a stands: a lost connection discards the hold and nothing is
         * written. The response is dropped if nothing released it within {@code bound} (cause {@code RETENTION_EXPIRED}); the bound
         * is required, 1 ms to {@link #MAX_RETENTION}. Capability {@code fault.before-send.withhold.<api>.survive-peer-close}
         * (and the signal cell of the API), advertised with the observation field {@code response-released.delivery}.
         */
        public static WithholdResponse retainingOnPeerClose(Duration bound) {
            return new WithholdResponse(Optional.empty(), Optional.empty(), Optional.of(bound));
        }

        /** A response released on signal or when {@code bound} has passed. */
        public static WithholdResponse after(Duration bound) {
            return new WithholdResponse(Optional.of(bound), Optional.empty());
        }

        /**
         * This withholding, whose released response is the snapshot {@code name} (acquired or captured earlier) instead of the genuine
         * one: a request held in flight while the cluster changed is answered with what the cluster said before. It needs the replay
         * capability of the API as well as the withhold cell.
         */
        public WithholdResponse replacingWith(String name) {
            return new WithholdResponse(releaseAfter, Optional.of(name), retainOnPeerClose);
        }
    }

    /** The longest bound a timed release may have: a bound is a delay, never a way to hold for the whole session. */
    Duration MAX_RELEASE_AFTER = Duration.ofMinutes(10);

    /** The longest a response is retained across the peer's close: as long as the longest stall (S4b), never for the whole session. */
    Duration MAX_RETENTION = Duration.ofSeconds(60);

    private static void checkBound(Duration bound) {
        Objects.requireNonNull(bound, "releaseAfter");
        if (bound.isNegative() || bound.isZero() || bound.compareTo(MAX_RELEASE_AFTER) > 0
                || bound.toMillis() < 1) {
            throw new IllegalArgumentException("a release bound is at least 1 ms and at most " + MAX_RELEASE_AFTER
                    + ": " + bound);
        }
    }

    /** Apply a cluster mutation because the request matched. It needs only its own
     * {@code fault.<phase>.mutation.<api>.<kind>} capability, not the standalone cluster mutation port's, which is a
     * different operation. */
    record ApplyMutation(ClusterMutation mutation) implements RuleAction {
        public ApplyMutation {
            Objects.requireNonNull(mutation, "mutation");
        }
    }
}
