// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.Objects;
import java.util.Optional;

/**
 * What became of the write of a withheld response that was retained across the peer's close and then released
 * (ADR-0015 amendment, "retention across a peer close"): the backend's own record of one attempt on its own socket.
 * It is a claim about the socket and never about the peer. {@link Outcome#WRITTEN} means the socket accepted every
 * byte, which is a hand-off and not receipt; the peer's own receipt is the only witness of receipt. Nothing is ever
 * claimed on a connection whose close was observed first: after a peer close the outcome is
 * {@link Outcome#PEER_CLOSED} whatever the attempt did.
 *
 * <p>The four fields are consistent or the delivery is not built:
 *
 * <ul>
 *   <li>{@code WRITTEN}: no peer close, the attempt was {@link Attempt#ACCEPTED};
 *   <li>{@code WRITE_FAILED}: no peer close, the attempt {@link Attempt#FAILED}, with the class of its error;
 *   <li>{@code PEER_CLOSED}: the close observed before the write began, and any attempt ({@link Attempt#NOT_ATTEMPTED} after a
 *       reset, which is never written to).
 * </ul>
 *
 * <p>A response whose delivery is not {@code WRITTEN} has no {@code ResponseWritten}, so
 * {@link RequestView#neverAnswered()} is positively true for it.
 */
public record ResponseDelivery(Outcome outcome, Optional<PeerClose> peerClose, Attempt attempt, Optional<String> errorClass) {

    /** How the write ended, as far as the backend can claim it. */
    public enum Outcome {
        /** No peer close had been observed when the write began and the socket accepted every byte. */
        WRITTEN,
        /** No peer close had been observed when the write began and the socket write failed. */
        WRITE_FAILED,
        /** A peer close had been observed before the write began. No delivery is claimed, whatever the attempt. */
        PEER_CLOSED
    }

    /** How the peer's end was seen to close. */
    public enum PeerClose {
        /** End of stream: an orderly close or a half close (a transport reads the same end of stream for both). */
        FIN,
        /** A reset. */
        RST,
        /** Any other failure of the read that ended the stream. */
        READ_ERROR
    }

    /** What the write attempt did. */
    public enum Attempt {
        /** Nothing was written. */
        NOT_ATTEMPTED,
        /** The socket accepted every byte: a hand-off, not receipt. */
        ACCEPTED,
        /** The socket write returned an error or took fewer bytes. */
        FAILED
    }

    public ResponseDelivery {
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(peerClose, "peerClose");
        Objects.requireNonNull(attempt, "attempt");
        Objects.requireNonNull(errorClass, "errorClass");
        errorClass.ifPresent(c -> {
            if (c.isBlank()) {
                throw new IllegalArgumentException("an error class names a class of error, or is absent");
            }
        });
        switch (outcome) {
            case WRITTEN -> {
                if (peerClose.isPresent() || attempt != Attempt.ACCEPTED || errorClass.isPresent()) {
                    throw new IllegalArgumentException("a response written was accepted by the socket with no peer close observed first: "
                            + peerClose + " " + attempt + " " + errorClass);
                }
            }
            case WRITE_FAILED -> {
                if (peerClose.isPresent() || attempt == Attempt.ACCEPTED || errorClass.isEmpty()) {
                    throw new IllegalArgumentException("a failed write names the class of its error and has no peer close: "
                            + peerClose + " " + attempt + " " + errorClass);
                }
            }
            case PEER_CLOSED -> {
                if (peerClose.isEmpty()) {
                    throw new IllegalArgumentException("a peer close names how the peer closed");
                }
                if ((attempt == Attempt.FAILED) != errorClass.isPresent()) {
                    throw new IllegalArgumentException("only a failed attempt has an error class: " + attempt + " " + errorClass);
                }
            }
        }
    }

    /** Whether the backend claims the response was handed to the socket: only a {@link Outcome#WRITTEN}. */
    public boolean claimsWrite() {
        return outcome == Outcome.WRITTEN;
    }
}
