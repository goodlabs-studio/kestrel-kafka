// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

/**
 * What a client actually did for the operations that send records and the transaction lifecycle: one receipt per {@code Produce},
 * {@code SeedRecord}, {@code BeginTransaction}, {@code EndTransaction} or {@code AbandonTransaction} action of the plan, attributed by the action
 * it answers (operation and evidence algebra F1, slices S13 and S14). A claim of the performer, never independent evidence and never a belief
 * that an expectation held: each record carries where it was acknowledged ({@code offset}, {@code partition}) or the error the client saw, with
 * the identity (topic, key, value) of the record it concerned, and each transaction transition carries the identity the client held, the
 * resolution it performed and the error it saw. {@code ClientOperationAdmission} checks the claim against the action; an operation with no
 * receipt is a skipped operation and the run is invalid.
 */
public record ClientOperationReport(List<Receipt> receipts) implements WorkloadObservations {
    public sealed interface Receipt permits Produced, Seeded, Began, Ended, Abandoned {
        ActionId action();

        /** What the client saw for each unit the action performed (a record, or the one transition), in order: empty when it succeeded. */
        List<String> errors();
    }

    /**
     * The producer identity a transactional client held when a transition completed. It is the client's own claim (read from the client, not from
     * the broker) and is optional: a client that does not expose it reports none, which is never the same as a producer id of zero.
     */
    public record Identity(long producerId, int epoch) {
        public Identity {
            if (producerId < 0 || epoch < 0 || epoch > Short.MAX_VALUE) throw new IllegalArgumentException("invalid producer identity");
        }
    }

    private static void transition(String actor, Optional<Identity> identity, String error) {
        Objects.requireNonNull(actor, "actor");
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(error, "error");
        if (actor.isBlank() || (!error.isEmpty() && identity.isPresent())) throw new IllegalArgumentException("invalid transaction receipt");
    }

    /** The transaction a {@code BeginTransaction} action began (initializing the client's transactional identity on first use), or the error the client saw. */
    public record Began(ActionId action, String actor, Optional<Identity> identity, String error) implements Receipt {
        public Began {
            Objects.requireNonNull(action, "action");
            transition(actor, identity, error);
        }

        public boolean completed() { return error.isEmpty(); }

        @Override public List<String> errors() { return List.of(error); }
    }

    /**
     * How an {@code EndTransaction} action ended the transaction: {@code commit} is the resolution the client performed (commit or abort), which
     * is the action's own and never another; {@code error} is what the client saw when the end did not complete, which leaves the transaction
     * unresolved.
     */
    public record Ended(ActionId action, String actor, boolean commit, Optional<Identity> identity, String error) implements Receipt {
        public Ended {
            Objects.requireNonNull(action, "action");
            transition(actor, identity, error);
        }

        public boolean completed() { return error.isEmpty(); }

        @Override public List<String> errors() { return List.of(error); }
    }

    /**
     * An {@code AbandonTransaction} action disposed of the client. {@code abortAttempted} is whether the client tried to abort first and
     * {@code abortError} what it saw: the abort is an attempt, never proof (the independent evidence decides what became of the transaction), so
     * a refused attempt is observed here and is not a failure of the disposal, which is always performed.
     */
    public record Abandoned(ActionId action, String actor, boolean abortAttempted, String abortError) implements Receipt {
        public Abandoned {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(actor, "actor");
            Objects.requireNonNull(abortError, "abortError");
            if (actor.isBlank() || (!abortAttempted && !abortError.isEmpty())) throw new IllegalArgumentException("invalid abandon receipt");
        }

        @Override public List<String> errors() { return List.of(""); }
    }

    /**
     * The outcome of sending one record. {@code offset} is the acknowledged offset (-1 when the broker acknowledged without one, as a relayed duplicate sequence number does), and -1 with a non-empty {@code error} when the send failed; a failed
     * send is an honest observation, judged by the definition's independent evidence, never a missing one. A null key is not an empty key.
     * {@code attempted} is whether the client tried to send the record at all: a record the client was never asked to dispatch (an earlier one failed first, or the
     * transactional identity was never established) is a failed acknowledgement that was definitively {@code not attempted}, which is different from an attempted
     * send whose outcome was a failure or a timeout, because the latter may have reached the log and the former cannot have. An unattempted record carries an error
     * and no offset; it is a stated field and never read from the text of the error.
     */
    public record Ack(String topic, int partition, long offset, String key, String value, String error, boolean attempted) {
        public Ack {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(value, "value");
            Objects.requireNonNull(error, "error");
            if (topic.isEmpty() || partition < 0 || (error.isEmpty() ? offset < -1 : offset != -1) || (!attempted && error.isEmpty()))
                throw new IllegalArgumentException("invalid record acknowledgement");
        }

        /** An acknowledgement of a send the client attempted. */
        public Ack(String topic, int partition, long offset, String key, String value, String error) {
            this(topic, partition, offset, key, value, error, true);
        }

        public boolean acknowledged() { return error.isEmpty(); }
    }

    /** The acknowledgements of a {@code Produce} action, one per record of the action, in order. */
    public record Produced(ActionId action, String actor, List<Ack> acks) implements Receipt {
        public Produced {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(actor, "actor");
            acks = List.copyOf(acks);
            if (actor.isBlank() || acks.isEmpty()) throw new IllegalArgumentException("invalid produce receipt");
        }

        @Override public List<String> errors() { return acks.stream().map(Ack::error).toList(); }
    }

    /** The acknowledgement of a {@code SeedRecord} action: the independent producer's one record. */
    public record Seeded(ActionId action, Ack ack) implements Receipt {
        public Seeded {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(ack, "ack");
        }

        @Override public List<String> errors() { return List.of(ack.error()); }
    }

    public ClientOperationReport {
        receipts = List.copyOf(receipts);
        if (receipts.isEmpty()) throw new IllegalArgumentException("empty client operation receipts");
        var seen = new HashSet<ActionId>();
        for (var r : receipts) if (!seen.add(r.action())) throw new IllegalArgumentException("duplicate client operation receipt");
    }

    public Optional<Receipt> find(ActionId action) {
        return receipts.stream().filter(r -> r.action().equals(action)).findFirst();
    }
}
