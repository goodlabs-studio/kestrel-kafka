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
 * What a client actually did for the operations that send records: one receipt per {@code Produce} or {@code SeedRecord} action of the plan,
 * attributed by the action it answers (operation and evidence algebra F1, slice S13). A claim of the performer, never independent evidence
 * and never a belief that an expectation held: each record carries where it was acknowledged ({@code offset}, {@code partition}) or the
 * error the client saw, with the identity (topic, key, value) of the record it concerned. {@code ClientOperationAdmission} checks the claim
 * against the action; an operation with no receipt is a skipped operation and the run is invalid.
 */
public record ClientOperationReport(List<Receipt> receipts) implements WorkloadObservations {
    public sealed interface Receipt permits Produced, Seeded {
        ActionId action();
    }

    /**
     * The outcome of sending one record. {@code offset} is the acknowledged offset (-1 when the broker acknowledged without one, as a relayed duplicate sequence number does), and -1 with a non-empty {@code error} when the send failed; a failed
     * send is an honest observation, judged by the definition's independent evidence, never a missing one. A null key is not an empty key.
     */
    public record Ack(String topic, int partition, long offset, String key, String value, String error) {
        public Ack {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(value, "value");
            Objects.requireNonNull(error, "error");
            if (topic.isEmpty() || partition < 0 || (error.isEmpty() ? offset < -1 : offset != -1))
                throw new IllegalArgumentException("invalid record acknowledgement");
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
    }

    /** The acknowledgement of a {@code SeedRecord} action: the independent producer's one record. */
    public record Seeded(ActionId action, Ack ack) implements Receipt {
        public Seeded {
            Objects.requireNonNull(action, "action");
            Objects.requireNonNull(ack, "ack");
        }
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
