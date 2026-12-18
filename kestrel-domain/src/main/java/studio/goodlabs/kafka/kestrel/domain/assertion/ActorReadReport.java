// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;

/**
 * What a typed actor plan's client actually read through the system under test, one receipt per declared read action,
 * attributed by the 1-based action and kind of that action (#455). Client-reported application evidence: the records
 * the client observed, never a belief that an expectation held and never a copy of the expectation.
 * {@link ActorReadOracle} judges it.
 */
public record ActorReadReport(List<Read> reads) implements WorkloadObservations {

    /** Which declared action the receipt answers. */
    public enum Kind { READBACK, READ_TOPICS, READ_WINDOW, NO_COMMITTED_RECORDS }

    /** One record as the client saw it. A null key is distinct from an empty key. */
    public record ObservedRecord(String topic, int partition, long offset, String key, String value) {
        public ObservedRecord {
            Objects.requireNonNull(topic, "topic");
            if (topic.isEmpty() || partition < 0 || offset < 0) {
                throw new IllegalArgumentException("invalid observed record");
            }
        }
    }

    /**
     * The records read for the action at {@code action}, under {@code isolation}. {@code elapsedMillis} is how long a
     * window was read; a prefix read states 0.
     */
    public record Read(ActionId action, Kind kind, ReadIsolation isolation, long elapsedMillis, List<ObservedRecord> records) {
        public Read {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(isolation, "isolation");
            records = List.copyOf(records);
            if (elapsedMillis < 0) {
                throw new IllegalArgumentException("invalid read receipt");
            }
        }
    }

    public ActorReadReport {
        reads = List.copyOf(reads);
        if (reads.isEmpty()) {
            throw new IllegalArgumentException("a read report holds at least one read");
        }
        Set<ActionId> ordinals = new HashSet<>();
        for (Read read : reads) {
            if (!ordinals.add(read.action())) {
                throw new IllegalArgumentException("the read of action " + read.action() + " is reported twice");
            }
        }
    }

    Optional<Read> find(ActionRef action) {
        return reads.stream().filter(r -> r.action().equals(action.id())).findFirst();
    }
}
