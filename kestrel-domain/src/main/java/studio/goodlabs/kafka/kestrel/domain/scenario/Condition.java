// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.UnaryOperator;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * A closed, typed condition over the witnesses a run has taken so far (D8-06, D8-14): the only runtime values a step can
 * read are the named results of earlier witness steps, and a condition says which. There is no variable to assign and no
 * expression to evaluate: a condition is decided from a witness that is present, or it cannot be decided, and an
 * undecidable condition never selects a branch ({@link Undecidable}).
 *
 * <p>A condition reads state as it was when the witness was taken, which the backend may not have placed against the
 * trace; it is a guard for what a scenario does next and is never evidence for an assertion.
 */
public sealed interface Condition {

    /** The witnesses this condition reads, by the name of the step that takes each. */
    Set<String> witnesses();

    /** Decides on the witnesses taken, or throws {@link Undecidable}. */
    boolean test(Map<String, StateSnapshot> taken);

    /** The same condition with every name and topic passed through {@code text} (fragment expansion). */
    Condition map(UnaryOperator<String> text);

    /** The witness {@code witness} was answered with a state ({@code false}: the backend stated it cannot answer). */
    record WitnessAnswered(String witness) implements Condition {
        public WitnessAnswered {
            Objects.requireNonNull(witness, "witness");
            if (witness.isBlank()) {
                throw new IllegalArgumentException("a condition names its witness");
            }
        }

        @Override
        public Set<String> witnesses() {
            return Set.of(witness);
        }

        @Override
        public boolean test(Map<String, StateSnapshot> taken) {
            StateSnapshot snapshot = require(taken, witness);
            if (snapshot.answer() instanceof StateAnswer.Unavailable unavailable) {
                throw new Undecidable("witness " + witness + " was unavailable (" + unavailable.reason() + ")", true);
            }
            return snapshot.answer() instanceof StateAnswer.Present;
        }

        @Override
        public Condition map(UnaryOperator<String> text) {
            return new WitnessAnswered(text.apply(witness));
        }
    }

    /** The partition-offsets witness {@code witness} shows {@code partition}'s high watermark at or above {@code offset}. */
    record PartitionEndAtLeast(String witness, TopicPartition partition, long offset) implements Condition {
        public PartitionEndAtLeast {
            Objects.requireNonNull(witness, "witness");
            Objects.requireNonNull(partition, "partition");
            if (witness.isBlank()) {
                throw new IllegalArgumentException("a condition names its witness");
            }
            if (offset < 0) {
                throw new IllegalArgumentException("an offset is not negative: " + offset);
            }
        }

        @Override
        public Set<String> witnesses() {
            return Set.of(witness);
        }

        @Override
        public boolean test(Map<String, StateSnapshot> taken) {
            StateSnapshot snapshot = require(taken, witness);
            if (!(snapshot.query() instanceof StateQuery.PartitionOffsets)) {
                throw new Undecidable("witness " + witness + " is a " + snapshot.query().kind() + ", not partition-offsets", false);
            }
            if (snapshot.answer() instanceof StateAnswer.Unavailable unavailable) {
                throw new Undecidable("witness " + witness + " was unavailable (" + unavailable.reason() + ")", true);
            }
            if (!(snapshot.answer() instanceof StateAnswer.Present present)) {
                throw new Undecidable("witness " + witness + " was answered unsupported, so " + partition + " has no end to compare", false);
            }
            StateValue.PartitionOffset at = ((StateValue.PartitionOffsetsValue) present.value()).offsets().get(partition);
            if (at == null) {
                throw new Undecidable("witness " + witness + " does not cover " + partition + ", so it says nothing about it", false);
            }
            return at.highWatermark() >= offset;
        }

        @Override
        public Condition map(UnaryOperator<String> text) {
            return new PartitionEndAtLeast(text.apply(witness), new TopicPartition(text.apply(partition.topic()), partition.partition()), offset);
        }
    }

    private static StateSnapshot require(Map<String, StateSnapshot> taken, String witness) {
        StateSnapshot snapshot = taken.get(witness);
        if (snapshot == null) {
            throw new Undecidable("no witness named " + witness + " has been taken", false);
        }
        return snapshot;
    }

    /** The condition cannot be decided on the evidence. {@code infrastructure}: the backend could not say (unavailable). */
    final class Undecidable extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private final boolean infrastructure;

        public Undecidable(String message, boolean infrastructure) {
            super(message, null, false, false);
            this.infrastructure = infrastructure;
        }

        public boolean infrastructure() {
            return infrastructure;
        }
    }
}
