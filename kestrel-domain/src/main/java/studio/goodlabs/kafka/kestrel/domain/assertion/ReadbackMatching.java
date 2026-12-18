// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The one matching rule of every required client readback (#455): a positional prefix per partition, each declared
 * record at its actual offset with exactly its key (null is not empty) and value. Records beyond the prefix are
 * ignored; nothing here proves absence.
 */
final class ReadbackMatching {
    private ReadbackMatching() {}

    /** The first way {@code observed} does not begin with {@code expected} on some partition, described under {@code label}, or empty. */
    static Optional<String> prefixMismatch(String label, List<ActorReadOracle.ExpectedRecord> expected, List<ActorReadReport.ObservedRecord> observed) {
        Map<Integer, List<ActorReadReport.ObservedRecord>> byPartition = new LinkedHashMap<>();
        for (ActorReadReport.ObservedRecord record : observed) {
            byPartition.computeIfAbsent(record.partition(), p -> new ArrayList<>()).add(record);
        }
        Map<Integer, Integer> position = new LinkedHashMap<>();
        for (ActorReadOracle.ExpectedRecord want : expected) {
            int index = position.merge(want.partition(), 1, Integer::sum) - 1;
            List<ActorReadReport.ObservedRecord> got = byPartition.getOrDefault(want.partition(), List.of());
            if (index >= got.size()) {
                return Optional.of(label + " partition " + want.partition() + " read back only " + got.size() + " of the declared records");
            }
            ActorReadReport.ObservedRecord record = got.get(index);
            if (record.offset() != want.offset() || !Objects.equals(record.key(), want.key()) || !want.value().equals(record.value())) {
                return Optional.of(label + " partition " + want.partition() + " record " + index
                        + " differs from the declared record at offset " + want.offset());
            }
        }
        return Optional.empty();
    }
}
