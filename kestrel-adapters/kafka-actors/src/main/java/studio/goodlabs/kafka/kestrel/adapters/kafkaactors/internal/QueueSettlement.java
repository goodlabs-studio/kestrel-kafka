// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.util.ArrayList;
import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;

/**
 * The acknowledgements of the records a native producer was handed, correlated with the record each answers by its submission index and never by where the callback
 * arrived. Kafka does not order callbacks across partitions (or topics), so a valid run may complete the third record first; the receipt the engine admits is in the order
 * the records were queued, and the order the callbacks actually arrived in is kept apart as evidence ({@link #arrival()}). A callback for a record that was never submitted, a
 * second callback for one, or a record with no callback when the queue is settled is a defect of the client wiring, never an acknowledgement.
 */
final class QueueSettlement {
    private record Expected(String topic, int partition, String value) {}

    private final List<Expected> submitted = new ArrayList<>();
    private final List<ClientOperationReport.Ack> bySubmission = new ArrayList<>();
    private final List<ClientOperationReport.Ack> arrival = new ArrayList<>();
    private int completed;

    /** Records that the next record handed to the client is {@code topic}/{@code partition} with {@code value}; its index identifies its callback. */
    synchronized int submit(String topic, int partition, String value) {
        submitted.add(new Expected(topic, partition, value));
        bySubmission.add(null);
        return submitted.size() - 1;
    }

    /** Records the answer for the record submitted at {@code index}, in whatever order callbacks arrive. */
    synchronized void complete(int index, ClientOperationReport.Ack ack) {
        if (index < 0 || index >= submitted.size()) throw new IllegalStateException("a callback for a record that was never submitted: " + index);
        if (bySubmission.get(index) != null) throw new IllegalStateException("a second callback for the record submitted at " + index);
        var expected = submitted.get(index);
        if (!ack.topic().equals(expected.topic()) || ack.partition() != expected.partition() || !ack.value().equals(expected.value()))
            throw new IllegalStateException("the callback at " + index + " is not an answer for the record submitted there");
        bySubmission.set(index, ack);
        arrival.add(ack);
        completed++;
    }

    synchronized int size() { return submitted.size(); }

    synchronized int completed() { return completed; }

    synchronized boolean isSettled() { return !submitted.isEmpty() && completed == submitted.size(); }

    /** The acknowledgements in the order the callbacks arrived: evidence of ordering, not the receipt. */
    synchronized List<ClientOperationReport.Ack> arrival() { return List.copyOf(arrival); }

    /** The acknowledgements in the order the records were queued, which is the order the receipt requires; every record must have its callback. */
    synchronized List<ClientOperationReport.Ack> settle() {
        if (submitted.isEmpty()) throw new IllegalStateException("no queued operations");
        for (int i = 0; i < bySubmission.size(); i++)
            if (bySubmission.get(i) == null) throw new IllegalStateException("the record submitted at " + i + " has no callback");
        return List.copyOf(bySubmission);
    }

    /** Forgets the settled queue. */
    synchronized void clear() {
        submitted.clear();
        bySubmission.clear();
        arrival.clear();
        completed = 0;
    }
}
