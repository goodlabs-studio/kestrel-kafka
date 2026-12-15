// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.kafka.PartitionOffsetResult;

/** What the client received for each multi-partition group offset request of the plan, one receipt per action, in partition order. Client evidence, judged by {@link PartitionedOffsetOracle}. */
public record PartitionedOffsetReport(List<Receipt> receipts) implements WorkloadObservations {
    /** {@code topic} is the name of the topic the client asked: the receipt names it, so an answer for another topic is never read as this one's. */
    public record Receipt(String actor, ActionId action, String topic, List<PartitionOffsetResult> results) {
        public Receipt {
            results = List.copyOf(results);
            if (actor.isBlank() || topic == null || topic.isBlank() || results.isEmpty() || results.size() > 64 || results.stream().map(PartitionOffsetResult::partition).distinct().count() != results.size())
                throw new IllegalArgumentException("invalid partitioned offset receipt");
        }
    }

    public PartitionedOffsetReport {
        receipts = List.copyOf(receipts);
        if (receipts.isEmpty() || receipts.stream().map(Receipt::action).distinct().count() != receipts.size())
            throw new IllegalArgumentException("missing or duplicate partitioned offset receipts");
    }

    public Receipt receipt(String actor, ActionRef action) {
        return receipts.stream().filter(r -> r.actor().equals(actor) && r.action().equals(action.id())).findFirst()
                .orElseThrow(() -> new AssertionEvidenceException("the workload did not report the partitioned offset request " + action));
    }
}
