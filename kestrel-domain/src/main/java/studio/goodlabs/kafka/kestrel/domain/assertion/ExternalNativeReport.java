// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;

/** Native runtime action receipts. Submission is not an acknowledgment. */
public record ExternalNativeReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor, int ordinal, String runtime, boolean completed, List<String> values, List<String> acknowledgedValues) {
        public Receipt {
            values=List.copyOf(values); acknowledgedValues=List.copyOf(acknowledgedValues);
            if(actor.isBlank() || ordinal<1 || ordinal>256 || runtime.isBlank() || !completed)
                throw new IllegalArgumentException("invalid external runtime receipt");
        }
    }
    public ExternalNativeReport {
        receipts=List.copyOf(receipts);
        if(receipts.isEmpty() || receipts.stream().map(Receipt::ordinal).distinct().count()!=receipts.size())
            throw new IllegalArgumentException("missing or duplicate runtime receipts");
    }
}
