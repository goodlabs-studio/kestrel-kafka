// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
/** Native client observations. These are not independent evidence of storage or authentication. */
public record ScopedTopicReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,int ordinal,Map<String,Integer> metadata,Map<String,Integer> produce){
        public Receipt { Objects.requireNonNull(actor);metadata=checked(metadata);produce=checked(produce);if(actor.isBlank()||ordinal<1||ordinal>256)throw new IllegalArgumentException("invalid scoped topic receipt"); }
    }
    static Map<String,Integer> checked(Map<String,Integer> values){var copy=Map.copyOf(values);if(copy.isEmpty()||copy.size()>64||copy.entrySet().stream().anyMatch(e->e.getKey().isBlank()||e.getValue()<0||e.getValue()>Short.MAX_VALUE))throw new IllegalArgumentException("invalid scoped topic verdict");return copy;}
    public ScopedTopicReport {receipts=List.copyOf(receipts);if(receipts.isEmpty()||receipts.stream().map(Receipt::ordinal).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid scoped topic report");}
    public Receipt receipt(String actor,int ordinal){return receipts.stream().filter(r->r.actor().equals(actor)&&r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing scoped topic receipt"));}
}
