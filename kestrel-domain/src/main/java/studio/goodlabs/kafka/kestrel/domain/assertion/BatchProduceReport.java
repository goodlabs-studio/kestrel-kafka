// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
/** Client observations; never substitutes for backend response evidence. */
public record BatchProduceReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,int ordinal,Map<TopicPartition,Integer> errors){public Receipt{errors=Map.copyOf(errors);if(actor.isBlank() || ordinal<1 || ordinal>256 || errors.isEmpty() || errors.size()>64 || errors.values().stream().anyMatch(e->e<0 || e>Short.MAX_VALUE))throw new IllegalArgumentException("invalid batch Produce receipt");}}
    public BatchProduceReport{receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::ordinal).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid batch Produce report");}
    public Receipt receipt(String actor,int ordinal){return receipts.stream().filter(r->r.actor().equals(actor) && r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing batch Produce receipt"));}
}
