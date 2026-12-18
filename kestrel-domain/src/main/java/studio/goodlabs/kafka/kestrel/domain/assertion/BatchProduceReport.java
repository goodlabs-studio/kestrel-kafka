// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
/** Client observations; never substitutes for backend response evidence. */
public record BatchProduceReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,ActionId action,Map<TopicPartition,Integer> errors){public Receipt{errors=Map.copyOf(errors);if(actor.isBlank() || errors.isEmpty() || errors.size()>64 || errors.values().stream().anyMatch(e->e<0 || e>Short.MAX_VALUE))throw new IllegalArgumentException("invalid batch Produce receipt");}}
    public BatchProduceReport{receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::action).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid batch Produce report");}
    public Receipt receipt(String actor,ActionRef action){return receipts.stream().filter(r->r.actor().equals(actor) && r.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing batch Produce receipt"));}
}
