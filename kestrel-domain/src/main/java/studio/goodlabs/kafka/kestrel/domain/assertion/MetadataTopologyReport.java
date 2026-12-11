// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
/** Client claims keyed by action, separate from independent topology. Topic IDs are lower-case hex of the 16 wire bytes. */
public record MetadataTopologyReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Partition(int partition,int leader){public Partition {if(partition<0 || leader< -1)throw new IllegalArgumentException("invalid Metadata partition");}}
    public record Receipt(String actor,ActionId action,String topic,String topicId,List<Partition> partitions){public Receipt {partitions=List.copyOf(partitions);if(actor.isBlank() || topic.isBlank() || !topicId.matches("[0-9a-f]{32}") || topicId.equals("00000000000000000000000000000000") || partitions.isEmpty() || partitions.stream().map(Partition::partition).distinct().count()!=partitions.size())throw new IllegalArgumentException("invalid Metadata identity receipt");}}
    public MetadataTopologyReport {receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::action).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid Metadata receipts");}
    public Receipt receipt(String actor,ActionRef action){return receipts.stream().filter(r->r.actor().equals(actor) && r.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing Metadata topology receipt"));}
}
