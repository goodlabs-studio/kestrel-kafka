// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
/** Actual key/value acknowledgements and exact consumer deliveries. */
public record KeyedBatchReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Record(int partition,long offset,String key,String value){public Record{if(partition<0 || offset<0 || key.isEmpty() || value.isEmpty())throw new IllegalArgumentException("invalid keyed observation");}}
    /** {@code topic} is the name of the topic the batch was sent to, or its reader read it from: a batch of another topic is never read as the request's. */
    public record Receipt(String actor,ActionId action,String topic,List<Record> records){public Receipt{records=List.copyOf(records);if(actor.isBlank() || topic==null || topic.isBlank() || records.isEmpty() || records.size()>256 || records.stream().map(r->r.partition()+":"+r.offset()).distinct().count()!=records.size() || records.stream().map(Record::value).distinct().count()!=records.size())throw new IllegalArgumentException("invalid keyed batch receipt");}}
    public KeyedBatchReport{receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::action).distinct().count()!=receipts.size())throw new IllegalArgumentException("duplicate or missing keyed receipts");}
    public Receipt receipt(String actor,ActionRef action){return receipts.stream().filter(r->r.actor().equals(actor)&&r.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing keyed receipt"));}
}
