// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
/** Actual key/value acknowledgements and exact consumer deliveries. */
public record KeyedBatchReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Record(int partition,long offset,String key,String value){public Record{if(partition<0 || offset<0 || key.isEmpty() || value.isEmpty())throw new IllegalArgumentException("invalid keyed observation");}}
    public record Receipt(String actor,int ordinal,List<Record> records){public Receipt{records=List.copyOf(records);if(actor.isBlank() || ordinal<1 || ordinal>256 || records.isEmpty() || records.size()>256 || records.stream().map(r->r.partition()+":"+r.offset()).distinct().count()!=records.size() || records.stream().map(Record::value).distinct().count()!=records.size())throw new IllegalArgumentException("invalid keyed batch receipt");}}
    public KeyedBatchReport{receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::ordinal).distinct().count()!=receipts.size())throw new IllegalArgumentException("duplicate or missing keyed receipts");}
    public Receipt receipt(String actor,int ordinal){return receipts.stream().filter(r->r.actor().equals(actor)&&r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing keyed receipt"));}
}
