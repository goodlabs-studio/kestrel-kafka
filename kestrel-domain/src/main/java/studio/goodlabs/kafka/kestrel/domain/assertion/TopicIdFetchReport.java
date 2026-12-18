// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;

/** Actual topic-ID Fetch responses. Extent is present only for the explicit v13 exchange. */
public record TopicIdFetchReport(List<Receipt> receipts) implements WorkloadObservations {
    /** What the broker's answer held: the high watermark, the size of the records and the value of every record it carried, exactly as received (the definition's statement judges them). */
    public record Extent(long highWatermark,int recordBytes,List<String> values) {
        public static final int MAX_VALUES=256,MAX_VALUE_LENGTH=256;
        public Extent {
            values=List.copyOf(values);
            if(recordBytes<0 || recordBytes>1<<20 || values.size()>MAX_VALUES || values.stream().anyMatch(v->v.length()>MAX_VALUE_LENGTH) || !values.isEmpty() && recordBytes==0)
                throw new IllegalArgumentException("invalid Fetch extent");
        }
    }
    public record Receipt(String actor,ActionId action,int partition,String topicId,int error,Optional<Extent> extent) {
        public Receipt(String actor,ActionId action,int partition,String topicId,int error,long highWatermark,int recordBytes,List<String> values) {
            this(actor,action,partition,topicId,error,Optional.of(new Extent(highWatermark,recordBytes,values)));
        }
        public Receipt {
            Objects.requireNonNull(extent);
            if(actor.isBlank() || partition<0 || error<0 || error>Short.MAX_VALUE || !topicId.matches("[0-9a-f]{32}") || topicId.equals("0".repeat(32)))
                throw new IllegalArgumentException("invalid topic-ID Fetch receipt");
        }
        private Extent requiredExtent(){return extent.orElseThrow(()->new AssertionEvidenceException("missing Fetch extent"));}
        public long highWatermark(){return requiredExtent().highWatermark();}
        public int recordBytes(){return requiredExtent().recordBytes();}
        public List<String> values(){return requiredExtent().values();}
    }
    public TopicIdFetchReport {receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::action).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid Fetch receipts");}
    public Receipt receipt(String actor,ActionRef action){return receipts.stream().filter(r->r.actor().equals(actor) && r.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing topic-ID Fetch receipt"));}
}
