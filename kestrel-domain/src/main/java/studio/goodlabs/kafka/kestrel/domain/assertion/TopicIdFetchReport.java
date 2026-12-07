// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;

/** Actual topic-ID Fetch responses. Extent is present only for the explicit v13 exchange. */
public record TopicIdFetchReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Extent(long highWatermark,int recordBytes,String matchedToken) {
        public Extent {
            Objects.requireNonNull(matchedToken);
            if(recordBytes<0 || recordBytes>1<<20 || matchedToken.length()>128 || !matchedToken.isEmpty() && recordBytes==0)
                throw new IllegalArgumentException("invalid Fetch extent");
        }
    }
    public record Receipt(String actor,int ordinal,int partition,String topicId,int error,Optional<Extent> extent) {
        public Receipt(String actor,int ordinal,int partition,String topicId,int error,long highWatermark,int recordBytes,String matchedToken) {
            this(actor,ordinal,partition,topicId,error,Optional.of(new Extent(highWatermark,recordBytes,matchedToken)));
        }
        public Receipt {
            Objects.requireNonNull(extent);
            if(actor.isBlank() || ordinal<1 || ordinal>256 || partition<0 || error<0 || error>Short.MAX_VALUE || !topicId.matches("[0-9a-f]{32}") || topicId.equals("0".repeat(32)))
                throw new IllegalArgumentException("invalid topic-ID Fetch receipt");
        }
        private Extent requiredExtent(){return extent.orElseThrow(()->new AssertionEvidenceException("missing Fetch extent"));}
        public long highWatermark(){return requiredExtent().highWatermark();}
        public int recordBytes(){return requiredExtent().recordBytes();}
        public String matchedToken(){return requiredExtent().matchedToken();}
    }
    public TopicIdFetchReport {receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::ordinal).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid Fetch receipts");}
    public Receipt receipt(String actor,int ordinal){return receipts.stream().filter(r->r.actor().equals(actor) && r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing topic-ID Fetch receipt"));}
}
