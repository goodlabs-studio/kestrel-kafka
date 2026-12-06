// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;

/** Client observations, not independent log witnesses. IDs are the actual wire bytes in lowercase hex. */
public record TopicIdFetchReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,int ordinal,int partition,String topicId,int error,long highWatermark,int recordBytes,String matchedToken) {
        public Receipt {
            if(recordBytes<0 || recordBytes>1<<20 || matchedToken.length()>128 || !matchedToken.isEmpty() && recordBytes==0 || actor.isBlank() || ordinal<1 || ordinal>256 || partition<0 || error<0 || error>Short.MAX_VALUE || !topicId.matches("[0-9a-f]{32}") || topicId.equals("00000000000000000000000000000000"))throw new IllegalArgumentException("invalid topic-ID Fetch receipt");
        }
    }
    public TopicIdFetchReport {receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::ordinal).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid Fetch receipts");}
    public Receipt receipt(String actor,int ordinal){return receipts.stream().filter(r->r.actor().equals(actor) && r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing topic-ID Fetch receipt"));}
}
