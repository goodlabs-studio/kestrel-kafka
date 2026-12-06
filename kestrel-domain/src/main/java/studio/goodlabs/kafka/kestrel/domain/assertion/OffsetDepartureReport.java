// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
/** Actual client receipts for exact offset operations and an explicitly closed outstanding request. */
public record OffsetDepartureReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,int ordinal,String group,OptionalInt error,OptionalLong offset,int departedStartOrdinal){
        public Receipt {Objects.requireNonNull(error);Objects.requireNonNull(offset);if(actor.isBlank() || group.isBlank() || ordinal<1 || ordinal>256 || departedStartOrdinal<0 || departedStartOrdinal>=ordinal || error.isPresent()==(departedStartOrdinal>0) || departedStartOrdinal>0 && offset.isPresent() || error.orElse(0)<0 || error.orElse(0)>Short.MAX_VALUE || offset.orElse(0)<-1)throw new IllegalArgumentException("invalid offset receipt");}
    }
    public OffsetDepartureReport {receipts=List.copyOf(receipts);var seen=new HashSet<Integer>();if(receipts.isEmpty() || receipts.stream().anyMatch(r->!seen.add(r.ordinal())))throw new IllegalArgumentException("missing or duplicate offset receipts");}
    public Receipt receipt(String actor,int ordinal){return receipts.stream().filter(r->r.actor().equals(actor)&&r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing offset receipt"));}
}
