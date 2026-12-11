// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
/** Actual client receipts for exact offset operations and an explicitly closed outstanding request. */
public record OffsetDepartureReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,ActionId action,String group,OptionalInt error,OptionalLong offset,Optional<ActionId> departedStart){
        public Receipt {Objects.requireNonNull(error);Objects.requireNonNull(offset);if(actor.isBlank() || group.isBlank() || error.isPresent()==departedStart.isPresent() || departedStart.equals(Optional.of(action)) || departedStart.isPresent() && offset.isPresent() || error.orElse(0)<0 || error.orElse(0)>Short.MAX_VALUE || offset.orElse(0)<-1)throw new IllegalArgumentException("invalid offset receipt");}
    }
    public OffsetDepartureReport {receipts=List.copyOf(receipts);var seen=new HashSet<ActionId>();if(receipts.isEmpty() || receipts.stream().anyMatch(r->!seen.add(r.action())))throw new IllegalArgumentException("missing or duplicate offset receipts");}
    public Receipt receipt(String actor,ActionRef action){return receipts.stream().filter(r->r.actor().equals(actor)&&r.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing offset receipt"));}
}
