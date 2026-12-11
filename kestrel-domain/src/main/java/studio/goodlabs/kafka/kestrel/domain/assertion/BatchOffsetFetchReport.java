// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult;

/** Client claims, retained by actor/action action. Offsets are not inferred from response codes. */
public record BatchOffsetFetchReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,ActionId action,List<GroupOffsetResult> groups){
        public Receipt {groups=List.copyOf(groups);if(actor.isBlank() || groups.isEmpty() || groups.size()>64 || groups.stream().map(GroupOffsetResult::group).distinct().count()!=groups.size())throw new IllegalArgumentException("invalid batch receipt");}
    }
    public BatchOffsetFetchReport {receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::action).distinct().count()!=receipts.size())throw new IllegalArgumentException("missing or duplicate batch receipts");}
    public Receipt receipt(String actor,ActionRef action){return receipts.stream().filter(r->r.actor().equals(actor)&&r.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing batch offset receipt"));}
}
