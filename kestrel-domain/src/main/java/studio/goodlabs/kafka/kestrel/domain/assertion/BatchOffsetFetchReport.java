// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.GroupOffsetResult;

/** Client claims, retained by actor/action ordinal. Offsets are not inferred from response codes. */
public record BatchOffsetFetchReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,int ordinal,List<GroupOffsetResult> groups){
        public Receipt {groups=List.copyOf(groups);if(actor.isBlank() || ordinal<1 || ordinal>256 || groups.isEmpty() || groups.size()>64 || groups.stream().map(GroupOffsetResult::group).distinct().count()!=groups.size())throw new IllegalArgumentException("invalid batch receipt");}
    }
    public BatchOffsetFetchReport {receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::ordinal).distinct().count()!=receipts.size())throw new IllegalArgumentException("missing or duplicate batch receipts");}
    public Receipt receipt(String actor,int ordinal){return receipts.stream().filter(r->r.actor().equals(actor)&&r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing batch offset receipt"));}
}
