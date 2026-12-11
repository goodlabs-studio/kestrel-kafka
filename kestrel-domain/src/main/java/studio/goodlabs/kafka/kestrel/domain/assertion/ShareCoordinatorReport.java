// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey;
/** Actual client Metadata UUID and both decoded coordinator entries. */
public record ShareCoordinatorReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,ActionId action,ShareCoordinatorKey key,String topicId,CoordinatorDiscoveryReport.Key share,CoordinatorDiscoveryReport.Key group){
        public Receipt{Objects.requireNonNull(key);Objects.requireNonNull(share);Objects.requireNonNull(group);if(actor.isBlank()||!key.wireKey(topicId).equals(share.key())||!key.group().equals(group.key())||share.error()!=0||group.error()!=0||share.node()==group.node()||share.endpoint().equals(group.endpoint()))throw new IllegalArgumentException("invalid share lookup receipt");}
    }
    public ShareCoordinatorReport{receipts=List.copyOf(receipts);if(receipts.stream().map(Receipt::action).distinct().count()!=receipts.size())throw new IllegalArgumentException("duplicate share receipt");}
    public Receipt receipt(String actor,ActionRef action){return receipts.stream().filter(r->r.actor().equals(actor)&&r.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing share coordinator receipt"));}
}
