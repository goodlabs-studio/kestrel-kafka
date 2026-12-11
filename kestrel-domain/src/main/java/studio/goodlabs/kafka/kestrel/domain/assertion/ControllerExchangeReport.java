// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
public record ControllerExchangeReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,ActionId action,int broker,String createdTopic,int attempts){
        public Receipt {Objects.requireNonNull(createdTopic);if(actor.isBlank() || broker<0 || attempts<0 || attempts>64 || createdTopic.isEmpty()!=(attempts==0))throw new IllegalArgumentException("invalid controller receipt");}
    }
    public ControllerExchangeReport {receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::action).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid controller receipts");}
    public Receipt receipt(String actor,ActionRef action){return receipts.stream().filter(r->r.actor().equals(actor)&&r.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing controller receipt"));}
}
