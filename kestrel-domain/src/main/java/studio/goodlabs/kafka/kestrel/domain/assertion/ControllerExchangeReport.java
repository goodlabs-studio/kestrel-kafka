// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
public record ControllerExchangeReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,int ordinal,int broker,String createdTopic,int attempts){
        public Receipt {Objects.requireNonNull(createdTopic);if(actor.isBlank() || ordinal<1 || ordinal>256 || broker<0 || attempts<0 || attempts>64 || createdTopic.isEmpty()!=(attempts==0))throw new IllegalArgumentException("invalid controller receipt");}
    }
    public ControllerExchangeReport {receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::ordinal).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid controller receipts");}
    public Receipt receipt(String actor,int ordinal){return receipts.stream().filter(r->r.actor().equals(actor)&&r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing controller receipt"));}
}
