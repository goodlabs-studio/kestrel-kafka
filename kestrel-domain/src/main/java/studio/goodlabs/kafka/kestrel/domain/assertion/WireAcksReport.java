// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
/** Client socket observations, not evidence of a durable append. */
public record WireAcksReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Receipt(String actor,ActionId action,boolean sent,OptionalInt error,String transport){
        public Receipt{Objects.requireNonNull(error);Objects.requireNonNull(transport);if(actor.isBlank() || error.orElse(0)<0 || error.orElse(0)>Short.MAX_VALUE || error.isPresent() && (!sent || !transport.isEmpty()) || !sent && transport.isEmpty())throw new IllegalArgumentException("invalid acknowledgment receipt");}
    }
    public WireAcksReport{receipts=List.copyOf(receipts);if(receipts.isEmpty() || receipts.stream().map(Receipt::action).distinct().count()!=receipts.size())throw new IllegalArgumentException("invalid acknowledgment report");}
    public Receipt receipt(String actor,ActionRef action){return receipts.stream().filter(r->r.actor().equals(actor)&&r.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing acknowledgment receipt"));}
}
