// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
/** Client-side resolution observations; committed state is established independently. */
public record TransactionResolutionReport(List<Resolution> resolutions,List<Recovery> recoveries) implements WorkloadObservations {
    public record Resolution(String actor,int ordinal,boolean produced,String produceError,boolean commitAttempted,boolean committed,String commitError,boolean abortAttempted,String abortError,int settlementOrdinal) {
        public Resolution {Objects.requireNonNull(produceError);Objects.requireNonNull(commitError);Objects.requireNonNull(abortError);
            if(actor.isBlank() || ordinal<1 || ordinal>256 || settlementOrdinal<0 || settlementOrdinal>256 || settlementOrdinal!=0 && settlementOrdinal<=ordinal || !produced && !produceError.isEmpty() || !commitAttempted && (!commitError.isEmpty() || committed) || committed && (!produceError.isEmpty() || !commitError.isEmpty() || abortAttempted) || commitAttempted!=produceError.isEmpty() || !abortAttempted && !abortError.isEmpty())throw new IllegalArgumentException("contradictory resolution receipt");
        }
    }
    public record Recovery(String actor,int ordinal,int priorOrdinal,boolean skipped,boolean committed) {
        public Recovery {if(actor.isBlank() || ordinal<1 || ordinal>256 || priorOrdinal<1 || priorOrdinal>=ordinal || skipped==committed)throw new IllegalArgumentException("invalid recovery receipt");}
    }
    public TransactionResolutionReport {resolutions=List.copyOf(resolutions);recoveries=List.copyOf(recoveries);var seen=new HashSet<Integer>();if(resolutions.isEmpty() || resolutions.stream().anyMatch(r->!seen.add(r.ordinal())) || recoveries.stream().anyMatch(r->!seen.add(r.ordinal())))throw new IllegalArgumentException("invalid resolution receipts");}
    public Resolution receipt(String actor,int ordinal){return resolutions.stream().filter(r->r.ordinal()==ordinal && r.actor().equals(actor)).findFirst().orElseThrow(()->new AssertionEvidenceException("missing resolution receipt"));}
}
