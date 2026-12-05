// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
/** Client-side resolution observations; committed state is established independently. */
public record TransactionResolutionReport(List<Resolution> resolutions,Map<String,List<String>> reads) implements WorkloadObservations {
    public record Resolution(String actor,int ordinal,boolean produced,String produceError,boolean commitAttempted,boolean committed,String commitError,boolean abortAttempted,String abortError) {
        public Resolution {Objects.requireNonNull(produceError);Objects.requireNonNull(commitError);Objects.requireNonNull(abortError);
            if(actor.isBlank() || ordinal<1 || ordinal>256 || !produced && !produceError.isEmpty() || !commitAttempted && (!commitError.isEmpty() || committed) || committed && (!produceError.isEmpty() || !commitError.isEmpty() || abortAttempted) || commitAttempted!=produceError.isEmpty() || !abortAttempted && !abortError.isEmpty())throw new IllegalArgumentException("contradictory resolution receipt");
        }
    }
    public TransactionResolutionReport {resolutions=List.copyOf(resolutions);var copy=new HashMap<String,List<String>>();reads.forEach((k,v)->{if(k.isBlank())throw new IllegalArgumentException("blank read witness");copy.put(k,List.copyOf(v));});reads=Map.copyOf(copy);if(resolutions.isEmpty() || resolutions.stream().map(Resolution::ordinal).distinct().count()!=resolutions.size())throw new IllegalArgumentException("invalid resolution receipts");}
    public Resolution receipt(String actor,int ordinal){return resolutions.stream().filter(r->r.ordinal()==ordinal && r.actor().equals(actor)).findFirst().orElseThrow(()->new AssertionEvidenceException("missing resolution receipt"));}
}
