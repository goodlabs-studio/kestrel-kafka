// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
/** Client-side resolution observations; committed state is established independently. */
public record TransactionResolutionReport(List<Resolution> resolutions,List<Recovery> recoveries) implements WorkloadObservations {
    public record Resolution(String actor,ActionId action,boolean produced,String produceError,boolean commitAttempted,boolean committed,String commitError,boolean abortAttempted,String abortError) {
        public Resolution {Objects.requireNonNull(produceError);Objects.requireNonNull(commitError);Objects.requireNonNull(abortError);
            if(actor.isBlank() || !produced && !produceError.isEmpty() || !commitAttempted && (!commitError.isEmpty() || committed) || committed && (!produceError.isEmpty() || !commitError.isEmpty() || abortAttempted) || commitAttempted!=produceError.isEmpty() || !abortAttempted && !abortError.isEmpty())throw new IllegalArgumentException("contradictory resolution receipt");
        }
    }
    /** {@code consumed} is the value a recovery that reprocessed its input consumed from it, present exactly when one was observed (an empty or whitespace-only value is a value); absent when the prior work was committed or the recovery sends a record of its own. Whether it is the value the experiment requires is the definition's judgment ({@code ActionAnswerOracle.ProcessedInput}). */
    public record Recovery(String actor,ActionId action,ActionId prior,boolean skipped,boolean committed,java.util.Optional<String> consumed) {
        public Recovery {java.util.Objects.requireNonNull(consumed);if(actor.isBlank() || prior.equals(action) || skipped==committed || skipped && consumed.isPresent())throw new IllegalArgumentException("invalid recovery receipt");}
    }
    public TransactionResolutionReport {resolutions=List.copyOf(resolutions);recoveries=List.copyOf(recoveries);var seen=new HashSet<ActionId>();if(resolutions.isEmpty() && recoveries.isEmpty() || resolutions.stream().anyMatch(r->!seen.add(r.action())) || recoveries.stream().anyMatch(r->!seen.add(r.action())))throw new IllegalArgumentException("invalid resolution receipts");}
    public Resolution receipt(String actor,ActionRef action){return resolutions.stream().filter(r->r.action().equals(action.id()) && r.actor().equals(actor)).findFirst().orElseThrow(()->new AssertionEvidenceException("missing resolution receipt"));}
}
