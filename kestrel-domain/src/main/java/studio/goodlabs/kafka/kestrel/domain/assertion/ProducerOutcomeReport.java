// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;

/** Actual outcome of a native operation; never a claim about durable state. */
public record ProducerOutcomeReport(List<Receipt> receipts) implements WorkloadObservations {
    public sealed interface Receipt permits Attempt, FailedCommit, StagedOffset, StableOffset { String actor(); int ordinal(); }
    public record Attempt(String actor,int ordinal,String topic,int partition,boolean succeeded,String error,OptionalInt kafkaCode,boolean nativeCallback) implements Receipt {
        public Attempt {Objects.requireNonNull(error);Objects.requireNonNull(kafkaCode);if(topic.isBlank() || partition<0 || succeeded!=error.isEmpty() || kafkaCode.isPresent() && (succeeded || kafkaCode.getAsInt()<=0 || kafkaCode.getAsInt()>Short.MAX_VALUE))throw new IllegalArgumentException("invalid Produce attempt receipt");}
    }
    public record FailedCommit(String actor,int ordinal,String error,OptionalInt kafkaCode,boolean returnedBeforeDeadline) implements Receipt {
        public FailedCommit {Objects.requireNonNull(kafkaCode);if(error.isBlank() || kafkaCode.isPresent() && (kafkaCode.getAsInt()<=0 || kafkaCode.getAsInt()>Short.MAX_VALUE))throw new IllegalArgumentException("invalid native commit refusal");}
    }
    public record StagedOffset(String actor,int ordinal,String groupActor,long producerId,int producerEpoch,int addOffsetsError,int txnOffsetCommitError) implements Receipt {}
    public record StableOffset(String actor,int ordinal,int topError,int partitionError,OptionalLong offset,int attempts) implements Receipt { public StableOffset {Objects.requireNonNull(offset);} }
    public ProducerOutcomeReport { receipts=List.copyOf(receipts);var seen=new HashSet<Integer>();if(receipts.isEmpty() || receipts.stream().anyMatch(r->r.actor().isBlank() || r.ordinal()<1 || r.ordinal()>256 || !seen.add(r.ordinal())))throw new IllegalArgumentException("empty, invalid or duplicate producer outcome receipt"); }
}
