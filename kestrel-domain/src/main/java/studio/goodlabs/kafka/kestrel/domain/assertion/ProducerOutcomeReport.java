// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;

/** Actual outcome of a native operation; never a claim about durable state. */
public record ProducerOutcomeReport(List<Receipt> receipts) implements WorkloadObservations {
    public sealed interface Receipt permits Attempt, CommitAttempt, StagedOffset, StableOffset { String actor(); ActionId action(); }
    public record Attempt(String actor,ActionId action,String topic,int partition,boolean succeeded,String error,OptionalInt kafkaCode,boolean nativeCallback) implements Receipt {
        public Attempt {Objects.requireNonNull(error);Objects.requireNonNull(kafkaCode);if(topic.isBlank() || partition<0 || succeeded!=error.isEmpty() || kafkaCode.isPresent() && (succeeded || kafkaCode.getAsInt()<=0 || kafkaCode.getAsInt()>Short.MAX_VALUE))throw new IllegalArgumentException("invalid Produce attempt receipt");}
    }
    /** One transaction commit attempt: refused with the client's {@code error} (and the Kafka code it maps to), or, with no error, succeeded. */
    public record CommitAttempt(String actor,ActionId action,String error,OptionalInt kafkaCode,boolean returnedBeforeDeadline) implements Receipt {
        public CommitAttempt {Objects.requireNonNull(error);Objects.requireNonNull(kafkaCode);if(kafkaCode.isPresent() && (error.isEmpty() || kafkaCode.getAsInt()<=0 || kafkaCode.getAsInt()>Short.MAX_VALUE))throw new IllegalArgumentException("invalid native commit attempt");}
        public boolean succeeded(){return error.isEmpty();}
    }
    public record StagedOffset(String actor,ActionId action,String groupActor,long producerId,int producerEpoch,int addOffsetsError,int txnOffsetCommitError) implements Receipt {}
    public record StableOffset(String actor,ActionId action,int topError,int partitionError,OptionalLong offset,int attempts) implements Receipt { public StableOffset {Objects.requireNonNull(offset);} }
    public ProducerOutcomeReport { receipts=List.copyOf(receipts);var seen=new HashSet<ActionId>();if(receipts.isEmpty() || receipts.stream().anyMatch(r->r.actor().isBlank() || !seen.add(r.action())))throw new IllegalArgumentException("empty, invalid or duplicate producer outcome receipt"); }
}
