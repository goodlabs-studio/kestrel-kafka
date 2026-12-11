// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;

/** Actual client operation claims; offsets, timing and errors are retained, not backend witnesses. */
public record NativeConsumerReport(List<Receipt> receipts, Map<String,List<String>> terminalErrors) implements WorkloadObservations {
    public sealed interface Receipt permits Poll, TopicPoll, Commit, SelectedCommit, ListOffset, Window, FetchStart, Reset, Discovery, Errors {
        String actor(); ActionId action();
    }
    public record Record(int partition,long offset,String value) {
        public Record { if(partition<0 || offset<0)throw new IllegalArgumentException("invalid record position"); Objects.requireNonNull(value); }
    }
    public record TopicRecord(String topic,int partition,long offset,String value) {
        public TopicRecord { if(topic.isBlank() || partition<0 || offset<0)throw new IllegalArgumentException("invalid topic record position"); Objects.requireNonNull(value); }
    }
    public record Poll(String actor,ActionId action,List<Record> records,List<String> errors,List<Integer> kafkaCodes) implements Receipt {
        public Poll { records=List.copyOf(records); errors=List.copyOf(errors); kafkaCodes=List.copyOf(kafkaCodes); }
    }
    public record TopicPoll(String actor,ActionId action,List<TopicRecord> records,List<String> errors) implements Receipt {
        public TopicPoll { records=List.copyOf(records); errors=List.copyOf(errors); }
    }
    public record Commit(String actor,ActionId action) implements Receipt {}
    public record SelectedCommit(String actor,ActionId action,int partition,long offset) implements Receipt {}
    public record ListOffset(String actor,ActionId action,int partition,long offset) implements Receipt {}
    /** Ordinal is the join action, not the start. */
    public record Window(String actor,ActionId action,ActionId start,long elapsedMillis,int polls) implements Receipt {}
    public record FetchStart(String actor,ActionId action,boolean written,int pollCalls) implements Receipt {}
    public record Reset(String actor,ActionId action,int socketsReset,boolean pollPending,boolean joined) implements Receipt {}
    public record Discovery(String actor,ActionId action,long metadataReads,Optional<Boolean> pendingProduce) implements Receipt { public Discovery { Objects.requireNonNull(pendingProduce); } }
    public record Error(String message,OptionalInt kafkaCode,Optional<Boolean> retriable) {
        public Error { Objects.requireNonNull(kafkaCode);Objects.requireNonNull(retriable);if(message.isBlank() || kafkaCode.isPresent()!=retriable.isPresent() || kafkaCode.isPresent() && (kafkaCode.getAsInt()<1 || kafkaCode.getAsInt()>Short.MAX_VALUE))throw new IllegalArgumentException("invalid consumer error observation"); }
    }
    public record Errors(String actor,ActionId action,List<Error> errors) implements Receipt { public Errors { errors=List.copyOf(errors); } }
    public NativeConsumerReport {
        receipts=List.copyOf(receipts);
        var copied=new LinkedHashMap<String,List<String>>();terminalErrors.forEach((actor,errors)->copied.put(actor,List.copyOf(errors)));terminalErrors=Map.copyOf(copied);
        var ordinals=new HashSet<ActionId>();
        if(receipts.isEmpty() || receipts.stream().anyMatch(r->r.actor().isBlank() || !ordinals.add(r.action())))throw new IllegalArgumentException("empty, invalid or duplicate native consumer receipt");
        var actors=new HashSet<String>();for(var r:receipts)if(r instanceof Errors)actors.add(r.actor());
        if(!actors.equals(terminalErrors.keySet()))throw new IllegalArgumentException("missing or foreign terminal error observations");
    }
}
