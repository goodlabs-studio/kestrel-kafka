// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;

/** Action-indexed native client claims. No claim is independent backend evidence. */
public record ControlLaneReport(List<Receipt> receipts) implements WorkloadObservations {
    public sealed interface Receipt permits Acknowledged,Quiet,Assignment,PartitionBinding,Values,Revocations,Feature,Processed {
        int ordinal();
    }
    public record Ack(int partition,long offset,String value,String error) {
        public Ack {if(partition<0 || error.isEmpty() && offset< -1)throw new IllegalArgumentException("invalid callback observation");Objects.requireNonNull(value);}
    }
    public record Acknowledged(int ordinal,String actor,List<Ack> callbacks) implements Receipt {
        public Acknowledged {callbacks=List.copyOf(callbacks);}
    }
    public record Quiet(int ordinal,String actor,long elapsedNanos,int completions) implements Receipt {}
    public record Member(String actor,List<Integer> partitions) {public Member{partitions=List.copyOf(partitions);}}
    public record Assignment(int ordinal,List<Member> members) implements Receipt {public Assignment{members=List.copyOf(members);}}
    public record PartitionBinding(int ordinal,String actor,String name,List<Integer> owned) implements Receipt {public PartitionBinding{owned=List.copyOf(owned);}}
    public record Values(int ordinal,String actor,List<String> values,List<String> errors) implements Receipt {public Values{values=List.copyOf(values);errors=List.copyOf(errors);}}
    public record Revocations(int ordinal,String actor,List<List<Integer>> events) implements Receipt {public Revocations{events=events.stream().map(List::copyOf).toList();}}
    public record Feature(int ordinal,String name,int level) implements Receipt {}
    public record Processed(int ordinal,String actor,String inputTopic,int inputPartition,long inputOffset,String input,String outputTopic,int outputPartition,long outputOffset,String output) implements Receipt {}
    public ControlLaneReport {
        receipts=List.copyOf(receipts);
        if(receipts.isEmpty())throw new IllegalArgumentException("empty control-lane receipts");
        int previous=0;for(var r:receipts){if(r.ordinal()<=previous || r.ordinal()>256)throw new IllegalArgumentException("unordered or invalid control-lane receipts");previous=r.ordinal();}
    }
}
