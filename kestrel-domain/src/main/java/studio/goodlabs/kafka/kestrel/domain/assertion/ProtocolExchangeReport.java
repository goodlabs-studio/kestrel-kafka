// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;

/** Exact response observations, including routing and version details. Neither response receipt nor client claim proves backend state. */
public record ProtocolExchangeReport(List<Receipt> receipts) implements WorkloadObservations {
    public sealed interface Receipt permits Metadata, Admin, Pipeline, Throttle, TimedProduce, InitIdentity {
        String actor(); ActionId action();
    }
    public record Partition(int partition,int error,int leader,List<Integer> replicas,List<Integer> offlineReplicas){
        public Partition { replicas=List.copyOf(replicas); offlineReplicas=List.copyOf(offlineReplicas); }
    }
    public record Metadata(String actor,ActionId action,String topic,int error,List<Partition> partitions,List<Integer> brokers,String topicId,OptionalInt transportAttempts) implements Receipt {
        public Metadata { partitions=List.copyOf(partitions); brokers=List.copyOf(brokers); Objects.requireNonNull(topicId);Objects.requireNonNull(transportAttempts); }
    }
    public enum Route { NATIVE, CONTROLLER, DIRECT_CONTROLLER }
    public record Verdict(String topic,int error,Optional<String> configValue){public Verdict{Objects.requireNonNull(configValue);}}
    public record Admin(String actor,ActionId action,List<Verdict> verdicts,Route route,OptionalInt version) implements Receipt {
        public Admin { verdicts=List.copyOf(verdicts);Objects.requireNonNull(route);Objects.requireNonNull(version); }
    }
    public record Response(int correlation,String topic) {}
    public record Pipeline(String actor,ActionId action,List<Integer> sent,List<Response> responses,Optional<Boolean> quiet) implements Receipt {
        public Pipeline { sent=List.copyOf(sent);responses=List.copyOf(responses);Objects.requireNonNull(quiet); }
    }
    public record Throttle(String actor,ActionId action,int millis) implements Receipt {}
    public record TimedProduce(String actor,ActionId action,long elapsedNanos,long offset,List<Integer> observedThrottles) implements Receipt {
        public TimedProduce { observedThrottles=List.copyOf(observedThrottles); }
    }
    /** Legacy wire InitProducerID results were ordered, so the decoder assigns the declared action. */
    public record InitIdentity(String actor,ActionId action,long producerId,int producerEpoch,int version) implements Receipt {}
    public ProtocolExchangeReport {
        receipts=List.copyOf(receipts);var ordinals=new HashSet<ActionId>();
        if(receipts.isEmpty() || receipts.stream().anyMatch(r->r.actor().isBlank() || !ordinals.add(r.action())))throw new IllegalArgumentException("empty, invalid or duplicate protocol receipt");
    }
    /** Derive the existing narrow topology oracle claim from the full Metadata observation, never an independent second claim. */
    public Optional<MetadataTopologyReport> topology(){
        var items=receipts.stream().filter(Metadata.class::isInstance).map(Metadata.class::cast).filter(m->m.error()==0 && !m.topicId().isEmpty()).map(m->new MetadataTopologyReport.Receipt(m.actor(),m.action(),m.topic(),m.topicId(),m.partitions().stream().map(p->new MetadataTopologyReport.Partition(p.partition(),p.leader())).toList())).toList();
        return items.isEmpty()?Optional.empty():Optional.of(new MetadataTopologyReport(items));
    }
}
