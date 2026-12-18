// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;

/**
 * One isolated exact topic-ID Fetch: compare the client ID with independent topology and the correlated broker answer. Fetch v13 is addressed by the identity an exact Metadata the
 * definition names reported, and its receipt carries the extent; Fetch v16 is addressed by the identity the application found itself, its receipt carries no extent, and the identity it
 * names must be the one the cluster holds at {@code current}. Which of the two a receipt answers is the receipt's own shape, which admission ({@code TopicIdFetchAdmission}) holds to the
 * version of the action it answers.
 */
public record TopicIdFetchOracle(String actor,ActionRef action,TopicPartition partition,String source,String current,String before,String after,int error,OptionalLong watermark,boolean requireRecords,String token) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public TopicIdFetchOracle {
        Objects.requireNonNull(partition);Objects.requireNonNull(watermark);Objects.requireNonNull(token);
        if(watermark.orElse(0)<0 || token.length()>128 || !token.isEmpty() && !requireRecords || error!=0 && (watermark.isPresent() || requireRecords || !token.isEmpty()))throw new IllegalArgumentException("invalid Fetch payload expectation");
        if(actor.isBlank() || source.isBlank() || current.isBlank() || before.isBlank() || after.isBlank() || before.equals(after) || error<0 || error>Short.MAX_VALUE)throw new IllegalArgumentException("invalid topic-ID Fetch assertion");
    }
    @Override public String name(){return "topic-ID Fetch "+actor+"/"+action+" "+source+" -> "+current+" error="+error;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){var w=new ArrayList<WitnessRequirement>();for(String n:new LinkedHashSet<>(List.of(source,current)))w.add(new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER));for(String n:List.of(before,after))w.add(new WitnessRequirement(n,"partition-offsets",ConsistencyGuarantee.AT_LEAST_FRONTIER));return List.copyOf(w);}
    @Override public Set<CapabilityRequirement> requires(){var c=new LinkedHashSet<>(EvidenceAssertion.super.requires());for(var x:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS))c.add(new CapabilityRequirement(x));return Set.copyOf(c);}
    private StateValue.TopicTopology topology(Evidence e,String n){var s=e.witness(n);if(!(s.query() instanceof StateQuery.Topology q) || !q.topics().contains(partition.topic()) || !(s.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t))throw new AssertionEvidenceException("missing topology "+n);return t.topics().stream().filter(x->x.topic().equals(partition.topic()) && x.exists() && x.partitions().stream().anyMatch(y->y.partition()==partition.partition())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing topic partition "+n));}
    private long frontier(Evidence e,String n){return e.witness(n).frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier "+n));}
    private long offsetFrontier(Evidence e,String n){if(!(e.witness(n).query() instanceof StateQuery.PartitionOffsets q) || !q.partitions().contains(partition))throw new AssertionEvidenceException("wrong offset witness "+n);return frontier(e,n);}
    @Override public AssertionResult evaluate(Evidence e){
        var a=topology(e,source);var b=topology(e,current);long lo=offsetFrontier(e,before),hi=offsetFrontier(e,after);
        if(frontier(e,source)>frontier(e,current) || frontier(e,current)>lo || lo>=hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid Fetch frontiers");
        var receipt=e.workload(TopicIdFetchReport.class).receipt(actor,action);
        boolean explicit=receipt.extent().isPresent();int version=explicit?13:16;
        if(!explicit && (watermark.isPresent() || requireRecords || !token.isEmpty()))return fail("a Fetch v16 receipt reports no extent, which the assertion states");
        boolean retired=explicit && !a.topicId().equals(b.topicId());
        if(!receipt.topicId().equals(explicit?a.topicId():b.topicId()) || receipt.partition()!=partition.partition() || receipt.error()!=error || explicit && retired!=(error==100) || !explicit && error==100 || explicit && (watermark.isPresent() && watermark.getAsLong()!=receipt.highWatermark() || requireRecords && receipt.recordBytes()==0 || !token.isEmpty() && !receipt.values().contains(token)))return fail("identity or client error differs");
        var target=new PartitionReference(retired?new TopicReference.Unresolved(a.topicId()):new TopicReference.Resolved(partition.topic()),partition.partition());
        var requests=e.trace().stream().filter(x->x instanceof ScenarioEvent.RequestObserved r && r.api().value()==1 && r.sequence()>lo && r.sequence()<=hi).map(x->(ScenarioEvent.RequestObserved)x).toList();
        if(requests.size()!=1)return fail("expected exactly one Fetch in measured window");
        var req=requests.get(0);int leader=b.partitions().stream().filter(x->x.partition()==partition.partition()).findFirst().orElseThrow().leader();if(req.broker()!=leader || req.version()!=version || req.responseAttributionUnknown() || req.partitionsTruncated() || !req.partitions().equals(List.of(target)))return fail("wrong or ambiguous Fetch request");
        var replies=e.trace().stream().filter(x->x instanceof ScenarioEvent.ResponseWritten r && r.requestId().equals(req.requestId())).map(x->(ScenarioEvent.ResponseWritten)x).toList();
        if(replies.size()!=1 || replies.get(0).sequence()<=req.sequence() || replies.get(0).sequence()>hi || !replies.get(0).connection().equals(req.connection()))return fail("missing or ambiguous Fetch response");
        var errors=replies.get(0).errors().orElseThrow(()->new AssertionEvidenceException("missing response errors"));var entities=errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated response errors"));
        if(errors.topLevel().isEmpty() || errors.topLevel().get().value()!=0 || entities.size()!=1 || errors.errorFor(target).map(KafkaErrorCode::value).orElse((short)-1)!=error)return fail("backend error or scope differs");
        return AssertionResult.pass(name());
    }
    private AssertionResult fail(String why){return AssertionResult.fail(name(),why);}
}
