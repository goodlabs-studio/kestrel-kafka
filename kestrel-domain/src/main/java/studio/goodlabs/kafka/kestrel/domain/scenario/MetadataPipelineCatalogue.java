// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.time.Duration;
import java.util.*;
import java.util.stream.IntStream;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.fault.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
final class MetadataPipelineCatalogue {
    static final String FIFO="metadata.pipeline-fifo", ISOLATION="metadata.pipeline-isolation";
    static final List<String> IDS=List.of(FIFO,ISOLATION);
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,55}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        boolean fifo=FIFO.equals(id);if(!fifo&&!ISOLATION.equals(id))throw new IllegalArgumentException("unknown pipeline definition");
        var topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");var topics=IntStream.range(0,fifo?5:32).mapToObj(i->i==0?topic:topic+"-"+i).toList();var bystander=topic+"-other";
        var actors=new ArrayList<Actor>(List.of(Actor.wire("stalled")));var a=new PlanBuilder();var s=new ArrayList<Step>();var specs=new ArrayList<TopicSpec>();topics.forEach(t->specs.add(new TopicSpec(t,1)));if(!fifo){specs.add(new TopicSpec(bystander,1));actors.add(Actor.wire("bystander"));}
        var rule=new RuleId("held-head");s.add(new Step.Inject(new FaultRule(rule,new RequestSelector(KafkaApiKey.of(3),Optional.of(topic),Optional.empty(),new Occurrence(1,OccurrenceScope.CLUSTER)),RequestPhase.BEFORE_APPLY,new RuleAction.HoldRequest())));
        s.add(new Step.StartWorkload());a.operation(new Open("stalled"));a.operation(new MetadataPipeline("stalled",PipelineMode.SEND,topics,20000));
        mark(a,s,"sent",new Step.AwaitHold(rule));
        if(fifo){a.operation(new MetadataPipeline("stalled",PipelineMode.QUIET,topics,2000)).expecting(Expect.pipelineQuiet());}
        else {a.operation(new Open("bystander"));probe(a,"bystander",bystander);a.operation(new Close("bystander"));}
        mark(a,s,"release",new Step.ReleaseHold(rule));a.operation(new MetadataPipeline("stalled",PipelineMode.DRAIN,topics,fifo?30000:60000));probe(a,"stalled",fifo?topic:bystander);a.operation(new Close("stalled"));s.add(new Step.AwaitWorkload());
        String description=fifo?"Five pipelined Metadata requests return in exact FIFO order and content; no byte may arrive during the held head, and the same connection remains usable.":"Thirty-two pipelined Metadata requests drain after a held head is released; a separate client completes its Metadata exchange while the first is held, and the original connection remains usable.";
        return new Catalogue.Entry(id,"1",description,new Scenario(id,new ClusterSpecification(2,specs,KafkaTarget.of(3,7)),Set.of(),s,List.of(new MetadataPipelineOracle(rule,topic,fifo?Optional.empty():Optional.of(bystander)),a.assertions(topic).answers().orElseThrow()),Duration.ofMinutes(5)),List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(description),Optional.of(a.build(topic,actors)));
    }
    private static void probe(PlanBuilder a,String actor,String topic){a.operation(new WireMetadata(actor,topic,12,20000)).expecting(Expect.metadata(0,List.of(new ActionAnswerOracle.MetadataPartition(0,0,OptionalInt.empty(),List.of(),List.of())),List.of()));}
    private static void mark(PlanBuilder a,List<Step>s,String n,Step step){a.operation(new Checkpoint(n));s.add(new Step.AwaitWorkloadCheckpoint(n,Step.CheckpointMode.LIVE_CONTROL_LANE));s.add(step);s.add(new Step.ResumeWorkload(n));}
}
