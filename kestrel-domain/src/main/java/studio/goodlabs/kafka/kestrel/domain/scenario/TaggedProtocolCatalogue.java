// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.WitnessRef;

import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** The consumer supplies its matrix; KESTREL owns the paired behavior, not a product's promised API surface. */
final class TaggedProtocolCatalogue {
    static final String ID="protocol.unknown-tag-equivalence";
    private static final List<Fragment.Parameter> PARAMS=List.of(
        Fragment.Parameter.string("prefix","[A-Za-z][A-Za-z0-9_-]{0,39}",Optional.of("probe")),
        Fragment.Parameter.string("matrix","[0-9]{1,5}:[0-9]{1,5}:[A-Z_]+(,[0-9]{1,5}:[0-9]{1,5}:[A-Z_]+){0,11}",Optional.of("0:9:LEADER,18:3:CONNECTION_LOCAL")));
    static Catalogue.Entry instantiate(Map<String,String> args){
        var b=Fragment.binding(PARAMS,args);String prefix=b.apply("${prefix}"),matrix=b.apply("${matrix}");
        var actions=new ArrayList<Action>();var topics=new ArrayList<TopicSpec>();var assertions=new ArrayList<Assertion>();var seen=new HashSet<String>();
        actions.add(new Open("probe"));int i=0;
        for(String cell:matrix.split(",")){
            String[] f=cell.split(":");int api=Integer.parseInt(f[0]),version=Integer.parseInt(f[1]);
            if(!seen.add(api+":"+version))throw new IllegalArgumentException("duplicate exact probe matrix cell");
            String plain=prefix+"-"+i+"-plain",tagged=prefix+"-"+i+"-tagged";i++;
            topics.add(new TopicSpec(plain,1));topics.add(new TopicSpec(tagged,1));
            var op=new ProtocolProbePair("probe",api,version,ProbeRoute.valueOf(f[2]),plain,tagged,new UnknownBodyTag(65000,"unknown-extension".getBytes(java.nio.charset.StandardCharsets.UTF_8)),20000);
            actions.add(op);assertions.add(new ProtocolProbeOracle(op.expectation(),ActionRef.legacy(actions.size())));
        }
        actions.add(new Close("probe"));String topic=topics.get(0).name();
        var steps=new ArrayList<Step>();
        for(var spec:topics){
            var tp=new TopicPartition(spec.name(),0);String witness="initial-"+spec.name();
            steps.add(new Step.Witness(witness,StateRequest.unordered(new StateQuery.LogRead(tp,8,ReadIsolation.READ_UNCOMMITTED)),Step.WitnessTiming.WHEN_REACHED));
            assertions.add(new ExactLogOracle(WitnessRef.log(witness),tp,0,0,List.of()));
        }
        steps.add(new Step.StartWorkload());steps.add(new Step.AwaitWorkload());
        String desc="Compare exact flexible Kafka request outcomes with and without an actual unknown body tag on separately established topic, group and transaction identities. Matrix cells are declared by the consumer; neither transport failure nor missing error evidence is equivalence.";
        var scenario=new Scenario(ID,new ClusterSpecification(2,topics,KafkaTarget.of(4,1)),Set.of(),steps,assertions,Duration.ofMinutes(5));
        var workload=PlanBuilder.legacy(topic,List.of(Actor.wire("probe")),actions);workload.validateTopics(topics);
        return new Catalogue.Entry(ID,"1",desc,scenario,PARAMS,Map.of("prefix",prefix,"matrix",matrix),topic,"",List.of(),List.of(desc),false,Optional.empty(),Optional.of(workload));
    }
}
