// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;

import java.time.Duration;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.cluster.*;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.kafka.*;
import studio.goodlabs.kafka.kestrel.domain.state.*;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

final class CoordinatorDirectoryCatalogue {
    static final String ID="coordinator.ordered-directory-batches";
    private static final Fragment.Parameter TOPIC=Fragment.Parameter.string("topic","[A-Za-z][A-Za-z0-9_-]{0,63}",Optional.of("orders"));
    static Catalogue.Entry instantiate(String id,Map<String,String> args){
        String topic=Fragment.binding(List.of(TOPIC),args).apply("${topic}");
        var steps=new ArrayList<Step>();var actions=new ArrayList<Action>();var assertions=new ArrayList<Assertion>();
        var groups=new ArrayList<String>();var transactions=new ArrayList<String>();
        for(int i=0;i<4;i++){String g="group-"+topic+"-"+i,t="txn-"+topic+"-"+i;groups.add(g);transactions.add(t);steps.add(new Step.PlaceGroupCoordinator(g,i%2));steps.add(new Step.PlaceTransactionCoordinator(t,i%2));}
        steps.add(new Step.StartWorkload());actions.add(new Open("probe"));
        at(actions,steps,"before",groups,transactions);
        int first=actions.size()+1;var groupKeys=groups.stream().map(g->new CoordinatorKey(g,0)).toList();
        actions.add(new LookupCoordinator("probe",CoordinatorKind.GROUP,4,groupKeys,false,10000));at(actions,steps,"groups",groups,transactions);
        int second=actions.size()+1;var txnKeys=transactions.stream().map(t->new CoordinatorKey(t,0)).toList();
        actions.add(new LookupCoordinator("probe",CoordinatorKind.TRANSACTION,4,txnKeys,false,10000));at(actions,steps,"after",groups,transactions);
        assertions.add(new CoordinatorLookupOracle("probe",ActionRef.legacy(first),"before","groups",CoordinatorKind.GROUP,4,groupKeys,Optional.empty()));
        assertions.add(new CoordinatorLookupOracle("probe",ActionRef.legacy(second),"groups","after",CoordinatorKind.TRANSACTION,4,txnKeys,Optional.empty()));
        for(int i=0;i<4;i++){assertions.add(new CoordinatorPlacementOracle(groups.get(i),i%2,"before","after"));assertions.add(new TransactionPlacementOracle(transactions.get(i),i%2,"before","after"));}
        actions.add(new Close("probe"));steps.add(new Step.AwaitWorkload());
        var scenario=new Scenario(id,new ClusterSpecification(2,List.of(new TopicSpec(topic,1)),KafkaTarget.of(3,7)),Set.of(),steps,assertions,Duration.ofMinutes(3));
        String desc="Two unsplit FindCoordinator v4 requests on a retained bootstrap connection name four alternating group and four alternating transaction keys. Each key returns its actual independently witnessed coordinator and validated advertised endpoint in request order.";
        return new Catalogue.Entry(id,"1",desc,scenario,List.of(TOPIC),Map.of("topic",topic),topic,"",List.of(),List.of(desc),false,Optional.empty(),Optional.of(PlanBuilder.legacy(topic,List.of(Actor.wire("probe")),actions)));
    }
    private static void at(List<Action> a,List<Step> s,String name,List<String> groups,List<String> txns){a.add(new Checkpoint(name));s.add(new Step.AwaitWorkloadCheckpoint(name));s.add(new Step.Witness(name,new StateRequest(new StateQuery.Topology(Set.of(),Set.copyOf(groups),Set.copyOf(txns)),ConsistencyGuarantee.AT_LEAST_FRONTIER),Step.WitnessTiming.WHEN_REACHED));s.add(new Step.ResumeWorkload(name));}
}
