// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.*;
import java.util.function.Function;
import java.util.function.ToIntFunction;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorRoute;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Shared admission of action-indexed native observations. No transport types, no backend inference.
 * The map contains original (one-based) action ordinals; callers never renumber a filtered family. */
public final class ActorReceiptFamilies {
    private ActorReceiptFamilies() {}
    public static Map<Integer,Action> index(List<Action> actions) {
        var result=new TreeMap<Integer,Action>();
        for(int i=0;i<actions.size();i++) result.put(i+1,actions.get(i));
        return result;
    }
    private static void require(boolean condition,String message) {if(!condition)throw new IllegalArgumentException(message);}
    private static <T> Map<Integer,T> receipts(List<T> values,ToIntFunction<T> ordinal) {
        var result=new HashMap<Integer,T>();
        for(var value:values)require(result.putIfAbsent(ordinal.applyAsInt(value),value)==null,"duplicate action receipt");
        return result;
    }
    private static <A extends Action,T> void each(Map<Integer,Action> actions, Class<A> type, List<T> values,
            ToIntFunction<T> ordinal, Function<A,String> expectedActor, Function<T,String> actualActor,
            java.util.function.BiConsumer<A,T> check) {
        var remaining=receipts(values,ordinal);
        for(var entry:new TreeMap<>(actions).entrySet())if(type.isInstance(entry.getValue())) {
            var action=type.cast(entry.getValue());var value=remaining.remove(entry.getKey());
            require(value!=null && expectedActor.apply(action).equals(actualActor.apply(value)),"missing or foreign action receipt "+entry.getKey());
            check.accept(action,value);
        }
        require(remaining.isEmpty(),"unexpected action receipts");
    }
    public static void batchOffsets(Map<Integer,Action> actions,List<BatchOffsetFetchReport.Receipt> values) {
        each(actions,BatchOffsetFetch.class,values,BatchOffsetFetchReport.Receipt::ordinal,BatchOffsetFetch::actor,BatchOffsetFetchReport.Receipt::actor,
                (a,r)->require(a.groups().equals(r.groups()),"ordered batched OffsetFetch receipt differs"));
    }
    public static void offsetDeparture(Map<Integer,Action> actions,List<OffsetDepartureReport.Receipt> values) {
        var expected=new TreeMap<>(actions);
        expected.values().removeIf(a->a instanceof OffsetRequest o && o.mode()==OffsetMode.START_COMMIT);
        each(expected,OffsetRequest.class,values,OffsetDepartureReport.Receipt::ordinal,OffsetRequest::actor,OffsetDepartureReport.Receipt::actor,(a,r)-> {
            require(a.group().equals(r.group()),"offset receipt group differs");
            boolean valid=switch(a.mode()) {
                case DEPART -> r.error().isEmpty() && r.offset().isEmpty() && r.departedStartOrdinal()==a.startOrdinal();
                case FETCH -> r.error().isPresent() && r.offset().equals(a.offset()) && r.departedStartOrdinal()==0
                        && (r.error().getAsInt()==0 || a.offset().orElseThrow()==-1 && r.error().getAsInt()==69);
                case COMMIT -> r.error().orElse(-1)==a.error() && r.offset().isEmpty() && r.departedStartOrdinal()==0;
                case START_COMMIT -> false;
            };require(valid,"offset departure receipt differs from exact action");
        });
    }
    public static void overlappingInit(Map<Integer,Action> actions,List<OverlappingInitReport.Init> inits,List<OverlappingInitReport.Probe> probes) {
        var init=receipts(inits,OverlappingInitReport.Init::ordinal);var probe=receipts(probes,OverlappingInitReport.Probe::ordinal);
        var last=new HashMap<String,OverlappingInitReport.Init>();
        // Within each actor, the reported init receipts must preserve their action order.
        var order=new HashMap<String,Integer>();
        for(var r:inits){require(r.ordinal()>order.getOrDefault(r.actor(),0),"reordered init receipts");order.put(r.actor(),r.ordinal());}
        for(var entry:new TreeMap<>(actions).entrySet()) {
            int ordinal=entry.getKey();var action=entry.getValue();
            if(action instanceof AwaitTransactionInit a) {
                var r=init.remove(ordinal);require(r!=null && a.actor().equals(r.actor()) && a.startOrdinal()==r.startOrdinal() && (!a.requireSuccess() || r.error()==0),"invalid overlapping init receipt");last.put(a.actor(),r);
            } else if(action instanceof ProbeSupersededTransaction a) {
                var r=probe.remove(ordinal);var prior=last.get(a.actor());require(r!=null && a.actor().equals(r.actor()) && prior!=null && (prior.error()==0)==!r.codes().isEmpty(),"retired probe branch disagrees with init");
            }
        }
        require(init.isEmpty() && probe.isEmpty(),"unexpected overlapping init receipt");
    }
    public static void keyed(Map<Integer,Action> actions,List<KeyedBatchReport.Receipt> values) {
        var remaining=receipts(values,KeyedBatchReport.Receipt::ordinal);var produced=new HashMap<Integer,KeyedBatchReport.Receipt>();
        for(var entry:new TreeMap<>(actions).entrySet()) {
            int ordinal=entry.getKey();var action=entry.getValue();
            if(action instanceof ProduceKeyed a) {
                var actual=remaining.remove(ordinal);require(actual!=null && actual.actor().equals(a.actor()),"missing keyed Produce receipt");
                var records=actual.records();int n=records.size(),batch=a.batchSize();
                require(n%batch==0 && n<=a.records().size() && (!a.requiredPartitions().isEmpty() || n==a.records().size()),"keyed batch length differs");
                var visited=new HashSet<Integer>();
                for(int j=0;j<n;j++) {var r=records.get(j);var e=a.records().get(j);require(r.partition()<a.partitionLimit() && r.key().equals(e.key()) && r.value().equals(e.value()),"keyed record differs");visited.add(r.partition());
                    require(a.requiredPartitions().isEmpty() || (j+1)%batch!=0 || j+1==n || !visited.containsAll(a.requiredPartitions()),"continued after completing keyed coverage");}
                require(visited.containsAll(a.requiredPartitions()),"missing required keyed destinations");produced.put(ordinal,actual);
            } else if(action instanceof PollProduced a) {
                var actual=remaining.remove(ordinal);var prior=produced.get(a.produceOrdinal());
                require(actual!=null && prior!=null && actual.actor().equals(a.actor()) && prior.actor().equals(a.producer()) && new HashSet<>(actual.records()).equals(new HashSet<>(prior.records())),"consumer keyed delivery differs from prior actual acknowledgements");
                var positions=new HashMap<Integer,Long>();for(var r:actual.records()){var previous=positions.put(r.partition(),r.offset());require(previous==null || previous<r.offset(),"out-of-order keyed delivery");}
            }
        }
        require(remaining.isEmpty(),"unexpected keyed receipts");
    }
    private static boolean endpoint(String value){return !value.isBlank() && value.length()<=1024 && value.chars().noneMatch(Character::isWhitespace);}
    private static CoordinatorDiscoveryReport.Key successful(CoordinatorDiscoveryReport.Lookup lookup,String actor,String key) {
        require(lookup!=null && lookup.actor().equals(actor),"missing bound lookup");
        return lookup.keys().stream().filter(k->k.key().equals(key) && k.error()==0).findFirst().orElseThrow(()->new IllegalArgumentException("failed or missing bound key"));
    }
    public static void coordinator(Map<Integer,Action> actions,List<CoordinatorDiscoveryReport.Lookup> lookups,List<CoordinatorDiscoveryReport.Init> inits) {
        var byOrdinal=receipts(lookups,CoordinatorDiscoveryReport.Lookup::ordinal);
        each(actions,LookupCoordinator.class,lookups,CoordinatorDiscoveryReport.Lookup::ordinal,LookupCoordinator::actor,CoordinatorDiscoveryReport.Lookup::actor,(a,r)->{
            require(r.kind()==a.kind() && r.version()==a.version() && r.keys().size()==a.keys().size() && (a.retryRetriable() || r.attempts()==1),"invalid coordinator lookup receipt");
            for(int i=0;i<a.keys().size();i++){var want=a.keys().get(i);var got=r.keys().get(i);require(got.key().equals(want.key()) && got.error()==want.expectedError() && (got.error()!=0 || endpoint(got.endpoint())),"invalid coordinator key receipt");}
        });
        each(actions,InitAtCoordinator.class,inits,CoordinatorDiscoveryReport.Init::ordinal,InitAtCoordinator::actor,CoordinatorDiscoveryReport.Init::actor,(a,r)->{
            require(r.error()==a.expectedError() && r.lookupOrdinal()==a.lookupOrdinal() && r.key().equals(a.key()) && endpoint(r.endpoint()),"invalid coordinator Init receipt");
            var key=successful(byOrdinal.get(r.lookupOrdinal()),r.actor(),r.key());
            require(a.route()==CoordinatorRoute.ADVERTISED ? r.node()==key.node() && r.endpoint().equals(key.endpoint()) : r.node()!=key.node() && !r.endpoint().equals(key.endpoint()),"Init route contradicts lookup");
        });
    }
    public static void groupBindings(Map<Integer,Action> actions,Map<String,String> groups,List<CoordinatorDiscoveryReport.Lookup> lookups,List<CoordinatorDiscoveryReport.GroupBinding> bindings) {
        var byOrdinal=receipts(lookups,CoordinatorDiscoveryReport.Lookup::ordinal);
        each(actions,BindGroupCoordinator.class,bindings,CoordinatorDiscoveryReport.GroupBinding::ordinal,BindGroupCoordinator::actor,CoordinatorDiscoveryReport.GroupBinding::actor,(a,r)->{
            require(a.lookupActor().equals(r.lookupActor()) && a.lookupOrdinal()==r.lookupOrdinal() && r.group().equals(groups.get(a.actor())) && endpoint(r.endpoint()),"invalid group binding receipt");
            var lookup=byOrdinal.get(r.lookupOrdinal());require(lookup!=null && lookup.kind()==CoordinatorKind.GROUP,"missing bound group lookup");
            var key=successful(lookup,r.lookupActor(),r.group());require(key.node()==r.node() && key.endpoint().equals(r.endpoint()),"group binding differs from lookup endpoint");
        });
    }
    public static void external(Map<Integer,Action> actions,List<ExternalNativeReport.Receipt> values,List<ApiVersionReport.Probe> probes) {
        var remaining=receipts(values,ExternalNativeReport.Receipt::ordinal);var runtimes=new HashMap<String,String>();
        for(var entry:new TreeMap<>(actions).entrySet()) {
            var action=entry.getValue();String actor;List<String> expected,acks=List.of();
            if(action instanceof ExternalOpen a){actor=a.actor();runtimes.put(actor,a.runtime());expected=List.of();}
            else if(action instanceof ExternalSend a){actor=a.actor();expected=a.values();if(a.requireAcknowledgments())acks=expected;}
            else if(action instanceof ExternalFinish a){actor=a.actor();expected=a.values();}
            else continue;
            var r=remaining.remove(entry.getKey());require(r!=null && r.actor().equals(actor) && r.completed() && r.runtime().equals(runtimes.get(actor)) && r.values().equals(expected) && r.acknowledgedValues().equals(acks),"external lifecycle or output receipt contradicts declaration");
        }
        require(remaining.isEmpty(),"unexpected external native receipt");
        each(actions,ProbeApiVersions.class,probes,ApiVersionReport.Probe::ordinal,ProbeApiVersions::actor,ApiVersionReport.Probe::actor,(a,r)->require(new HashSet<>(a.apis()).equals(new HashSet<>(r.ranges().stream().map(ApiVersionReport.Range::api).toList())),"wrong API ranges"));
    }
    public static void leaderEpoch(Map<Integer,Action> actions,List<LeaderEpochReport.Capture> captures,List<LeaderEpochReport.Query> queries) {
        var seen=new HashMap<Integer,LeaderEpochReport.Capture>();
        // Preserve the old rule that a prior capture must appear before its dependent receipt.
        var byOrdinal=receipts(captures,LeaderEpochReport.Capture::ordinal);
        each(actions,CaptureLeaderEpoch.class,captures,LeaderEpochReport.Capture::ordinal,CaptureLeaderEpoch::actor,LeaderEpochReport.Capture::actor,(a,r)->require(a.partition()==r.partition(),"unexpected epoch capture"));
        for(var r:captures){var a=(CaptureLeaderEpoch)actions.get(r.ordinal());if(a.priorOrdinal()!=0){var prior=seen.get(a.priorOrdinal());require(prior!=null && prior.actor().equals(r.actor()) && prior.topicId().equals(r.topicId()) && (long)prior.epoch()+a.increment()==r.epoch(),"incorrect epoch advance");}seen.put(r.ordinal(),r);}
        each(actions,EpochEndOffset.class,queries,LeaderEpochReport.Query::ordinal,EpochEndOffset::actor,LeaderEpochReport.Query::actor,(a,r)->{
            var current=byOrdinal.get(a.currentOrdinal());var requested=byOrdinal.get(a.requestedOrdinal());
            require(current!=null && requested!=null && current.actor().equals(r.actor()) && requested.actor().equals(r.actor()) && current.partition()==a.partition() && requested.partition()==a.partition() && current.topicId().equals(requested.topicId()) && r.currentEpoch()==current.epoch() && r.requestedEpoch()==requested.epoch() && r.selected().equals(r.direct()) && r.selected().equals(new LeaderEpochReport.Result(0,requested.epoch(),a.expectedEndOffset())),"epoch lookup differs from captured epochs or direct result");
        });
    }
    public static void outstanding(Map<Integer,Action> actions,List<OutstandingRequestReport.Member> members,List<OutstandingRequestReport.Raw> raw) {
        each(actions,MemberRequest.class,members,OutstandingRequestReport.Member::ordinal,MemberRequest::actor,OutstandingRequestReport.Member::actor,(a,r)->require(r.error()==a.expectedError() && r.generation().isPresent()==(a.operation()==MemberOperation.HEARTBEAT) && r.joinedGeneration().isPresent()==(a.operation()==MemberOperation.JOIN && a.expectedError()==0),"member result differs from declared operation"));
        var awaits=new HashMap<Integer,AwaitRawProduce>();
        for(var a:actions.values())if(a instanceof AwaitRawProduce w)require(awaits.putIfAbsent(w.startOrdinal(),w)==null,"duplicate native raw await");
        each(actions,StartRawProduce.class,raw,OutstandingRequestReport.Raw::ordinal,StartRawProduce::actor,OutstandingRequestReport.Raw::actor,(a,r)->{
            var w=awaits.remove(r.ordinal());require(w!=null && w.actor().equals(r.actor()) && r.elapsedMillis()<a.timeoutMillis() && (r.peerClosed() || r.responseError().orElse(-1)==w.responseError()),"raw result differs from bounded outcome policy");
        });
        require(awaits.isEmpty(),"missing raw request receipt");
    }
    public static void transactionResolution(Map<Integer,Action> actions,List<TransactionResolutionReport.Resolution> resolutions,List<TransactionResolutionReport.Recovery> recoveries) {
        var prior=receipts(resolutions,TransactionResolutionReport.Resolution::ordinal);var settlement=new HashMap<Integer,Integer>();
        for(var e:actions.entrySet())if(e.getValue() instanceof SettleTransaction a)require(settlement.putIfAbsent(a.priorOrdinal(),e.getKey())==null,"duplicate settlement");
        each(actions,ResolveTransaction.class,resolutions,TransactionResolutionReport.Resolution::ordinal,ResolveTransaction::actor,TransactionResolutionReport.Resolution::actor,(a,r)->{
            boolean nativeProducer=a.abortMillis()!=0;
            require(r.produced()==a.lastRecord().isPresent() && r.settlementOrdinal()==settlement.getOrDefault(r.ordinal(),0) && nativeProducer==(r.settlementOrdinal()!=0) && r.abortAttempted()==(nativeProducer && !r.committed()) && (!a.requireAbort() || r.abortError().isEmpty()) && (!nativeProducer || !r.commitAttempted() || r.committed() || !r.commitError().isBlank()),"contradictory resolution policy or settlement");
        });
        each(actions,RecoverTransaction.class,recoveries,TransactionResolutionReport.Recovery::ordinal,RecoverTransaction::actor,TransactionResolutionReport.Recovery::actor,(a,r)->{
            var p=prior.get(r.priorOrdinal());require(r.priorOrdinal()==a.priorOrdinal() && p!=null && a.priorActor().equals(p.actor()) && r.skipped()==p.committed(),"recovery branch disagrees with prior resolution");
        });
    }
}
