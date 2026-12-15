// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.function.Function;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorRoute;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

/** Shared admission of action-indexed native observations. No transport types, no backend inference.
 * The map is in plan order and keyed by action id; callers never rebuild a filtered family. */
public final class ActorReceiptFamilies {
    private ActorReceiptFamilies() {}
    public static Map<ActionId,Action> index(List<PlannedAction> actions) {
        var result=new LinkedHashMap<ActionId,Action>();
        for(var planned:actions) result.put(planned.id(),planned.action());
        return result;
    }
    private static void require(boolean condition,String message) {if(!condition)throw new IllegalArgumentException(message);}
    private static <T> Map<ActionId,T> receipts(List<T> values,Function<T,ActionId> ordinal) {
        var result=new HashMap<ActionId,T>();
        for(var value:values)require(result.putIfAbsent(ordinal.apply(value),value)==null,"duplicate action receipt");
        return result;
    }
    private static <A extends Action,T> void each(Map<ActionId,Action> actions, Class<A> type, List<T> values,
            Function<T,ActionId> ordinal, Function<A,String> expectedActor, Function<T,String> actualActor,
            java.util.function.BiConsumer<A,T> check) {
        var remaining=receipts(values,ordinal);
        for(var entry:new LinkedHashMap<>(actions).entrySet())if(type.isInstance(entry.getValue())) {
            var action=type.cast(entry.getValue());var value=remaining.remove(entry.getKey());
            require(value!=null && expectedActor.apply(action).equals(actualActor.apply(value)),"missing or foreign action receipt "+entry.getKey());
            check.accept(action,value);
        }
        require(remaining.isEmpty(),"unexpected action receipts");
    }
    public static void batchOffsets(Map<ActionId,Action> actions,List<BatchOffsetFetchReport.Receipt> values) {
        each(actions,BatchOffsetFetch.class,values,BatchOffsetFetchReport.Receipt::action,BatchOffsetFetch::actor,BatchOffsetFetchReport.Receipt::actor,
                (a,r)->require(a.groups().equals(r.groups().stream().map(studio.goodlabs.kafka.kestrel.domain.kafka.GroupOffsetResult::group).toList()),"ordered batched OffsetFetch receipt differs"));
    }
    /** Exactly one receipt per partitioned offset request, naming the partitions the request named, in order; what the partitions answered is the oracle's verdict. */
    public static void partitionedOffsets(String primaryTopic,Map<ActionId,Action> actions,List<PartitionedOffsetReport.Receipt> values) {
        var requests=new LinkedHashMap<ActionId,Action>();
        actions.forEach((id,a)->{ if(a instanceof PartitionedOffsetCommit || a instanceof PartitionedOffsetFetch) requests.put(id,a); });
        var seen=new HashSet<ActionId>();
        for(var receipt:values) {
            var action=requests.get(receipt.action());
            require(action!=null && seen.add(receipt.action()),"foreign or duplicate partitioned offset receipt");
            var asked=(action instanceof PartitionedOffsetCommit c?c.topic():((PartitionedOffsetFetch) action).topic()).resolve(primaryTopic);
            require(receipt.topic().equals(asked),"partitioned offset receipt names another topic than the request");
            var checks=action instanceof PartitionedOffsetCommit c?c.partitions():((PartitionedOffsetFetch) action).partitions();
            var actor=action instanceof PartitionedOffsetCommit c?c.actor():((PartitionedOffsetFetch) action).actor();
            require(actor.equals(receipt.actor()) && receipt.results().stream().map(r->r.partition()).toList().equals(checks),
                    "partitioned offset receipt names other partitions than its request");
        }
        require(seen.equals(requests.keySet()),"a partitioned offset request has no receipt");
    }
    public static void offsetDeparture(Map<ActionId,Action> actions,List<OffsetDepartureReport.Receipt> values) {
        var expected=new LinkedHashMap<>(actions);
        expected.values().removeIf(a->a instanceof OffsetRequest o && o.mode()==OffsetMode.START_COMMIT);
        each(expected,OffsetRequest.class,values,OffsetDepartureReport.Receipt::action,OffsetRequest::actor,OffsetDepartureReport.Receipt::actor,(a,r)-> {
            require(a.group().equals(r.group()),"offset receipt group differs");
            boolean valid=switch(a.mode()) {
                case DEPART -> r.error().isEmpty() && r.offset().isEmpty() && r.departedStart().equals(a.start().map(ActionRef::id));
                // what a fetch and a commit were answered is the definition's statement (ActionAnswerOracle), not the request's
                case FETCH -> r.error().isPresent() && r.offset().isPresent() && r.departedStart().isEmpty();
                case COMMIT -> r.error().isPresent() && r.offset().isEmpty() && r.departedStart().isEmpty();
                case START_COMMIT -> false;
            };require(valid,"offset departure receipt differs from exact action");
        });
    }
    public static void overlappingInit(Map<ActionId,Action> actions,List<OverlappingInitReport.Init> inits,List<OverlappingInitReport.Probe> probes) {
        var init=receipts(inits,OverlappingInitReport.Init::action);var probe=receipts(probes,OverlappingInitReport.Probe::action);
        var last=new HashMap<String,OverlappingInitReport.Init>();
        // Within each actor, the reported init receipts must preserve their action order.
        var order=new HashMap<String,Integer>();
        var position=new HashMap<ActionId,Integer>();for(var id:actions.keySet())position.put(id,position.size());
        for(var r:inits){var at=position.get(r.action());require(at!=null && at>order.getOrDefault(r.actor(),-1),"reordered init receipts");order.put(r.actor(),at);}
        for(var entry:new LinkedHashMap<>(actions).entrySet()) {
            var ordinal=entry.getKey();var action=entry.getValue();
            if(action instanceof AwaitTransactionInit a) {
                var r=init.remove(ordinal);require(r!=null && a.actor().equals(r.actor()) && a.start().id().equals(r.start()),"invalid overlapping init receipt");last.put(a.actor(),r);
            } else if(action instanceof ProbeSupersededTransaction a) {
                var r=probe.remove(ordinal);var prior=last.get(a.actor());require(r!=null && a.actor().equals(r.actor()) && prior!=null && (prior.error()==0)==!r.codes().isEmpty(),"retired probe branch disagrees with init");
            }
        }
        require(init.isEmpty() && probe.isEmpty(),"unexpected overlapping init receipt");
    }
    public static void keyed(String primaryTopic,Map<ActionId,Action> actions,List<KeyedBatchReport.Receipt> values) {
        var remaining=receipts(values,KeyedBatchReport.Receipt::action);var produced=new HashMap<ActionId,KeyedBatchReport.Receipt>();
        for(var entry:new LinkedHashMap<>(actions).entrySet()) {
            var ordinal=entry.getKey();var action=entry.getValue();
            if(action instanceof ProduceKeyed a) {
                var actual=remaining.remove(ordinal);require(actual!=null && actual.actor().equals(a.actor()),"missing keyed Produce receipt");require(actual.topic().equals(a.topic().resolve(primaryTopic)),"keyed Produce receipt names another topic than the request");
                var records=actual.records();int n=records.size(),batch=a.batchSize();
                require(n%batch==0 && n<=a.records().size() && (!a.untilPartitions().isEmpty() || n==a.records().size()),"keyed batch length differs");
                var visited=new HashSet<Integer>();
                for(int j=0;j<n;j++) {var r=records.get(j);var e=a.records().get(j);require(r.partition()<a.partitionLimit() && r.key().equals(e.key()) && r.value().equals(e.value()),"keyed record differs");visited.add(r.partition());
                    require(a.untilPartitions().isEmpty() || (j+1)%batch!=0 || j+1==n || !visited.containsAll(a.untilPartitions()),"continued after completing keyed coverage");}
                // whether the destinations the request sent until were reached is the definition's statement (ActionAnswerOracle.KeyedDestinations)
                produced.put(ordinal,actual);
            } else if(action instanceof PollProduced a) {
                var actual=remaining.remove(ordinal);var prior=produced.get(a.produce().id());
                require(actual!=null && prior!=null && actual.actor().equals(a.actor()) && prior.actor().equals(a.producer()) && actual.topic().equals(prior.topic()) && new HashSet<>(actual.records()).equals(new HashSet<>(prior.records())),"consumer keyed delivery differs from prior actual acknowledgements");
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
    public static void coordinator(Map<ActionId,Action> actions,List<CoordinatorDiscoveryReport.Lookup> lookups,List<CoordinatorDiscoveryReport.Init> inits) {
        var byOrdinal=receipts(lookups,CoordinatorDiscoveryReport.Lookup::action);
        each(actions,LookupCoordinator.class,lookups,CoordinatorDiscoveryReport.Lookup::action,LookupCoordinator::actor,CoordinatorDiscoveryReport.Lookup::actor,(a,r)->{
            require(r.kind()==a.kind() && r.version()==a.version() && r.keys().size()==a.keys().size() && (a.retryRetriable() || r.attempts()==1),"invalid coordinator lookup receipt");
            for(int i=0;i<a.keys().size();i++){var got=r.keys().get(i);require(got.key().equals(a.keys().get(i)) && (got.error()!=0 || endpoint(got.endpoint())),"invalid coordinator key receipt");}
        });
        each(actions,InitAtCoordinator.class,inits,CoordinatorDiscoveryReport.Init::action,InitAtCoordinator::actor,CoordinatorDiscoveryReport.Init::actor,(a,r)->{
            require(r.lookup().equals(a.lookup().id()) && r.key().equals(a.key()) && endpoint(r.endpoint()),"invalid coordinator Init receipt");
            var key=successful(byOrdinal.get(r.lookup()),r.actor(),r.key());
            require(a.route()==CoordinatorRoute.ADVERTISED ? r.node()==key.node() && r.endpoint().equals(key.endpoint()) : r.node()!=key.node() && !r.endpoint().equals(key.endpoint()),"Init route contradicts lookup");
        });
    }
    public static void groupBindings(Map<ActionId,Action> actions,Map<String,String> groups,List<CoordinatorDiscoveryReport.Lookup> lookups,List<CoordinatorDiscoveryReport.GroupBinding> bindings) {
        var byOrdinal=receipts(lookups,CoordinatorDiscoveryReport.Lookup::action);
        each(actions,BindGroupCoordinator.class,bindings,CoordinatorDiscoveryReport.GroupBinding::action,BindGroupCoordinator::actor,CoordinatorDiscoveryReport.GroupBinding::actor,(a,r)->{
            require(a.lookupActor().equals(r.lookupActor()) && a.lookup().id().equals(r.lookup()) && r.group().equals(groups.get(a.actor())) && endpoint(r.endpoint()),"invalid group binding receipt");
            var lookup=byOrdinal.get(r.lookup());require(lookup!=null && lookup.kind()==CoordinatorKind.GROUP,"missing bound group lookup");
            var key=successful(lookup,r.lookupActor(),r.group());require(key.node()==r.node() && key.endpoint().equals(r.endpoint()),"group binding differs from lookup endpoint");
        });
    }
    public static void external(Map<ActionId,Action> actions,List<ExternalNativeReport.Receipt> values,List<ApiVersionReport.Probe> probes) {
        var remaining=receipts(values,ExternalNativeReport.Receipt::action);var runtimes=new HashMap<String,String>();
        for(var entry:new LinkedHashMap<>(actions).entrySet()) {
            var action=entry.getValue();String actor;List<String> expected,acks=List.of();
            if(action instanceof ExternalOpen a){actor=a.actor();runtimes.put(actor,a.runtime());expected=List.of();}
            else if(action instanceof ExternalSend a){actor=a.actor();expected=a.values();if(a.requireAcknowledgments())acks=expected;}
            else if(action instanceof ExternalFinish a){actor=a.actor();expected=null;}
            else continue;
            var r=remaining.remove(entry.getKey());require(r!=null && r.actor().equals(actor) && r.completed() && r.runtime().equals(runtimes.get(actor)) && (expected==null || r.values().equals(expected)) && r.acknowledgedValues().equals(acks),"external lifecycle or output receipt contradicts declaration");
        }
        require(remaining.isEmpty(),"unexpected external native receipt");
        each(actions,ProbeApiVersions.class,probes,ApiVersionReport.Probe::action,ProbeApiVersions::actor,ApiVersionReport.Probe::actor,(a,r)->require(new HashSet<>(a.apis()).equals(new HashSet<>(r.ranges().stream().map(ApiVersionReport.Range::api).toList())),"wrong API ranges"));
    }
    public static void leaderEpoch(String primaryTopic,Map<ActionId,Action> actions,List<LeaderEpochReport.Capture> captures,List<LeaderEpochReport.Query> queries) {
        var seen=new HashMap<ActionId,LeaderEpochReport.Capture>();
        // Preserve the old rule that a prior capture must appear before its dependent receipt.
        var byOrdinal=receipts(captures,LeaderEpochReport.Capture::action);
        each(actions,CaptureLeaderEpoch.class,captures,LeaderEpochReport.Capture::action,CaptureLeaderEpoch::actor,LeaderEpochReport.Capture::actor,(a,r)->require(a.partition()==r.partition() && r.topic().equals(a.topic().resolve(primaryTopic)),"unexpected epoch capture, or a capture of another topic than the request addressed"));
        for(var r:captures){var a=(CaptureLeaderEpoch)actions.get(r.action());if(a.prior().isPresent()){var prior=seen.get(a.prior().get().id());require(prior!=null && prior.actor().equals(r.actor()) && prior.topicId().equals(r.topicId()) && (long)prior.epoch()+a.increment()==r.epoch(),"incorrect epoch advance");}seen.put(r.action(),r);}
        each(actions,EpochEndOffset.class,queries,LeaderEpochReport.Query::action,EpochEndOffset::actor,LeaderEpochReport.Query::actor,(a,r)->{
            var current=byOrdinal.get(a.current().id());var requested=byOrdinal.get(a.requested().id());
            require(current!=null && requested!=null && current.actor().equals(r.actor()) && requested.actor().equals(r.actor()) && current.partition()==a.partition() && requested.partition()==a.partition() && current.topicId().equals(requested.topicId()) && current.topic().equals(requested.topic()) && r.currentEpoch()==current.epoch() && r.requestedEpoch()==requested.epoch(),"epoch lookup differs from captured epochs");
        });
    }
    public static void outstanding(Map<ActionId,Action> actions,List<OutstandingRequestReport.Member> members,List<OutstandingRequestReport.Raw> raw) {outstanding(actions,members,raw,true);}
    /**
     * The receipt of a request that is outstanding is known only when its await joins it, so a later action reports it: the await names the start in its
     * receipt. With {@code complete} false the actions are a prefix of the plan, and a start whose await is not yet in it has no receipt yet (a start that is not
     * outstanding is performed where it stands, and reports at once).
     */
    public static void outstanding(Map<ActionId,Action> all,List<OutstandingRequestReport.Member> members,List<OutstandingRequestReport.Raw> raw,boolean complete) {
        var actions=all;
        if(!complete) {
            var awaited=new HashSet<ActionId>();
            for(var a:all.values()) { if(a instanceof AwaitMemberRequest w)awaited.add(w.start().id()); else if(a instanceof AwaitRawProduce w)awaited.add(w.start().id()); }
            actions=new LinkedHashMap<>(all);
            actions.entrySet().removeIf(e->e.getValue() instanceof MemberRequest m && m.outstanding() && !awaited.contains(e.getKey()) || e.getValue() instanceof StartRawProduce && !awaited.contains(e.getKey()));
        }
        each(actions,MemberRequest.class,members,OutstandingRequestReport.Member::action,MemberRequest::actor,OutstandingRequestReport.Member::actor,(a,r)->require(r.generation().isPresent()==(a.operation()==MemberOperation.HEARTBEAT) && r.joinedGeneration().isPresent()==(a.operation()==MemberOperation.JOIN && r.error()==0),"member result differs from declared operation"));
        var awaits=new HashMap<ActionId,AwaitRawProduce>();
        for(var a:actions.values())if(a instanceof AwaitRawProduce w)require(awaits.putIfAbsent(w.start().id(),w)==null,"duplicate native raw await");
        each(actions,StartRawProduce.class,raw,OutstandingRequestReport.Raw::action,StartRawProduce::actor,OutstandingRequestReport.Raw::actor,(a,r)->{
            var w=awaits.remove(r.action());require(w!=null && w.actor().equals(r.actor()) && r.elapsedMillis()<a.timeoutMillis(),"raw result differs from bounded outcome policy");
        });
        require(awaits.isEmpty(),"missing raw request receipt");
    }
    public static void transactionResolution(Map<ActionId,Action> actions,List<TransactionResolutionReport.Resolution> resolutions,List<TransactionResolutionReport.Recovery> recoveries) {transactionResolution(actions,resolutions,recoveries,true);}
    /**
     * A resolution that a settlement completes (a native producer: the abort the settlement may attempt is part of what it observed) is reported by that settlement, and
     * the settling action is a fact of the plan the receipt does not name; a resolution that nothing settles reports where it stands. With {@code complete} false the
     * actions are a prefix of the plan, and a resolution whose settlement is not yet in it has no receipt yet.
     */
    public static void transactionResolution(Map<ActionId,Action> all,List<TransactionResolutionReport.Resolution> resolutions,List<TransactionResolutionReport.Recovery> recoveries,boolean complete) {
        var prior=receipts(resolutions,TransactionResolutionReport.Resolution::action);
        var actions=all;
        if(!complete) {
            var settled=new HashSet<ActionId>();
            for(var a:all.values())if(a instanceof SettleTransaction s)settled.add(s.prior().id());
            actions=new LinkedHashMap<>(all);
            actions.entrySet().removeIf(e->e.getValue() instanceof ResolveTransaction r && r.abortMillis()!=0 && !settled.contains(e.getKey()));
        }
        each(actions,ResolveTransaction.class,resolutions,TransactionResolutionReport.Resolution::action,ResolveTransaction::actor,TransactionResolutionReport.Resolution::actor,(a,r)->{
            boolean nativeProducer=a.abortMillis()!=0;
            require(r.produced()==a.lastRecord().isPresent() && r.abortAttempted()==(nativeProducer && !r.committed()) && (!nativeProducer || !r.commitAttempted() || r.committed() || !r.commitError().isBlank()),"contradictory resolution policy");
        });
        each(actions,RecoverTransaction.class,recoveries,TransactionResolutionReport.Recovery::action,RecoverTransaction::actor,TransactionResolutionReport.Recovery::actor,(a,r)->{
            var p=prior.get(r.prior());require(r.prior().equals(a.prior().id()) && p!=null && a.priorActor().equals(p.actor()) && r.skipped()==p.committed(),"recovery branch disagrees with prior resolution");
            // the record a reprocessing recovery consumed is reported and never compared here: whether it is the request's input is the definition's judgment (ActionAnswerOracle.ProcessedInput),
            // so a validly attributed receipt for another record is Failed; admission refuses only a recovery that reports no observation where one is due, or one where none can exist
            require(r.skipped() || !a.record().isEmpty() ? r.consumed().isEmpty() : r.consumed().isPresent(),"recovery observation does not belong to its branch");
        });
    }
}
