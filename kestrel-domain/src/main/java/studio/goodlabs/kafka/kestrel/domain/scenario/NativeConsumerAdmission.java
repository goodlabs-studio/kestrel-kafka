// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
import java.util.stream.Collectors;
import studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import static studio.goodlabs.kafka.kestrel.domain.assertion.NativeConsumerReport.*;

/** Shared action-indexed admission of native consumer receipts. No client claim is an independent witness. */
public final class NativeConsumerAdmission {
    private NativeConsumerAdmission() {}
    private static void require(boolean ok,String msg){if(!ok)throw new IllegalArgumentException(msg);}
    public static boolean supports(Action a) {
        return a instanceof PollRecords || a instanceof PollNative || a instanceof CommitConsumed || a instanceof CommitRecord
                || a instanceof NativeListOffset || a instanceof StartPollWindow || a instanceof JoinPollWindow
                || a instanceof AwaitDirectFetch || a instanceof ResetAbandonablePoll || a instanceof AwaitDiscovery
                || a instanceof PollTopicRecords || a instanceof CheckConsumerErrors || a instanceof OpenDirectConsumer
                || a instanceof OpenAbandonablePoll || a instanceof OpenDiscovery || a instanceof OpenSubscription || a instanceof SetFetchPaused;
    }
    public static boolean allowedErrors(PollErrors policy,List<String> errors,List<Integer> codes){
        return errors.size()<=4096 && errors.size()==codes.size() && errors.stream().noneMatch(String::isBlank) && switch(policy){
            case STRICT -> errors.isEmpty();
            case DATA_LOSS_ONLY -> codes.stream().allMatch(c->c==-2);
            case ANY -> codes.stream().allMatch(c->c==-2 || c==-1 || c>0 && c<=Short.MAX_VALUE);
        };
    }
    private static void exact(PollRecords a,Poll r){
        if(a.expectedError()!=0){require(r.records().isEmpty() && !r.errors().isEmpty() && r.kafkaCodes().size()==r.errors().size() && r.kafkaCodes().stream().allMatch(c->c==a.expectedError()),"native poll error differs");return;}
        require(allowedErrors(a.errorPolicy(),r.errors(),r.kafkaCodes()) && (a.allowTrailing() || r.records().size()==a.records().size()),"native poll count or error differs");
        var want=a.records().stream().map(x->new NativeConsumerReport.Record(x.partition(),x.offset(),x.value())).collect(Collectors.groupingBy(NativeConsumerReport.Record::partition));
        var got=r.records().stream().collect(Collectors.groupingBy(NativeConsumerReport.Record::partition));
        require(want.keySet().equals(got.keySet()),"poll partition set differs");
        for(var e:want.entrySet()){
            var expected=e.getValue();var actual=got.get(e.getKey());
            if(a.positionsOnly() || a.unorderedValues()){
                require(actual.size()==expected.size(),"poll position count differs");
                for(int j=0;j<actual.size();j++)require(actual.get(j).offset()==expected.get(j).offset(),"poll position differs");
                if(a.unorderedValues())require(new HashSet<>(expected.stream().map(NativeConsumerReport.Record::value).toList()).equals(new HashSet<>(actual.stream().map(NativeConsumerReport.Record::value).toList())),"unordered poll value set differs");
            }else if(a.allowTrailing()){
                require(actual.size()>=expected.size() && actual.subList(0,expected.size()).equals(expected),"prefix poll record differs");
                for(int j=1;j<actual.size();j++)require(actual.get(j).offset()>actual.get(j-1).offset(),"prefix poll offsets are not increasing");
            }else require(actual.equals(expected),"native poll record or per-partition order differs");
        }
    }
    private static Map<TopicPartition,List<TopicRecord>> group(List<TopicRecord> records){return records.stream().collect(Collectors.groupingBy(r->new TopicPartition(r.topic(),r.partition())));}
    private static void topic(PollTopicRecords a,TopicPoll r){
        var want=a.records().stream().map(x->new TopicRecord(x.topic(),x.partition(),x.offset(),x.value())).toList();
        require(r.records().size()==want.size() && r.errors().size()<=4096 && r.errors().stream().noneMatch(String::isBlank) && (a.tolerateErrors() || r.errors().isEmpty())
                && group(want).equals(group(r.records())),"topic poll differs from declared exact delivery");
    }
    private static <T extends Receipt> T take(Map<ActionId,Receipt> receipts,ActionId ordinal,String actor,Class<T> type){
        var value=receipts.remove(ordinal);require(type.isInstance(value) && actor.equals(value.actor()),"missing or foreign native consumer receipt "+ordinal);return type.cast(value);
    }
    public static void validate(Map<ActionId,Action> actions,Optional<NativeConsumerReport> report){
        var remaining=new HashMap<ActionId,Receipt>();var ordered=report.map(NativeConsumerReport::receipts).orElse(List.of());for(var r:ordered)remaining.put(r.action(),r);
        // These wire lists were ordered, unlike independent per-action receipts. Preserve that guarantee per actor.
        for(var type:List.of(Commit.class,Window.class,Errors.class)){
            var prior=new HashMap<String,Integer>();var position=new HashMap<ActionId,Integer>();for(var id:actions.keySet())position.put(id,position.size());for(var r:ordered)if(type.isInstance(r)){var at=position.get(r.action());require(at!=null && at>prior.getOrDefault(r.actor(),-1),"out-of-order native receipt");prior.put(r.actor(),at);}
        }
        var priorPolls=new HashMap<String,List<NativeConsumerReport.Record>>();var starts=new HashMap<String,Map.Entry<ActionId,StartPollWindow>>();var previousErrors=new HashMap<String,List<NativeConsumerReport.Error>>();
        for(var entry:new LinkedHashMap<>(actions).entrySet()){
            var i=entry.getKey();var action=entry.getValue();
            if(action instanceof PollRecords a){var r=take(remaining,i,a.actor(),Poll.class);require(r.records().size()<=4096,"poll record bound");exact(a,r);priorPolls.computeIfAbsent(a.actor(),x->new ArrayList<>()).addAll(r.records());}
            else if(action instanceof PollNative a){var r=take(remaining,i,a.actor(),Poll.class);require(r.records().size()<=4096 && (a.tolerateErrors() || r.errors().isEmpty()) && switch(a.mode()){case ONE_CALL->true;case EMPTY_CALL->r.records().isEmpty();case NONEMPTY->!r.records().isEmpty();case CONTAINS_VALUE->r.records().stream().anyMatch(x->x.value().equals(a.value()));},"native poll did not meet expectation");priorPolls.computeIfAbsent(a.actor(),x->new ArrayList<>()).addAll(r.records());}
            else if(action instanceof PollTopicRecords a)topic(a,take(remaining,i,a.actor(),TopicPoll.class));
            else if(action instanceof CommitConsumed a)take(remaining,i,a.actor(),Commit.class);
            else if(action instanceof CommitRecord a){var r=take(remaining,i,a.actor(),SelectedCommit.class);require(r.partition()==a.partition() && r.offset()==a.offset() && priorPolls.getOrDefault(a.actor(),List.of()).stream().anyMatch(x->x.partition()==r.partition() && x.offset()==r.offset()),"selected commit lacks preceding consumed record evidence");}
            else if(action instanceof NativeListOffset a){var r=take(remaining,i,a.actor(),ListOffset.class);require(r.partition()==a.partition() && r.offset()==a.expectedOffset(),"native ListOffsets differs");}
            else if(action instanceof StartPollWindow a)require(starts.putIfAbsent(a.actor(),Map.entry(i,a))==null,"overlapping poll windows");
            else if(action instanceof JoinPollWindow a){var start=starts.remove(a.actor());var r=take(remaining,i,a.actor(),Window.class);require(start!=null && r.start().equals(start.getKey()) && r.elapsedMillis()>=start.getValue().durationMillis() && r.elapsedMillis()<=start.getValue().durationMillis()+120000L && r.polls()>0,"incomplete native polling window");}
            else if(action instanceof AwaitDirectFetch a){var r=take(remaining,i,a.actor(),FetchStart.class);require(r.written() && r.pollCalls()>0,"invalid first Fetch readiness");}
            else if(action instanceof ResetAbandonablePoll a){var r=take(remaining,i,a.actor(),Reset.class);require(r.socketsReset()>0 && r.pollPending() && r.joined(),"invalid reset poll receipt");}
            else if(action instanceof AwaitDiscovery a){var r=take(remaining,i,a.actor(),Discovery.class);require(r.metadataReads()>0 && r.pendingProduce().isPresent()==a.requirePendingProduce() && (!a.requirePendingProduce() || r.pendingProduce().orElseThrow()),"invalid native discovery receipt");}
            else if(action instanceof CheckConsumerErrors a){var r=take(remaining,i,a.actor(),Errors.class);var previous=previousErrors.getOrDefault(a.actor(),List.of());require(r.errors().size()<=4096 && r.errors().size()>=previous.size() && r.errors().subList(0,previous.size()).equals(previous),"invalid consumer error receipt sequence");require(a.expectedError().isPresent()?r.errors().stream().anyMatch(e->e.kafkaCode().orElse(-1)==a.expectedError().getAsInt() && (!a.nonRetriable() || !e.retriable().orElseThrow())):r.errors().isEmpty(),"consumer error expectation not met");previousErrors.put(a.actor(),r.errors());}
        }
        require(remaining.isEmpty() && starts.isEmpty(),"foreign native receipt or unfinished poll window");
        for(var e:previousErrors.entrySet()){var terminal=report.orElseThrow().terminalErrors().get(e.getKey());require(terminal!=null && terminal.size()>=e.getValue().size() && terminal.subList(0,e.getValue().size()).equals(e.getValue().stream().map(NativeConsumerReport.Error::message).toList()),"consumer error receipt contradicts terminal observation");}
    }
}
