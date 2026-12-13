// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

import java.util.*;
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
    /** The shape of the errors a poll reports: bounded, attributed to codes and never blank. Which errors the experiment permits is the definition's statement of the poll. */
    private static boolean errorsShaped(List<String> errors,List<Integer> codes){return errors.size()<=4096 && errors.size()==codes.size() && errors.stream().noneMatch(String::isBlank);}
    private static <T extends Receipt> T take(Map<ActionId,Receipt> receipts,ActionId ordinal,String actor,Class<T> type){
        var value=receipts.remove(ordinal);require(type.isInstance(value) && actor.equals(value.actor()),"missing or foreign native consumer receipt "+ordinal);return type.cast(value);
    }
    public static void validate(Map<ActionId,Action> actions,Optional<NativeConsumerReport> report){validate(actions,report,true);}
    /**
     * As {@link #validate(Map,Optional)}; with {@code complete} false the actions are only a prefix of a plan whose receipts are admitted one action at a time
     * (polls, commits and offset lookups), so a poll window still open and the terminal errors of the whole run are not yet judged.
     */
    public static void validate(Map<ActionId,Action> actions,Optional<NativeConsumerReport> report,boolean complete){
        var remaining=new HashMap<ActionId,Receipt>();var ordered=report.map(NativeConsumerReport::receipts).orElse(List.of());for(var r:ordered)remaining.put(r.action(),r);
        // These wire lists were ordered, unlike independent per-action receipts. Preserve that guarantee per actor.
        for(var type:List.of(Commit.class,Window.class,Errors.class)){
            var prior=new HashMap<String,Integer>();var position=new HashMap<ActionId,Integer>();for(var id:actions.keySet())position.put(id,position.size());for(var r:ordered)if(type.isInstance(r)){var at=position.get(r.action());require(at!=null && at>prior.getOrDefault(r.actor(),-1),"out-of-order native receipt");prior.put(r.actor(),at);}
        }
        var priorPolls=new HashMap<String,List<NativeConsumerReport.Record>>();var starts=new HashMap<String,Map.Entry<ActionId,StartPollWindow>>();var previousErrors=new HashMap<String,List<NativeConsumerReport.Error>>();
        for(var entry:new LinkedHashMap<>(actions).entrySet()){
            var i=entry.getKey();var action=entry.getValue();
            if(action instanceof PollRecords a){var r=take(remaining,i,a.actor(),Poll.class);require(r.records().size()<=4096 && errorsShaped(r.errors(),r.kafkaCodes()) && (a.tolerateErrors() || r.errors().isEmpty()),"native poll receipt is oversized, misattributes its errors or reports errors of a poll that did not record them");priorPolls.computeIfAbsent(a.actor(),x->new ArrayList<>()).addAll(r.records());}
            else if(action instanceof PollNative a){var r=take(remaining,i,a.actor(),Poll.class);require(r.records().size()<=4096 && errorsShaped(r.errors(),r.kafkaCodes()) && (a.tolerateErrors() || r.errors().isEmpty()),"native poll receipt is oversized, misattributes its errors or reports errors of a poll that did not record them");priorPolls.computeIfAbsent(a.actor(),x->new ArrayList<>()).addAll(r.records());}
            else if(action instanceof PollTopicRecords a){var r=take(remaining,i,a.actor(),TopicPoll.class);require(r.records().size()<=4096 && r.errors().size()<=4096 && r.errors().stream().noneMatch(String::isBlank) && (a.tolerateErrors() || r.errors().isEmpty()),"topic poll receipt is oversized or reports errors of a poll that did not record them");}
            else if(action instanceof CommitConsumed a)take(remaining,i,a.actor(),Commit.class);
            else if(action instanceof CommitRecord a){var r=take(remaining,i,a.actor(),SelectedCommit.class);require(r.partition()==a.partition() && r.offset()==a.offset() && priorPolls.getOrDefault(a.actor(),List.of()).stream().anyMatch(x->x.partition()==r.partition() && x.offset()==r.offset()),"selected commit lacks preceding consumed record evidence");}
            else if(action instanceof NativeListOffset a){var r=take(remaining,i,a.actor(),ListOffset.class);require(r.partition()==a.partition(),"native ListOffsets differs");}
            else if(action instanceof StartPollWindow a)require(starts.putIfAbsent(a.actor(),Map.entry(i,a))==null,"overlapping poll windows");
            else if(action instanceof JoinPollWindow a){var start=starts.remove(a.actor());var r=take(remaining,i,a.actor(),Window.class);require(start!=null && r.start().equals(start.getKey()) && r.elapsedMillis()>=start.getValue().durationMillis() && r.elapsedMillis()<=start.getValue().durationMillis()+120000L && r.polls()>0,"incomplete native polling window");}
            else if(action instanceof AwaitDirectFetch a){var r=take(remaining,i,a.actor(),FetchStart.class);require(r.written() && r.pollCalls()>0,"invalid first Fetch readiness");}
            else if(action instanceof ResetAbandonablePoll a){var r=take(remaining,i,a.actor(),Reset.class);require(r.socketsReset()>0 && r.pollPending() && r.joined(),"invalid reset poll receipt");}
            else if(action instanceof AwaitDiscovery a){var r=take(remaining,i,a.actor(),Discovery.class);require(r.metadataReads()>0 && r.pendingProduce().isPresent()==a.requirePendingProduce() && (!a.requirePendingProduce() || r.pendingProduce().orElseThrow()),"invalid native discovery receipt");}
            else if(action instanceof CheckConsumerErrors a){var r=take(remaining,i,a.actor(),Errors.class);var previous=previousErrors.getOrDefault(a.actor(),List.of());require(r.errors().size()<=4096 && r.errors().size()>=previous.size() && r.errors().subList(0,previous.size()).equals(previous),"invalid consumer error receipt sequence");previousErrors.put(a.actor(),r.errors());}
        }
        require(remaining.isEmpty() && (!complete || starts.isEmpty()),"foreign native receipt or unfinished poll window");
        if(complete)for(var e:previousErrors.entrySet()){var terminal=report.orElseThrow().terminalErrors().get(e.getKey());require(terminal!=null && terminal.size()>=e.getValue().size() && terminal.subList(0,e.getValue().size()).equals(e.getValue().stream().map(NativeConsumerReport.Error::message).toList()),"consumer error receipt contradicts terminal observation");}
    }
}
