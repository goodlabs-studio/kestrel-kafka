// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class ConsumerErrorReports {
    static void validate(RemoteProto.ActorWorkload workload,RemoteProto.ActorObservation observation){
        var wanted=new LinkedHashMap<Integer,RemoteProto.ActorCheckConsumerErrors>();
        for(int i=0;i<workload.getActionsCount();i++){var a=workload.getActions(i);if(a.hasCheckConsumerErrors() && a.getCheckConsumerErrors().getActor().equals(observation.getActor()))wanted.put(i+1,a.getCheckConsumerErrors());}
        List<RemoteProto.ActorConsumerError> previous=List.of();int ordinal=0;
        for(var r:observation.getConsumerErrorsList()){
            var a=wanted.remove(r.getActionOrdinal());var errors=r.getErrorsList();
            if(a==null || r.getActionOrdinal()<=ordinal || errors.size()>4096 || errors.size()<previous.size() || !errors.subList(0,previous.size()).equals(previous))throw invalid("invalid consumer error receipt sequence");
            for(var e:errors)if(e.getMessage().isBlank() || e.hasKafkaCode()!=e.hasRetriable() || e.hasKafkaCode() && (e.getKafkaCode()<1 || e.getKafkaCode()>Short.MAX_VALUE))throw invalid("invalid consumer error observation");
            if(a.hasExpectedError()?errors.stream().noneMatch(e->e.hasKafkaCode() && e.getKafkaCode()==a.getExpectedError() && (!a.getNonRetriable() || !e.getRetriable())):!errors.isEmpty())throw invalid("consumer error expectation not met");
            previous=errors;ordinal=r.getActionOrdinal();
        }
        if(!wanted.isEmpty())throw invalid("missing consumer error receipt");
        if(observation.getErrorsCount()<previous.size())throw invalid("consumer errors missing from terminal observation");
        for(int i=0;i<previous.size();i++)if(!observation.getErrors(i).equals(previous.get(i).getMessage()))throw invalid("consumer error receipt contradicts terminal observation");
    }
    private static RuntimeException invalid(String message){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,message);}
}
