// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
/** The sent correlations and observed answers are distinct client observations. */
final class MetadataPipelineReports {
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation observed){
        var receipts=new HashMap<Integer,RemoteProto.ActorMetadataPipelineObservation>();for(var r:observed.getMetadataPipelinesList())if(receipts.put(r.getActionOrdinal(),r)!=null)throw invalid("duplicate pipeline receipt");
        List<Integer> pending=List.of();
        for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(!a.hasMetadataPipeline() || !a.getMetadataPipeline().getActor().equals(observed.getActor()))continue;var p=a.getMetadataPipeline();var r=receipts.remove(i+1);if(r==null)throw invalid("missing pipeline receipt");
            switch(p.getMode()){
                case METADATA_PIPELINE_MODE_SEND -> {if(!pending.isEmpty() || r.hasQuiet() || r.getResponsesCount()!=0 || r.getSentCorrelationsCount()!=p.getTopicsCount() || r.getSentCorrelationsList().stream().anyMatch(c->c<=0) || new HashSet<>(r.getSentCorrelationsList()).size()!=p.getTopicsCount())throw invalid("invalid pipeline send observation");pending=r.getSentCorrelationsList();}
                case METADATA_PIPELINE_MODE_QUIET -> {if(pending.isEmpty() || !r.hasQuiet() || !r.getQuiet() || r.getResponsesCount()!=0 || r.getSentCorrelationsCount()!=0)throw invalid("invalid pipeline quiet observation");}
                case METADATA_PIPELINE_MODE_DRAIN -> {if(pending.size()!=p.getTopicsCount() || r.hasQuiet() || r.getSentCorrelationsCount()!=0 || r.getResponsesCount()!=pending.size())throw invalid("invalid pipeline drain observation");for(int j=0;j<pending.size();j++)if(r.getResponses(j).getCorrelation()!=pending.get(j) || !r.getResponses(j).getTopic().equals(p.getTopics(j)))throw invalid("pipeline correlation or body mismatch");pending=List.of();}
                default -> throw invalid("unknown pipeline mode");
            }
        }
        if(!receipts.isEmpty() || !pending.isEmpty())throw invalid("unexpected receipt or unfinished pipeline");
    }
    private static RuntimeException invalid(String msg){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,msg);}
}
