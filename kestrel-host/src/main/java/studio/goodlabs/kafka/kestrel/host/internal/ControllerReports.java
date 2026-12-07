// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControllerExchangeReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
final class ControllerReports {
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation actor){
        var receipts=new HashMap<Integer,RemoteProto.ActorControllerObservation>();for(var r:actor.getControllerExchangesList())if(receipts.put(r.getActionOrdinal(),r)!=null)throw invalid("duplicate controller receipt");
        for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(!a.hasControllerExchange()||!a.getControllerExchange().getActor().equals(actor.getActor()))continue;var x=a.getControllerExchange();var r=receipts.remove(i+1);
            if(r==null||!r.hasBroker()||!x.hasBroker())throw invalid("missing controller receipt");
            try { studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract.validateController(x.getActor(),x.getCreate(),x.getBroker(),x.getTopicPrefix(),x.getAttempts(),new ControllerExchangeReport.Receipt(actor.getActor(),r.getActionOrdinal(),r.getBroker(),r.getCreatedTopic(),r.getAttempts())); }
            catch(IllegalArgumentException bad){throw invalid("controller creation receipt differs");}
        }if(!receipts.isEmpty())throw invalid("unexpected controller receipt");
    }
    static Optional<ControllerExchangeReport> domain(RemoteProto.ActorCompletionReport report){var out=new ArrayList<ControllerExchangeReport.Receipt>();for(var a:report.getActorsList())for(var r:a.getControllerExchangesList())out.add(new ControllerExchangeReport.Receipt(a.getActor(),r.getActionOrdinal(),r.getBroker(),r.getCreatedTopic(),r.getAttempts()));return out.isEmpty()?Optional.empty():Optional.of(new ControllerExchangeReport(out));}
    private static RuntimeException invalid(String msg){return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,msg);}
}
