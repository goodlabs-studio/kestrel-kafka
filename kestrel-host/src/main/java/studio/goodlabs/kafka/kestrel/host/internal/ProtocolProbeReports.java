// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.ActionRefs;
import java.util.*;
import com.google.protobuf.ByteString;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport;
import static studio.goodlabs.kafka.kestrel.definition.internal.ProtocolProbeCodec.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

final class ProtocolProbeReports {
    static final String FEATURE="scenario.protocol-probe-pair.v1";
    /** The wire form of one leg the executor actually observed; {@link #leg} is its inverse. */
    static RemoteProto.ProtocolProbeLeg encodeLeg(ProtocolProbeReport.Leg l){
        var w=RemoteProto.ProtocolProbeLeg.newBuilder().setApi(l.api()).setVersion(l.version()).setTopic(l.topic()).setTopicId(l.topicId())
            .setProducerId(l.producerId()).setProducerEpoch(l.producerEpoch()).setBroker(l.broker()).setEndpoint(l.endpoint()).setRequestDigest(l.requestDigest())
            .addAllCommitCodes(l.commitCodes()).addAllEnrolCodes(l.enrolCodes()).addAllResponseCodes(l.responseCodes());
        l.tag().ifPresent(t->w.setTag(encodeTag(t)));
        return w.build();
    }
    static RemoteProto.ActorProtocolProbeReceipt encodeReceipt(ProtocolProbeReport.Receipt r,ActionRefs.Form form){
        return RemoteProto.ActorProtocolProbeReceipt.newBuilder().setAction(ActionRefs.encode(r.action(),form)).setPlain(encodeLeg(r.plain())).setTagged(encodeLeg(r.tagged())).build();
    }
    static ProtocolProbeReport.Leg leg(RemoteProto.ProtocolProbeLeg r){if(!r.hasApi()||!r.hasVersion()||!r.hasProducerId()||!r.hasProducerEpoch()||!r.hasBroker())throw new IllegalArgumentException("incomplete protocol leg");return new ProtocolProbeReport.Leg(r.getApi(),r.getVersion(),r.getTopic(),r.getTopicId(),r.getProducerId(),r.getProducerEpoch(),r.getBroker(),r.getEndpoint(),r.hasTag()?Optional.of(decodeTag(r.getTag())):Optional.empty(),r.getRequestDigest(),r.getCommitCodesList(),r.getEnrolCodesList(),r.getResponseCodesList());}
    static ProtocolProbeReport.Receipt receipt(String actor,RemoteProto.ActorProtocolProbeReceipt r){if(!r.hasPlain()||!r.hasTagged())throw new IllegalArgumentException("both protocol legs required");return new ProtocolProbeReport.Receipt(actor,ActionRefs.idOf(r.getAction()),leg(r.getPlain()),leg(r.getTagged()));}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation owner){
        try {
        Map<studio.goodlabs.kafka.kestrel.domain.identity.ActionId,ProtocolProbePair> expected=new HashMap<>();for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasProtocolProbePair()&&a.getProtocolProbePair().getActor().equals(owner.getActor()))expected.put(ReportActions.planId(plan,i),decode(a.getProtocolProbePair()));}
        for(var r:owner.getProtocolProbeReceiptsList()){var a=expected.remove(ActionRefs.idOf(r.getAction()));if(a==null)throw new IllegalArgumentException("wrong, foreign or duplicate protocol pair");studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract.validateProbe(a,receipt(owner.getActor(),r));}
        if(!expected.isEmpty())throw new IllegalArgumentException("missing protocol pair receipt");
        } catch(IllegalArgumentException bad){throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,"invalid exact protocol pair receipt");}
    }
    static Optional<ProtocolProbeReport> domain(RemoteProto.ActorCompletionReport r){var receipts=new ArrayList<ProtocolProbeReport.Receipt>();for(var a:r.getActorsList())for(var x:a.getProtocolProbeReceiptsList())receipts.add(receipt(a.getActor(),x));return receipts.isEmpty()?Optional.empty():Optional.of(new ProtocolProbeReport(receipts));}
}
