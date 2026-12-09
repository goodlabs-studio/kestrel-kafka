// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.*;
import com.google.protobuf.ByteString;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeReport;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

final class ProtocolProbeReports {
    static final String FEATURE="scenario.protocol-probe-pair.v1";
    static RemoteProto.ProtocolBodyTag encodeTag(UnknownBodyTag t){return RemoteProto.ProtocolBodyTag.newBuilder().setId((int)t.id()).setPayload(ByteString.copyFrom(t.payload())).build();}
    static UnknownBodyTag decodeTag(RemoteProto.ProtocolBodyTag t){if(!t.hasId())throw new IllegalArgumentException("exact tag ID required");return new UnknownBodyTag(Integer.toUnsignedLong(t.getId()),t.getPayload().toByteArray());}
    static RemoteProto.ActorProtocolProbePair encode(studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle.Expectation a){return RemoteProto.ActorProtocolProbePair.newBuilder().setActor(a.actor()).setApi(a.api()).setVersion(a.version()).setRoute(RemoteProto.ProbeRoute.valueOf("PROBE_ROUTE_"+a.route().name())).setPlainTopic(a.plainTopic()).setTaggedTopic(a.taggedTopic()).setTag(encodeTag(a.tag())).setTimeoutMillis(a.timeoutMillis()).build();}
    static RemoteProto.ActorProtocolProbePair encode(ProtocolProbePair a){return RemoteProto.ActorProtocolProbePair.newBuilder().setActor(a.actor()).setApi(a.api()).setVersion(a.version()).setRoute(RemoteProto.ProbeRoute.valueOf("PROBE_ROUTE_"+a.route().name())).setPlainTopic(a.plainTopic()).setTaggedTopic(a.taggedTopic()).setTag(encodeTag(a.tag())).setTimeoutMillis(a.timeoutMillis()).build();}
    static ProtocolProbePair decode(RemoteProto.ActorProtocolProbePair a){if(!a.hasApi()||!a.hasVersion()||!a.hasTag())throw new IllegalArgumentException("exact API and version required");return new ProtocolProbePair(a.getActor(),a.getApi(),a.getVersion(),ProbeRoute.valueOf(a.getRoute().name().replace("PROBE_ROUTE_","")),a.getPlainTopic(),a.getTaggedTopic(),decodeTag(a.getTag()),a.getTimeoutMillis());}
    /** The wire form of one leg the executor actually observed; {@link #leg} is its inverse. */
    static RemoteProto.ProtocolProbeLeg encodeLeg(ProtocolProbeReport.Leg l){
        var w=RemoteProto.ProtocolProbeLeg.newBuilder().setApi(l.api()).setVersion(l.version()).setTopic(l.topic()).setTopicId(l.topicId())
            .setProducerId(l.producerId()).setProducerEpoch(l.producerEpoch()).setBroker(l.broker()).setEndpoint(l.endpoint()).setRequestDigest(l.requestDigest())
            .addAllCommitCodes(l.commitCodes()).addAllEnrolCodes(l.enrolCodes()).addAllResponseCodes(l.responseCodes());
        l.tag().ifPresent(t->w.setTag(encodeTag(t)));
        return w.build();
    }
    static RemoteProto.ActorProtocolProbeReceipt encodeReceipt(ProtocolProbeReport.Receipt r){
        return RemoteProto.ActorProtocolProbeReceipt.newBuilder().setActionOrdinal(r.ordinal()).setPlain(encodeLeg(r.plain())).setTagged(encodeLeg(r.tagged())).build();
    }
    static ProtocolProbeReport.Leg leg(RemoteProto.ProtocolProbeLeg r){if(!r.hasApi()||!r.hasVersion()||!r.hasProducerId()||!r.hasProducerEpoch()||!r.hasBroker())throw new IllegalArgumentException("incomplete protocol leg");return new ProtocolProbeReport.Leg(r.getApi(),r.getVersion(),r.getTopic(),r.getTopicId(),r.getProducerId(),r.getProducerEpoch(),r.getBroker(),r.getEndpoint(),r.hasTag()?Optional.of(decodeTag(r.getTag())):Optional.empty(),r.getRequestDigest(),r.getCommitCodesList(),r.getEnrolCodesList(),r.getResponseCodesList());}
    static ProtocolProbeReport.Receipt receipt(String actor,RemoteProto.ActorProtocolProbeReceipt r){if(!r.hasPlain()||!r.hasTagged())throw new IllegalArgumentException("both protocol legs required");return new ProtocolProbeReport.Receipt(actor,r.getActionOrdinal(),leg(r.getPlain()),leg(r.getTagged()));}
    static void validate(RemoteProto.ActorWorkload plan,RemoteProto.ActorObservation owner){
        try {
        Map<Integer,ProtocolProbePair> expected=new HashMap<>();for(int i=0;i<plan.getActionsCount();i++){var a=plan.getActions(i);if(a.hasProtocolProbePair()&&a.getProtocolProbePair().getActor().equals(owner.getActor()))expected.put(i+1,decode(a.getProtocolProbePair()));}
        for(var r:owner.getProtocolProbeReceiptsList()){var a=expected.remove(r.getActionOrdinal());if(a==null)throw new IllegalArgumentException("wrong, foreign or duplicate protocol pair");studio.goodlabs.kafka.kestrel.domain.scenario.ActorReportContract.validateProbe(a,receipt(owner.getActor(),r));}
        if(!expected.isEmpty())throw new IllegalArgumentException("missing protocol pair receipt");
        } catch(IllegalArgumentException bad){throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT,"invalid exact protocol pair receipt");}
    }
    static Optional<ProtocolProbeReport> domain(RemoteProto.ActorCompletionReport r){var receipts=new ArrayList<ProtocolProbeReport.Receipt>();for(var a:r.getActorsList())for(var x:a.getProtocolProbeReceiptsList())receipts.add(receipt(a.getActor(),x));return receipts.isEmpty()?Optional.empty():Optional.of(new ProtocolProbeReport(receipts));}
}
