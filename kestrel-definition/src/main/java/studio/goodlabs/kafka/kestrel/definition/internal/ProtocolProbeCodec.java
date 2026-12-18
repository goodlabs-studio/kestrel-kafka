// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import com.google.protobuf.ByteString;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/** The wire form of the protocol probe pair a plan states (and of the unknown tag it carries), shared by the host and the definition encoder. */
public final class ProtocolProbeCodec {
    private ProtocolProbeCodec() {}
    public static RemoteProto.ProtocolBodyTag encodeTag(UnknownBodyTag t){return RemoteProto.ProtocolBodyTag.newBuilder().setId((int)t.id()).setPayload(ByteString.copyFrom(t.payload())).build();}
    public static UnknownBodyTag decodeTag(RemoteProto.ProtocolBodyTag t){if(!t.hasId())throw new IllegalArgumentException("exact tag ID required");return new UnknownBodyTag(Integer.toUnsignedLong(t.getId()),t.getPayload().toByteArray());}
    public static RemoteProto.ActorProtocolProbePair encode(studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolProbeOracle.Expectation a){return RemoteProto.ActorProtocolProbePair.newBuilder().setActor(a.actor()).setApi(a.api()).setVersion(a.version()).setRoute(RemoteProto.ProbeRoute.valueOf("PROBE_ROUTE_"+a.route().name())).setPlainTopic(a.plainTopic()).setTaggedTopic(a.taggedTopic()).setTag(encodeTag(a.tag())).setTimeoutMillis(a.timeoutMillis()).build();}
    public static RemoteProto.ActorProtocolProbePair encode(ProtocolProbePair a){return RemoteProto.ActorProtocolProbePair.newBuilder().setActor(a.actor()).setApi(a.api()).setVersion(a.version()).setRoute(RemoteProto.ProbeRoute.valueOf("PROBE_ROUTE_"+a.route().name())).setPlainTopic(a.plainTopic()).setTaggedTopic(a.taggedTopic()).setTag(encodeTag(a.tag())).setTimeoutMillis(a.timeoutMillis()).build();}
    public static ProtocolProbePair decode(RemoteProto.ActorProtocolProbePair a){if(!a.hasApi()||!a.hasVersion()||!a.hasTag())throw new IllegalArgumentException("exact API and version required");return new ProtocolProbePair(a.getActor(),a.getApi(),a.getVersion(),ProbeRoute.valueOf(a.getRoute().name().replace("PROBE_ROUTE_","")),a.getPlainTopic(),a.getTaggedTopic(),decodeTag(a.getTag()),a.getTimeoutMillis());}
}
