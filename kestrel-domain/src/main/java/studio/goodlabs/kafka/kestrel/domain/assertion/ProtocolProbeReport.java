// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProtocolProbePair;

/** Client observations from actual exact-version exchanges; not backend state or forwarding evidence. */
public record ProtocolProbeReport(List<Receipt> receipts) implements WorkloadObservations {
    public record Leg(int api,int version,String topic,String topicId,long producerId,int producerEpoch,int broker,String endpoint,
                      Optional<UnknownBodyTag> tag,String requestDigest,List<Integer> commitCodes,List<Integer> enrolCodes,List<Integer> responseCodes) {
        public Leg {
            Objects.requireNonNull(tag);
            if(api<0 || api>Short.MAX_VALUE || version<0 || version>Short.MAX_VALUE || topic==null || topic.isBlank() || topicId==null || !topicId.matches("[0-9a-f]{32}") || topicId.equals("0".repeat(32)) || producerId<0 || producerEpoch<0 || producerEpoch>Short.MAX_VALUE || broker< -1 || endpoint==null || endpoint.isBlank() || endpoint.length()>512 || requestDigest==null || !requestDigest.matches("[0-9a-f]{64}"))throw new IllegalArgumentException("invalid exact probe leg");
            commitCodes=checked(commitCodes); enrolCodes=checked(enrolCodes); responseCodes=checked(responseCodes);
        }
        private static List<Integer> checked(List<Integer> codes){codes=List.copyOf(codes);if(codes.isEmpty()||codes.size()>64||codes.stream().anyMatch(c->c<Short.MIN_VALUE||c>Short.MAX_VALUE))throw new IllegalArgumentException("missing or invalid protocol outcome");return codes;}
    }
    public record Receipt(String actor,int ordinal,Leg plain,Leg tagged) {
        public Receipt {Objects.requireNonNull(plain);Objects.requireNonNull(tagged);if(actor==null||actor.isBlank()||ordinal<1||ordinal>256)throw new IllegalArgumentException("invalid probe pair receipt");}
        public boolean matches(ProtocolProbePair a){return actor.equals(a.actor())&&plain.api()==a.api()&&tagged.api()==a.api()&&plain.version()==a.version()&&tagged.version()==a.version()&&plain.topic().equals(a.plainTopic())&&tagged.topic().equals(a.taggedTopic())&&plain.tag().isEmpty()&&tagged.tag().equals(Optional.of(a.tag()))&&((a.route()==studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute.ANY_BROKER||a.route()==studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute.CONNECTION_LOCAL)?plain.broker()==-1&&tagged.broker()==-1:plain.broker()>=0&&tagged.broker()>=0);}
    }
    public ProtocolProbeReport {receipts=List.copyOf(receipts);if(receipts.isEmpty()||receipts.stream().map(Receipt::ordinal).distinct().count()!=receipts.size())throw new IllegalArgumentException("missing or duplicate probe pair receipt");}
    public Receipt receipt(String actor,int ordinal){return receipts.stream().filter(r->r.actor().equals(actor)&&r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing exact protocol probe pair"));}
}
