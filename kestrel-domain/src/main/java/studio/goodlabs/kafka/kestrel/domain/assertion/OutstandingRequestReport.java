// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
/** Actual application receipts, not proof of backend state or request attribution. */
public record OutstandingRequestReport(List<Member> members,List<Raw> raw) implements WorkloadObservations {
    public record Member(String actor,int ordinal,String member,OptionalInt generation,int error,String joinedMember,OptionalInt joinedGeneration) {
        public Member {Objects.requireNonNull(generation);Objects.requireNonNull(joinedGeneration);if(actor.isBlank() || ordinal<1 || ordinal>256 || member.isBlank() || generation.orElse(0)<0 || error<0 || error>Short.MAX_VALUE || joinedMember.isEmpty()==joinedGeneration.isPresent() || joinedGeneration.orElse(0)<0 || !joinedMember.isEmpty() && (error!=0 || !joinedMember.equals(member)))throw new IllegalArgumentException("invalid member exchange receipt");}
    }
    public record Raw(String actor,int ordinal,OptionalInt responseError,boolean peerClosed,int before,int observed,int after,int elapsedMillis) {
        public Raw {Objects.requireNonNull(responseError);if(actor.isBlank() || ordinal<1 || ordinal>256 || responseError.isPresent()==peerClosed || responseError.orElse(1)<=0 || responseError.orElse(0)>Short.MAX_VALUE || before<0 || observed<before || after<observed || elapsedMillis<0 || peerClosed && observed==before || !peerClosed && after!=before)throw new IllegalArgumentException("invalid raw request receipt");}
    }
    public OutstandingRequestReport {members=List.copyOf(members);raw=List.copyOf(raw);var ordinals=new HashSet<Integer>();if(members.isEmpty() && raw.isEmpty() || members.stream().anyMatch(m->!ordinals.add(m.ordinal())) || raw.stream().anyMatch(r->!ordinals.add(r.ordinal())))throw new IllegalArgumentException("missing or duplicate outstanding request receipt");}
    public Member member(String actor,int ordinal){return members.stream().filter(r->r.actor().equals(actor)&&r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing member receipt"));}
    public Raw raw(String actor,int ordinal){return raw.stream().filter(r->r.actor().equals(actor)&&r.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing raw receipt"));}
}
