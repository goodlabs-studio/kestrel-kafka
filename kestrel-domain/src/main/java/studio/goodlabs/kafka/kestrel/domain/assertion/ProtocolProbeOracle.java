// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.UnknownBodyTag;

/** Java owns the metamorphic verdict. A returned Kafka error may be the intended probe outcome; absence of a reply never is. */
public record ProtocolProbeOracle(Expectation exchange,int ordinal) implements EvidenceAssertion {
    /** What the exchange must have been: the scenario-side action reduced to the facts the oracle judges, so the assertion package does not depend on the scenario package. */
    public enum Route { ANY_BROKER, LEADER, GROUP_COORDINATOR, TRANSACTION_COORDINATOR, CONNECTION_LOCAL }
    public record Expectation(String actor,int api,int version,Route route,String plainTopic,String taggedTopic,UnknownBodyTag tag,int timeoutMillis) {
        public boolean brokerless(){return route==Route.ANY_BROKER||route==Route.CONNECTION_LOCAL;}
        public Expectation {Objects.requireNonNull(actor);Objects.requireNonNull(route);Objects.requireNonNull(plainTopic);Objects.requireNonNull(taggedTopic);Objects.requireNonNull(tag);}
    }
    public ProtocolProbeOracle {Objects.requireNonNull(exchange);if(ordinal<1||ordinal>256)throw new IllegalArgumentException("invalid probe ordinal");}
    @Override public String name(){return "unknown body tag preserves API "+exchange.api()+" v"+exchange.version()+" at "+ordinal;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of();}
    @Override public AssertionResult evaluate(Evidence e){
        var r=e.workload(ProtocolProbeReport.class).receipt(exchange.actor(),ordinal);var p=r.plain();var t=r.tagged();
        if(!r.matches(exchange)||p.topicId().equals(t.topicId())||p.producerId()==t.producerId()||p.producerEpoch()!=t.producerEpoch()||p.requestDigest().equals(t.requestDigest()))return AssertionResult.fail(name(),"wrong or non-independent probe legs: "+r);
        if(!p.commitCodes().equals(t.commitCodes())||!p.enrolCodes().equals(t.enrolCodes()))return AssertionResult.fail(name(),"non-comparable setup outcomes: "+r);
        return p.responseCodes().equals(t.responseCodes())?AssertionResult.pass(name()):AssertionResult.fail(name(),"tag changed the ordered Kafka error outcomes: "+r);
    }
}
