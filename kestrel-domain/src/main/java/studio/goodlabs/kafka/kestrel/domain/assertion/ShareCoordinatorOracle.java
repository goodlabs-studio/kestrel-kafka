// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import java.util.*;
import studio.goodlabs.kafka.kestrel.domain.capability.*;
import studio.goodlabs.kafka.kestrel.domain.event.*;
import studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey;
import studio.goodlabs.kafka.kestrel.domain.state.*;
/** Separate actual client endpoint observations from independent placement and unchanged wire-key evidence. */
public record ShareCoordinatorOracle(String actor,ActionRef action,ShareCoordinatorKey key,String before,String after) implements EvidenceAssertion, ActionReferences {
    @Override public List<ActionRef> references(){return List.of(action);}
    public ShareCoordinatorOracle{Objects.requireNonNull(key);if(actor.isBlank()||before.isBlank()||after.isBlank()||before.equals(after))throw new IllegalArgumentException("invalid share coordinator evidence");}
    @Override public String name(){return "share and group coordinator isolation "+key;}
    @Override public boolean requiresWorkload(){return true;}
    @Override public List<WitnessRequirement> witnesses(){return List.of(before,after).stream().map(n->new WitnessRequirement(n,"topology",ConsistencyGuarantee.AT_LEAST_FRONTIER)).toList();}
    @Override public Set<CapabilityRequirement> requires(){var caps=new HashSet<>(EvidenceAssertion.super.requires());for(var c:List.of(ObservationCapabilities.REQUEST_OBSERVED,ObservationCapabilities.COORDINATOR_KEYS,ObservationCapabilities.REQUEST_CONNECTION,ObservationCapabilities.RESPONSE_CONNECTION,ObservationCapabilities.RESPONSE_WRITTEN,ObservationCapabilities.RESPONSE_ERRORS,new CapabilityId("state.field.topology.share-coordinator")))caps.add(new CapabilityRequirement(c));return Set.copyOf(caps);}
    private SharePlacement placement(Evidence e,String name){try{return SharePlacement.from(key,e.witness(name));}catch(IllegalArgumentException invalid){throw new AssertionEvidenceException(invalid.getMessage());}}
    @Override public AssertionResult evaluate(Evidence e){var a=placement(e,before);var b=placement(e,after);var report=e.workload(ShareCoordinatorReport.class).receipt(actor,action);
        if(!report.key().equals(key)||!a.equals(b)||a.share()==a.group()||!report.topicId().equals(a.topicId())||report.share().node()!=a.share()||report.group().node()!=a.group())return fail("client result differs from independent stable placement");
        var requests=CoordinatorLookupOracle.requests(e,before,after,10);if(requests.size()!=2)return fail("expected one exact share and one exact group request");
        var r=requests.get(0);var s=requests.get(1);if(r.connection().isEmpty()||!r.connection().equals(s.connection())||r.broker()!=s.broker())return fail("lookup must retain one bootstrap connection");
        var first=check(e,r,6,2,key.wireKey(a.topicId()));var second=check(e,s,4,0,key.group());if(first.sequence()>=s.sequence()||second.sequence()>GroupTrafficOracle.frontier(e,after))return fail("lookup response order differs");return AssertionResult.pass(name());}
    private ScenarioEvent.ResponseWritten check(Evidence e,ScenarioEvent.RequestObserved r,int version,int type,String wireKey){var keys=r.details().coordinatorKeys().orElseThrow(()->new AssertionEvidenceException("missing coordinator keys"));if(r.version()!=version||keys.keyType().orElse(-1)!=type||!keys.completeKeys().orElseThrow(()->new AssertionEvidenceException("truncated coordinator keys")).equals(List.of(wireKey)))throw new AssertionEvidenceException("coordinator wire key, namespace or version differs");var a=CoordinatorLookupOracle.answer(e,r);if(!a.connection().equals(r.connection()))throw new AssertionEvidenceException("wrong response connection");var errors=a.errors().orElseThrow(()->new AssertionEvidenceException("missing response errors"));var entities=errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated answer"));if(errors.topLevel().isPresent()||entities.size()!=1||!entities.get(0).entity().equals(new ResponseErrors.Entity.CoordinatorKey(wireKey))||entities.get(0).group().isPresent()||entities.get(0).error().value()!=0)throw new AssertionEvidenceException("wrong coordinator response");return a;}
    private AssertionResult fail(String detail){return AssertionResult.fail(name(),detail);}
}
