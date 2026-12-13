// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.CoordinatorKind;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * Reading what witnesses and the trace show, shared by the oracles and the state invariants: the frontier of a witness, the coordinator a topology
 * witness places for a group or a transactional id, the requests of an API in a window and the one answer of a request. Every method fails closed
 * with {@link AssertionEvidenceException} on evidence that does not say what is asked. Internal to the assertion package.
 */
final class WitnessReading {
    private WitnessReading() {}

    static boolean names(ScenarioEvent.RequestObserved r,String group) {
        if(r.api().value()==10) {
            var keys=r.details().coordinatorKeys().orElseThrow(()->new AssertionEvidenceException("unreported coordinator keys"));
            if(keys.completeKeys().isEmpty() || r.version()>0 && keys.keyType().isEmpty()) throw new AssertionEvidenceException("incomplete coordinator keys");
            return keys.keyType().orElse(0)==0 && keys.completeKeys().orElseThrow().contains(group);
        }
        if(r.api().value()==9 || r.api().value()==13) {
            var groups=r.details().groups().orElseThrow(()->new AssertionEvidenceException("unreported group keys"));
            if(groups.completeGroups().isEmpty()) throw new AssertionEvidenceException("incomplete group keys");
            return groups.names(group);
        }
        return r.groupMember().orElseThrow(()->new AssertionEvidenceException("unreported group member")).groupId().equals(group);
    }
    static long frontier(Evidence e,String name) { return e.witness(name).frontier().orElseThrow(()->new AssertionEvidenceException("missing frontier "+name)); }
    static int coordinator(Evidence e,String witness,String group) {
        if(!(e.witness(witness).answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t)) throw new AssertionEvidenceException("missing topology "+witness);
        var matches=t.coordinators().stream().filter(c->c.group().equals(group)).toList();
        if(matches.size()!=1 || matches.get(0).coordinator()<0) throw new AssertionEvidenceException("missing group coordinator "+group);
        return matches.get(0).coordinator();
    }
    static List<ScenarioEvent.RequestObserved> requests(Evidence e,String before,String after,int api) {
        long lo=frontier(e,before),hi=frontier(e,after);
        if(lo>hi || hi>e.trace().size())throw new AssertionEvidenceException("invalid coordinator evidence frontier");
        return e.trace().stream().filter(x->x instanceof ScenarioEvent.RequestObserved r && r.api().value()==api && r.sequence()>lo && r.sequence()<=hi).map(ScenarioEvent.RequestObserved.class::cast).toList();
    }
    static ScenarioEvent.ResponseWritten answer(Evidence e,ScenarioEvent.RequestObserved r) {
        var answers=e.trace().stream().filter(x->x instanceof ScenarioEvent.ResponseWritten a && a.requestId().equals(r.requestId())).map(ScenarioEvent.ResponseWritten.class::cast).toList();
        if(r.responseAttributionUnknown() || answers.size()!=1 || answers.get(0).sequence()<=r.sequence())throw new AssertionEvidenceException("missing or ambiguous coordinator response");
        return answers.get(0);
    }
    static int top(ScenarioEvent.ResponseWritten a) {
        var errors=a.errors().orElseThrow(()->new AssertionEvidenceException("missing coordinator response errors"));
        if(!errors.completeEntities().orElseThrow(()->new AssertionEvidenceException("truncated coordinator response")).isEmpty())throw new AssertionEvidenceException("unexpected coordinator response entities");
        return errors.topLevel().orElseThrow(()->new AssertionEvidenceException("missing coordinator response code")).value();
    }
    static StateValue.TopologyValue topology(Evidence e,String name) {
        if(!(e.witness(name).answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t))throw new AssertionEvidenceException("missing topology "+name);
        return t;
    }
    static int coordinator(Evidence e,String witness,CoordinatorKind kind,String key){
        if(kind==CoordinatorKind.TRANSACTION)return transactionCoordinator(e,witness,key);
        if(!(e.witness(witness).query() instanceof StateQuery.Topology q) || !q.groups().contains(key))throw new AssertionEvidenceException("wrong group topology witness");
        int node=coordinator(e,witness,key);
        if(!topology(e,witness).brokers().contains(node))throw new AssertionEvidenceException("coordinator outside broker directory");
        return node;
    }
    static int transactionCoordinator(Evidence e,String witness,String key) {
        var s=e.witness(witness);
        if(!(s.query() instanceof StateQuery.Topology q) || !q.transactionalIds().contains(key) || !(s.answer() instanceof StateAnswer.Present p) || !(p.value() instanceof StateValue.TopologyValue t)) throw new AssertionEvidenceException("missing transaction coordinator witness "+witness);
        var matches=t.transactionCoordinators().stream().filter(c->c.transactionalId().equals(key)).toList();
        if(matches.size()!=1 || !t.brokers().contains(matches.get(0).coordinator())) throw new AssertionEvidenceException("unknown or absent transaction coordinator "+key);
        return matches.get(0).coordinator();
    }
}
