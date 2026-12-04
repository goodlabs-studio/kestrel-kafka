// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.List;
import java.util.Optional;

/** Positive evidence only: no assertion about the absence of a session on a live prefix. */
public final class FetchSessionEvidence {
    private FetchSessionEvidence() {}
    public static boolean incremental(ScenarioEvent.RequestObserved r) {
        return r.api().value()==1 && r.version()>=7 && r.fetchSession().filter(s->s.sessionId()!=0 && s.sessionEpoch()>0).isPresent();
    }
    public static boolean initial(ScenarioEvent.RequestObserved r) {
        return r.api().value()==1 && r.version()>=7 && r.fetchSession().filter(s->s.sessionId()==0 && s.sessionEpoch()==0).isPresent();
    }
    /** A full Fetch (epoch 0, v7+) that opens a replacement session. A client rebuilding after a session error may still name the lost session id; the original
     * rebuild proof accepted any epoch-0 Fetch on the leader, and a client closing a session (epoch -1) or joining one (epoch above 0) is not that. */
    public static boolean fullFetch(ScenarioEvent.RequestObserved r) {
        return r.api().value()==1 && r.version()>=7 && r.fetchSession().filter(s->s.sessionEpoch()==0).isPresent();
    }
    public static Optional<ScenarioEvent.RequestObserved> incrementalOn(List<ScenarioEvent> events,int broker,long afterSequence) {
        return incrementalOn(events,broker,afterSequence,1);
    }
    public static Optional<ScenarioEvent.RequestObserved> incrementalOn(List<ScenarioEvent> events,int broker,long afterSequence,int minimumConnections) {
        if(minimumConnections<1)throw new IllegalArgumentException("minimum connections must be positive");
        var seen=new java.util.HashSet<ConnectionId>();
        for(var event:events)if(event instanceof ScenarioEvent.RequestObserved r && r.sequence()>afterSequence && r.broker()==broker && incremental(r)){
            if(minimumConnections==1)return Optional.of(r);
            if(!r.responseAttributionUnknown() && r.connection().isPresent() && seen.add(r.connection().orElseThrow()) && seen.size()>=minimumConnections)return Optional.of(r);
        }
        return Optional.empty();
    }
}
