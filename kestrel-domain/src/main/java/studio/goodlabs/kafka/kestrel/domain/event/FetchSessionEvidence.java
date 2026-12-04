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
    public static Optional<ScenarioEvent.RequestObserved> incrementalOn(List<ScenarioEvent> events,int broker,long afterSequence) {
        return events.stream().filter(ScenarioEvent.RequestObserved.class::isInstance).map(ScenarioEvent.RequestObserved.class::cast)
                .filter(r->r.sequence()>afterSequence && r.broker()==broker && incremental(r)).findFirst();
    }
}
