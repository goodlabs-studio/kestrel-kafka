// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;
/** Actual client Metadata claims, not independent backend topology. */
public record LeaderEpochReport(List<Capture> captures, List<Query> queries) implements WorkloadObservations {
    /** {@code topic} is the name of the topic the client asked: the receipt names it, so a capture of another topic is never read as this one's. */
    public record Capture(String actor,ActionId action,String topic,int partition,int broker,int epoch,String topicId){public Capture {if(actor.isBlank() || topic==null || topic.isBlank() || partition<0 || broker<0 || epoch<0 || !topicId.matches("[0-9a-f]{32}") || topicId.equals("00000000000000000000000000000000"))throw new IllegalArgumentException("invalid leader epoch capture");}}
    public record Result(int error, int epoch, long endOffset) {}
    public record Query(String actor, ActionId action, int currentEpoch, int requestedEpoch, Result selected, Result direct) {
        public Query { Objects.requireNonNull(selected); Objects.requireNonNull(direct);
            if(actor.isBlank() || currentEpoch<0 || requestedEpoch<0)throw new IllegalArgumentException("invalid epoch query"); }
    }
    public LeaderEpochReport {
        captures=List.copyOf(captures); queries=List.copyOf(queries);
        var ordinals=new HashSet<ActionId>();
        if(captures.isEmpty() && queries.isEmpty() || captures.stream().anyMatch(c->!ordinals.add(c.action())) || queries.stream().anyMatch(q->!ordinals.add(q.action())))throw new IllegalArgumentException("invalid epoch report");
    }
    public Capture capture(String actor,ActionRef action){return captures.stream().filter(x->x.actor().equals(actor) && x.action().equals(action.id())).findFirst().orElseThrow(()->new AssertionEvidenceException("missing epoch capture"));}
}
