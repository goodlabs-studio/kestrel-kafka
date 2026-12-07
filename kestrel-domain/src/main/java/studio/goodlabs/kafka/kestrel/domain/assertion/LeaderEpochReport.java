// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;
import java.util.*;
/** Actual client Metadata claims, not independent backend topology. */
public record LeaderEpochReport(List<Capture> captures, List<Query> queries) implements WorkloadObservations {
    public record Capture(String actor,int ordinal,int partition,int broker,int epoch,String topicId){public Capture {if(actor.isBlank() || ordinal<1 || ordinal>256 || partition<0 || broker<0 || epoch<0 || !topicId.matches("[0-9a-f]{32}") || topicId.equals("00000000000000000000000000000000"))throw new IllegalArgumentException("invalid leader epoch capture");}}
    public record Result(int error, int epoch, long endOffset) {}
    public record Query(String actor, int ordinal, int currentEpoch, int requestedEpoch, Result selected, Result direct) {
        public Query { Objects.requireNonNull(selected); Objects.requireNonNull(direct);
            if(actor.isBlank() || ordinal<1 || ordinal>256 || currentEpoch<0 || requestedEpoch<0)throw new IllegalArgumentException("invalid epoch query"); }
    }
    public LeaderEpochReport {
        captures=List.copyOf(captures); queries=List.copyOf(queries);
        var ordinals=new HashSet<Integer>();
        if(captures.isEmpty() || captures.stream().anyMatch(c->!ordinals.add(c.ordinal())) || queries.stream().anyMatch(q->!ordinals.add(q.ordinal())))throw new IllegalArgumentException("invalid epoch report");
    }
    public Capture capture(String actor,int ordinal){return captures.stream().filter(x->x.actor().equals(actor) && x.ordinal()==ordinal).findFirst().orElseThrow(()->new AssertionEvidenceException("missing epoch capture"));}
}
