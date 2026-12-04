// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import java.util.*;

/** Action-indexed native client claims. These are not broker witnesses. */
public record NativeProducerIdentityReport(List<Observation> observations) implements WorkloadObservations {
    public record Observation(String actor,int actionOrdinal,long producerId,int producerEpoch) {
        public Observation {
            Objects.requireNonNull(actor);
            if(actor.isBlank() || actionOrdinal<1 || actionOrdinal>256 || producerId<0 || producerEpoch<0 || producerEpoch>Short.MAX_VALUE)
                throw new IllegalArgumentException("invalid native producer identity observation");
        }
    }
    public NativeProducerIdentityReport {
        observations=List.copyOf(observations);
        var ordinals=new HashSet<Integer>();
        if(observations.stream().anyMatch(o->!ordinals.add(o.actionOrdinal()))) throw new IllegalArgumentException("duplicate native producer identity action");
    }
    public Observation require(String actor,int ordinal) {
        return observations.stream().filter(o->o.actor().equals(actor) && o.actionOrdinal()==ordinal).findFirst()
                .orElseThrow(()->new AssertionEvidenceException("missing native producer identity for "+actor+" action "+ordinal));
    }
}
