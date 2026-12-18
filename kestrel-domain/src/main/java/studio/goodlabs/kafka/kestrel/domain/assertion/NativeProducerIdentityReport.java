// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.*;

/** Action-indexed native client claims. These are not broker witnesses. */
public record NativeProducerIdentityReport(List<Observation> observations) implements WorkloadObservations {
    public record Observation(String actor,ActionId action,long producerId,int producerEpoch) {
        public Observation {
            Objects.requireNonNull(actor);
            if(actor.isBlank() || producerId<0 || producerEpoch<0 || producerEpoch>Short.MAX_VALUE)
                throw new IllegalArgumentException("invalid native producer identity observation");
        }
    }
    public NativeProducerIdentityReport {
        observations=List.copyOf(observations);
        var ordinals=new HashSet<ActionId>();
        if(observations.stream().anyMatch(o->!ordinals.add(o.action()))) throw new IllegalArgumentException("duplicate native producer identity action");
    }
    public Observation require(String actor,ActionRef action) {
        return observations.stream().filter(o->o.actor().equals(actor) && o.action().equals(action.id())).findFirst()
                .orElseThrow(()->new AssertionEvidenceException("missing native producer identity for "+actor+" action "+action));
    }
}
