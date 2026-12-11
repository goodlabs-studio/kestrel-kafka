// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.assertion;

import studio.goodlabs.kafka.kestrel.domain.identity.ActionRef;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/**
 * What a typed actor plan's client actually received in answer to each exact-wire request it declares, one receipt per
 * action action (#455): the Kafka error code(s) of the response it read and, where the response carries one the plan
 * expects, the offset. Client-reported application evidence, never a belief that an expectation held and never a copy
 * of the expectation. {@link ActorWireOracle} judges it.
 */
public record ActorWireReport(List<Response> responses) implements WorkloadObservations {

    /** Which declared action the receipt answers. */
    public enum Kind { PRODUCE, LIST_OFFSET, PARTITION_READ, GROUP, TRANSACTION, ROUTING }

    /**
     * The response read for the action at {@code action}: one error code per response in request order (two for
     * {@link Kind#ROUTING}, the group and the transaction lookup; one otherwise) and the offset when the response
     * answered one.
     */
    public record Response(ActionId action, Kind kind, List<Integer> errors, OptionalLong offset) {
        public Response {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(offset, "offset");
            errors = List.copyOf(errors);
            if (errors.isEmpty() || errors.size() > 2 || errors.stream().anyMatch(e -> e < Short.MIN_VALUE || e > Short.MAX_VALUE)
                    || offset.isPresent() && offset.getAsLong() < 0) {
                throw new IllegalArgumentException("invalid wire response receipt");
            }
        }
    }

    public ActorWireReport {
        responses = List.copyOf(responses);
        if (responses.isEmpty()) {
            throw new IllegalArgumentException("a wire report holds at least one response");
        }
        Set<ActionId> ordinals = new HashSet<>();
        for (Response response : responses) {
            if (!ordinals.add(response.action())) {
                throw new IllegalArgumentException("the response of action " + response.action() + " is reported twice");
            }
        }
    }

    Optional<Response> find(ActionRef action) {
        return responses.stream().filter(r -> r.action().equals(action.id())).findFirst();
    }
}
