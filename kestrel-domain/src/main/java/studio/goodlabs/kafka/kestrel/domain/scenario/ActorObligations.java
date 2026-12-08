// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

/**
 * What a typed actor plan actually demands of whoever executes it. This is a property of the declared plan, derived from the
 * roles of its actors; it says nothing about which implementation exists, and a structurally admissible plan is not an
 * executable one. A native operation means the specified client's own behavior (retries, asynchronous callbacks, group
 * membership, transactions); an exact-wire operation means the stated request fields and protocol behavior. The two are never
 * substituted for one another to make an experiment run.
 */
public final class ActorObligations {
    private ActorObligations() {}

    public enum Kind {
        /** A real client library's behavior is under test (producer, consumer, group or transactional client). */
        NATIVE_CLIENT,
        /** Specific protocol requests with stated fields are sent and their responses read exactly. */
        EXACT_WIRE,
        /** The implementation under test, supplied by the consumer, performs the workload. */
        CONSUMER_OWNED,
        /** The plan has no client operation: only coordination, so any executor can satisfy it. */
        EXECUTION_INDEPENDENT
    }

    /** The obligations of the plan; one plan may carry several (a mixed plan). Never empty. */
    public static Set<Kind> of(ActorWorkload plan) {
        var kinds = EnumSet.noneOf(Kind.class);
        for (var actor : plan.actors()) kinds.add(of(actor.role()));
        if (kinds.isEmpty()) kinds.add(Kind.EXECUTION_INDEPENDENT);
        return Collections.unmodifiableSet(kinds);
    }

    public static Kind of(ActorWorkload.Role role) {
        return switch (role) {
            case PRODUCER, CONSUMER, TRANSACTIONAL_PRODUCER, IDEMPOTENT_PRODUCER, GROUP_TRANSACTION, DIRECT_CONSUMER,
                    SUBSCRIBED_CONSUMER, MANUAL_GROUP_CONSUMER -> Kind.NATIVE_CLIENT;
            case WIRE, CLASSIC_GROUP_WIRE, CLASSIC_TRANSACTION_WIRE -> Kind.EXACT_WIRE;
            case EXTERNAL_NATIVE -> Kind.CONSUMER_OWNED;
        };
    }

    /** More than one of the client-facing obligations. */
    public static boolean mixed(Set<Kind> kinds) {
        return kinds.stream().filter(kind -> kind != Kind.EXECUTION_INDEPENDENT).count() > 1;
    }
}
