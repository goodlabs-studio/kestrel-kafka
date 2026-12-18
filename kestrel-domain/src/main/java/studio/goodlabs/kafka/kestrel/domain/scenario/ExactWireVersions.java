// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import static studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.*;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement.ApiVersions;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * The protocol versions a typed plan exchanges on the wire (#525, S20; algebra F6). An exact-wire action states the API version it
 * sends; it does not state which versions exist. Whether the target supports that version is the target's to say, so the plan implies
 * one requirement per distinct (API, version) it exchanges, and the negotiation of the run judges each against the profile the
 * target presents, before anything is provisioned where the profile is stated and when the session starts otherwise. A version the
 * target does not support ends the run {@code Inapplicable} or {@code Unsupported}; it is never replaced by another version.
 *
 * <p>The requirements are derived from the plan and never authored, so they are not part of a definition's identity.
 */
public final class ExactWireVersions {
    private ExactWireVersions() {}

    /** The requirements the plan implies, in the order its actions first state them, each once. */
    public static List<ApiVersions> of(ActorWorkload plan) {
        Set<ApiVersions> implied = new LinkedHashSet<>();
        for (Action action : plan.operations()) {
            requirement(action, implied);
        }
        return List.copyOf(implied);
    }

    private static void add(Set<ApiVersions> into, KafkaApiKey api, int version) {
        into.add(new ApiVersions(api, ApiVersionRange.exactly(version)));
    }

    private static void requirement(Action action, Set<ApiVersions> into) {
        if (action instanceof WireProduce a) add(into, KnownKafkaIds.PRODUCE, a.version());
        else if (action instanceof WireBatchProduce a) add(into, KnownKafkaIds.PRODUCE, a.version());
        else if (action instanceof WireAcksProduce a) add(into, KnownKafkaIds.PRODUCE, a.version());
        else if (action instanceof WireListOffset a) add(into, KnownKafkaIds.LIST_OFFSETS, a.version());
        else if (action instanceof WirePartitionRead a) {
            add(into, a.operation() == PartitionReadOperation.FETCH ? KnownKafkaIds.FETCH : KnownKafkaIds.LIST_OFFSETS, a.version());
        } else if (action instanceof WireMetadata a) add(into, KnownKafkaIds.METADATA, a.version());
        else if (action instanceof WireInitProducerId a) add(into, KnownKafkaIds.INIT_PRODUCER_ID, a.version());
        else if (action instanceof LookupCoordinator a) add(into, KnownKafkaIds.FIND_COORDINATOR, a.version());
        // The exchanges whose version is fixed by the shape of their request (the constructor ties the version to its fields) still send that version, and the target is
        // asked about it like any other: an action that pins a version is not an action that may skip the question.
        else if (action instanceof WireThrottleProbe a) {
            add(into, switch (a.api()) { case PRODUCE -> KnownKafkaIds.PRODUCE; case FETCH -> KnownKafkaIds.FETCH; case METADATA -> KnownKafkaIds.METADATA; }, a.version());
        } else if (action instanceof TopicAdmin a && a.version().isPresent()) {
            // only the exact route sends a stated version; the native route is the client library's own
            add(into, switch (a.kind()) {
                case CREATE -> KnownKafkaIds.CREATE_TOPICS;
                case DELETE -> KnownKafkaIds.DELETE_TOPICS;
                case EXPAND -> KnownKafkaIds.CREATE_PARTITIONS;
                case SET_CONFIG -> KnownKafkaIds.INCREMENTAL_ALTER_CONFIGS;
                case DESCRIBE_CONFIG -> KnownKafkaIds.DESCRIBE_CONFIGS;
            }, a.version().getAsInt());
        } else if (action instanceof TransactionExchange a) {
            switch (a.operation()) {
                case DISCOVER -> add(into, KnownKafkaIds.FIND_COORDINATOR, 3);
                case INIT -> add(into, KnownKafkaIds.INIT_PRODUCER_ID, a.version().orElse(3));
                case ENROL -> add(into, KnownKafkaIds.ADD_PARTITIONS_TO_TXN, 3);
                case PRODUCE -> add(into, KnownKafkaIds.PRODUCE, 7);
                case END -> add(into, KnownKafkaIds.END_TXN, a.version().orElse(3));
            }
        }
        // ProtocolProbePair is deliberately not derived: it probes a version the target may not support, and its rejection is the behaviour under test.
    }
}
