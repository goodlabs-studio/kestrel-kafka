// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.compatibility;

import studio.goodlabs.kafka.kestrel.application.port.out.CompatibilityRegistry;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureStatus;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KnownCompatibilityIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import java.util.Map;

/**
 * An in-process registry holding a deliberately small set of facts, each with its source. It
 * is not a release database: a fact is added only when a scenario needs it, and what it does not
 * state is left out, so it is unknown.
 *
 * <p><b>Facts</b> (all from documentation, not yet confirmed against a real broker; the
 * conformance matrix, #26, is where they are):
 *
 * <ul>
 *   <li>{@code consumer-group.protocol} (KIP-848). Source: KIP-848 and the Apache Kafka 4.0
 *       documentation. The protocol first shipped as early access in 3.7, so earlier releases do
 *       not have it. In the 3.x early-access releases the server side needed broker configuration
 *       that this registry has not verified, so it is unknown there. From 4.0 the server side is
 *       enabled by default, governed by the {@code group.version} feature, and only the
 *       <em>client's</em> choice stays explicit. A broker setting that could change that is not
 *       interpreted here (its meaning is unverified), so a target that sets one is unknown.
 * </ul>
 */
public final class VerifiedCompatibilityRegistry implements CompatibilityRegistry {

    private static final KafkaRelease FIRST_CONSUMER_PROTOCOL = new KafkaRelease(3, 7);
    private static final KafkaRelease CONSUMER_PROTOCOL_DEFAULT_ON = new KafkaRelease(4, 0);

    /** The broker setting that selects consumer group rebalance protocols. Named only to detect that a target touches it. */
    private static final String REBALANCE_PROTOCOLS_SETTING = "group.coordinator.rebalance.protocols";

    @Override
    public CompatibilityProfile declaredProfile(KafkaTarget target) {
        KafkaRelease release = target.release();
        return new CompatibilityProfile(
                release,
                Map.of(),
                Map.of(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL, consumerGroupProtocol(target)));
    }

    private static FeatureStatus consumerGroupProtocol(KafkaTarget target) {
        KafkaRelease release = target.release();
        if (release.compareTo(FIRST_CONSUMER_PROTOCOL) < 0) {
            return FeatureStatus.absent("KIP-848 first shipped in Kafka " + FIRST_CONSUMER_PROTOCOL);
        }
        if (release.compareTo(CONSUMER_PROTOCOL_DEFAULT_ON) < 0) {
            return FeatureStatus.unknown("KIP-848 is early access in Kafka " + release
                    + " and its activation depends on broker configuration that the registry has not verified");
        }
        if (target.brokerSettings().containsKey(REBALANCE_PROTOCOLS_SETTING)) {
            return FeatureStatus.unknown("the target sets " + REBALANCE_PROTOCOLS_SETTING
                    + ", whose effect the registry has not verified");
        }
        return FeatureStatus.enabled("KIP-848 server side is enabled by default from Kafka " + CONSUMER_PROTOCOL_DEFAULT_ON);
    }
}
