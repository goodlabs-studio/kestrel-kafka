// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/** A SASL mechanism a cluster can authenticate with (D6-09). A mechanism a user names is one the backend must advertise. */
public enum SaslMechanism {
    PLAIN("PLAIN", "plain"),
    SCRAM_SHA_256("SCRAM-SHA-256", "scram-sha-256"),
    SCRAM_SHA_512("SCRAM-SHA-512", "scram-sha-512");

    private final String kafkaName;
    private final String capabilitySuffix;

    SaslMechanism(String kafkaName, String capabilitySuffix) {
        this.kafkaName = kafkaName;
        this.capabilitySuffix = capabilitySuffix;
    }

    /** The mechanism's name in Kafka's {@code sasl.mechanism}. */
    public String kafkaName() {
        return kafkaName;
    }

    /** {@code cluster.security.sasl.<mechanism>}. */
    public CapabilityId capability() {
        return new CapabilityId("cluster.security.sasl." + capabilitySuffix);
    }
}
