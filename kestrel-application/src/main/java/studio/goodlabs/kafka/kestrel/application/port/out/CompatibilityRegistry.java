// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * What a Kafka target presents, from a deliberately small set of verified facts (ADR-0007). It
 * is a port so the source of the facts can change (an in-process table today, a resource file or
 * a generated source later) without touching the core.
 *
 * <p>The profile it returns is the <em>declared</em> one. Anything the registry has not verified
 * is left out, and so is unknown: never assumed supported, absent or disabled.
 */
public interface CompatibilityRegistry {

    CompatibilityProfile declaredProfile(KafkaTarget target);

    /** A registry that knows nothing beyond the release, so every API and feature is unknown. */
    static CompatibilityRegistry knowingNothing() {
        return target -> CompatibilityProfile.ofRelease(target.release());
    }
}
