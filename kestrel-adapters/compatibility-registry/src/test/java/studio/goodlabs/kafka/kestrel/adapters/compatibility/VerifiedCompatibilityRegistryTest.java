// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.compatibility;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureState;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KnownCompatibilityIds;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import java.util.Map;
import org.junit.jupiter.api.Test;

class VerifiedCompatibilityRegistryTest {

    private final VerifiedCompatibilityRegistry registry = new VerifiedCompatibilityRegistry();

    private FeatureState consumerProtocol(KafkaTarget target) {
        return registry.declaredProfile(target).feature(KnownCompatibilityIds.CONSUMER_GROUP_PROTOCOL).state();
    }

    @Test
    void theConsumerProtocolDoesNotExistBeforeItsFirstRelease() {
        assertThat(consumerProtocol(KafkaTarget.of(3, 6))).isEqualTo(FeatureState.ABSENT);
    }

    @Test
    void theEarlyAccessReleasesAreUnknownBecauseTheirActivationRuleIsUnverified() {
        assertThat(consumerProtocol(KafkaTarget.of(3, 7))).isEqualTo(FeatureState.UNKNOWN);
        assertThat(consumerProtocol(KafkaTarget.of(3, 9))).isEqualTo(FeatureState.UNKNOWN);
    }

    @Test
    void fromFourPointZeroTheServerSideIsOnWithoutBrokerConfiguration() {
        assertThat(consumerProtocol(KafkaTarget.of(4, 0))).isEqualTo(FeatureState.ENABLED);
        assertThat(consumerProtocol(KafkaTarget.of(4, 1))).isEqualTo(FeatureState.ENABLED);
    }

    @Test
    void aTargetThatTouchesTheRebalanceProtocolSettingIsUnknownBecauseItsEffectIsUnverified() {
        KafkaTarget target = new KafkaTarget(
                new KafkaRelease(4, 0), Map.of("group.coordinator.rebalance.protocols", "classic"));

        assertThat(consumerProtocol(target)).isEqualTo(FeatureState.UNKNOWN);
    }

    @Test
    void theRegistryStatesNothingAboutApisItHasNotVerified() {
        assertThat(registry.declaredProfile(KafkaTarget.of(4, 0)).apis()).isEmpty();
        assertThat(registry.declaredProfile(KafkaTarget.of(4, 0)).release()).isEqualTo(new KafkaRelease(4, 0));
    }
}
