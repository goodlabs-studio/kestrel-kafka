// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

class ObserveActionTest {

    @Test
    void anObservationOnlyRuleNeedsNoFaultCapabilityJustTheObserveTrigger() {
        FaultRule rule = new FaultRule(
                new RuleId("wait"),
                RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, new Occurrence(3, OccurrenceScope.CLUSTER)),
                RequestPhase.BEFORE_APPLY,
                new RuleAction.Observe());

        Set<CapabilityId> required = rule.requiredCapabilities();

        assertThat(required).containsExactlyInAnyOrder(CoreCapabilities.FAULT_ARMING, new CapabilityId("fault.observe.api-0"));
    }
}
