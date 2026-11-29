// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.EventTrace;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;

class ConnectionRuleTest {

    private static final Instant NOW = Instant.parse("2026-11-21T00:00:00Z");

    @Test
    void aRefusalNeedsArmingAndTheRefuseCellAndABrokerScopeTheBrokerMatch() {
        assertThat(new ConnectionRule(new RuleId("r"), ConnectionSelector.next(1), new ConnectionAction.Refuse()).required())
                .extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.connection.refuse");
        assertThat(new ConnectionRule(new RuleId("r"), ConnectionSelector.nextOn(new BrokerId(1), 2), new ConnectionAction.Refuse())
                        .required())
                .extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.connection.refuse", "fault.connection.match.broker");
    }

    @Test
    void eachStallNeedsArmingAndItsOwnCell() {
        java.time.Duration bound = java.time.Duration.ofMillis(500);
        assertThat(stall(new ConnectionAction.StopReading(bound)).required()).extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.connection.stop-reading");
        assertThat(stall(new ConnectionAction.StallInput(14, bound)).required()).extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.connection.stall-input");
        assertThat(stall(new ConnectionAction.StallOutput(0, bound)).required()).extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.connection.stall-output");
        assertThat(stall(new ConnectionAction.Blackhole(14, 0, bound)).required()).extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.connection.blackhole");
    }

    @Test
    void aStallIsAlwaysReleasedByAFiniteBoundAndHasANonNegativeBoundary() {
        for (java.time.Duration bad : new java.time.Duration[] {
            java.time.Duration.ZERO, java.time.Duration.ofNanos(1), java.time.Duration.ofSeconds(61), java.time.Duration.ofMillis(-5)
        }) {
            assertThatThrownBy(() -> new ConnectionAction.StopReading(bad)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new ConnectionAction.StallInput(0, java.time.Duration.ofSeconds(1)))
                .as("a stall of no input at all is StopReading").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectionAction.StallOutput(-1, java.time.Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectionAction.Blackhole(0, -1, java.time.Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new ConnectionAction.StopReading(java.time.Duration.ofSeconds(60))).isNotNull();
    }

    @Test
    void pacingNeedsItsOwnCellAndIsBoundedOnEveryAxis() {
        java.time.Duration bound = java.time.Duration.ofMillis(500);
        java.time.Duration gap = java.time.Duration.ofMillis(10);
        assertThat(stall(new ConnectionAction.FragmentOutput(8, gap, bound)).required()).extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.connection.fragment-output");
        assertThat(stall(new ConnectionAction.ThrottleOutput(100, bound)).required()).extracting(CapabilityId::value)
                .containsExactlyInAnyOrder("fault.arming", "fault.connection.throttle-output");
        assertThatThrownBy(() -> new ConnectionAction.FragmentOutput(0, gap, bound)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectionAction.FragmentOutput(8, java.time.Duration.ZERO, bound)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectionAction.FragmentOutput(8, java.time.Duration.ofSeconds(6), bound)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectionAction.FragmentOutput(8, gap, java.time.Duration.ZERO)).as("never unbounded").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectionAction.ThrottleOutput(0, bound)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectionAction.ThrottleOutput(100, java.time.Duration.ofSeconds(61))).isInstanceOf(IllegalArgumentException.class);
    }

    private static ConnectionRule stall(ConnectionAction action) {
        return new ConnectionRule(new RuleId("r"), ConnectionSelector.next(1), action);
    }

    @Test
    void aConnectionRuleActsOnOneToAThousandConnections() {
        for (int bad : new int[] {0, -1, ConnectionSelector.MAX_COUNT + 1}) {
            assertThatThrownBy(() -> ConnectionSelector.next(bad)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(ConnectionSelector.next(ConnectionSelector.MAX_COUNT).count()).isEqualTo(1000);
    }

    private static ScenarioEvent armed(long seq) {
        return new ScenarioEvent.RuleArmed(new EventId("e" + seq), seq, NOW, new RuleId("r"), Optional.empty());
    }

    private static ScenarioEvent refused(long seq, Optional<RequestId> request, Optional<EventId> cause) {
        return new ScenarioEvent.ConnectionClosed(
                new EventId("e" + seq), seq, NOW, ConnectionCloseReason.REFUSED, request,
                Optional.of(new ConnectionId("conn-1")), cause);
    }

    @Test
    void aRefusedConnectionNamesNoRequestAndIsCausedByTheArmingOfItsRule() {
        assertThat(EventTrace.completed(List.of(armed(1), refused(2, Optional.empty(), Optional.of(new EventId("e1"))))))
                .isNotNull();
        assertThatThrownBy(() -> EventTrace.completed(List.of(armed(1), refused(2, Optional.empty(), Optional.empty()))))
                .as("a refusal with no cause").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EventTrace.completed(List.of(
                        armed(1), refused(2, Optional.of(new RequestId("req-1")), Optional.of(new EventId("e1"))))))
                .as("a refusal naming a request").isInstanceOf(IllegalArgumentException.class);
        ScenarioEvent other = new ScenarioEvent.ConnectionClosed(
                new EventId("e2"), 2, NOW, ConnectionCloseReason.PEER, Optional.empty(), Optional.empty());
        assertThatThrownBy(() -> EventTrace.completed(List.of(armed(1), other, refused(3, Optional.empty(), Optional.of(new EventId("e2"))))))
                .as("a refusal caused by something that is not an arming").isInstanceOf(IllegalArgumentException.class);
    }
}
