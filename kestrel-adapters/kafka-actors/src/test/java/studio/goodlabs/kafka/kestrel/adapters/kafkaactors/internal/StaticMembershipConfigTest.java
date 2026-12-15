// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import studio.goodlabs.kafka.kestrel.domain.scenario.PlanBuilder;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Actor;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Close;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Open;

/** Static membership and its timing are the client's own settings; the executor passes exactly what the plan states and nothing else. */
class StaticMembershipConfigTest {
    private static Map<String, Object> configOf(Actor actor) throws Exception {
        var captured = new AtomicReference<Map<String, Object>>();
        var plan = new PlanBuilder().operations(List.of(new Open(actor.id()), new Close(actor.id()))).build("orders",List.of(actor));
        var session = new KafkaActorSession(plan, new BootstrapEndpoints(List.of("127.0.0.1:1")), (id, topic, config) -> {
            captured.set(Map.copyOf(config));
            return new GroupMember(id, topic, new FakeMemberConsumer(id, new ArrayList<>()), 4096);
        });
        try {
            session.execute(ActionId.generated(1), new Open(actor.id()));
            session.execute(ActionId.generated(2), new Close(actor.id()));
        } finally {
            session.close();
        }
        return captured.get();
    }

    @Test void aStaticMemberCarriesItsInstanceIdAndTheTimingThePlanStates() throws Exception {
        var config = configOf(Actor.staticConsumer("member", "orders-group", "orders-group-instance", 6000, 300));
        assertThat(config).containsEntry("group.instance.id", "orders-group-instance")
                .containsEntry("session.timeout.ms", 6000).containsEntry("heartbeat.interval.ms", 300);
    }

    @Test void aDynamicMemberCarriesTheTimingThePlanStatesAndNoInstanceId() throws Exception {
        var config = configOf(Actor.timedConsumer("member", "orders-group", 10000, 3000));
        assertThat(config).containsEntry("session.timeout.ms", 10000).containsEntry("heartbeat.interval.ms", 3000)
                .doesNotContainKey("group.instance.id");
    }

    @Test void aMemberThatStatesNoStaticMembershipGetsNoneAndKeepsTheClientDefaults() throws Exception {
        var config = configOf(Actor.consumer("member", "orders-group", false));
        assertThat(config).doesNotContainKeys("group.instance.id", "session.timeout.ms", "heartbeat.interval.ms");
    }
}
