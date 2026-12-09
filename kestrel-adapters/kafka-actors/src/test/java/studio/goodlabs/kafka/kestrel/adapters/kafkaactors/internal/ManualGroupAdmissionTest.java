// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.LinkedHashSet;
import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Action;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Actor;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.CommitConsumed;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.CommitRecord;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.GroupExchange;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.GroupOperation;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.Open;

/**
 * The kfake restriction on a manual group consumer concerns a group that has never committed when the member first uses it, not every manual
 * group consumer: authored plans that commit for the group first are not restricted, and ones that do not (or commit too late, or for another
 * group) are. Pure admission, no sidecar.
 */
class ManualGroupAdmissionTest {
    private static List<String> reasons(List<Actor> actors, List<Action> actions) {
        var reasons = new LinkedHashSet<String>();
        NativeActorSupport.manualGroupFirstFetch(actors, actions, reasons);
        return List.copyOf(reasons);
    }

    @Test void aMemberOfAGroupNothingCommittedForIsRestrictedWithTheMechanismAndTheGroup() {
        var member = Actor.manualGroupConsumer("reader", "g");
        assertThat(reasons(List.of(member), List.of(new Open("reader")))).singleElement().satisfies(r -> assertThat(r)
                .startsWith("[kfake qualification]").contains("GROUP_ID_NOT_FOUND").contains("group g"));
    }

    @Test void aCommitForTheSameGroupBeforeFirstUseLiftsTheRestriction() {
        var seeder = Actor.consumer("seeder", "g", false);
        var member = Actor.manualGroupConsumer("reader", "g");
        assertThat(reasons(List.of(seeder, member), List.of(new Open("seeder"), new CommitConsumed("seeder", 1000), new Open("reader")))).isEmpty();
    }

    @Test void aCommitForAnotherGroupDoesNotLiftIt() {
        var other = Actor.manualGroupConsumer("other", "h");
        var member = Actor.manualGroupConsumer("reader", "g");
        assertThat(reasons(List.of(other, member), List.of(new Open("other"), new CommitRecord("other", 0, 1, 1000), new Open("reader")))).hasSize(1);
    }

    @Test void aCommitAfterTheMembersFirstUseDoesNotLiftIt() {
        var seeder = Actor.consumer("seeder", "g", false);
        var member = Actor.manualGroupConsumer("reader", "g");
        assertThat(reasons(List.of(seeder, member), List.of(new Open("seeder"), new Open("reader"), new CommitConsumed("seeder", 1000)))).hasSize(1);
    }

    private static GroupExchange commit(int expectedError) {
        return new GroupExchange("wire", GroupOperation.COMMIT, expectedError, java.util.OptionalLong.of(1), false, 1000, "");
    }

    @Test void aCommitExchangeExpectedToSucceedLiftsTheRestriction() {
        var wire = Actor.classicGroupWire("wire", "g");
        var member = Actor.manualGroupConsumer("reader", "g");
        assertThat(reasons(List.of(wire, member), List.of(commit(0), new Open("reader")))).isEmpty();
    }

    @Test void aCommitExchangeExpectedToFailEstablishesNoCommittedState() {
        var wire = Actor.classicGroupWire("wire", "g");
        var member = Actor.manualGroupConsumer("reader", "g");
        assertThat(reasons(List.of(wire, member), List.of(commit(25), new Open("reader")))).hasSize(1);
    }

    @Test void aPlanWithNoManualGroupConsumerIsNeverRestricted() {
        assertThat(reasons(List.of(Actor.consumer("reader", "g", false)), List.of(new Open("reader")))).isEmpty();
    }
}
