// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.outcome.FailureReason;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.UnsupportedStage;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The mapping of a run's outcome and the identity of a definition (D9). The outcome mapping is exhaustive over the
 * domain's sealed hierarchy, so a new kind of outcome fails this build instead of being mapped by accident or read as a pass.
 */
class RemoteScenariosTest {

    private static List<ScenarioOutcome> oneOfEveryKind() {
        AssertionResult ok = AssertionResult.pass("a");
        List<ScenarioOutcome> all = new ArrayList<>();
        all.add(new ScenarioOutcome.Passed(List.of(ok)));
        all.add(new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED, List.of(AssertionResult.fail("b", "no")), "an assertion failed"));
        all.add(new ScenarioOutcome.Unsupported(Set.of(new CapabilityId("x"), new CapabilityId("a")), UnsupportedStage.PREFLIGHT, "missing"));
        all.add(new ScenarioOutcome.Inapplicable("not on this release", List.of()));
        all.add(new ScenarioOutcome.Invalid("wrong"));
        all.add(new ScenarioOutcome.Cancelled("stopped"));
        all.add(new ScenarioOutcome.InfrastructureError("broke"));
        return all;
    }

    @Test
    void everyPermittedKindOfOutcomeHasAWireKindAndNoneIsMappedTwiceOrToTheUnspecifiedOne() {
        Set<Class<?>> permitted = Set.of(ScenarioOutcome.class.getPermittedSubclasses());

        assertThat(RemoteScenarios.KINDS.keySet()).as("a new outcome kind must be mapped here, on purpose").isEqualTo(permitted);
        assertThat(RemoteScenarios.KINDS.values()).doesNotHaveDuplicates()
                .doesNotContain(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_UNSPECIFIED, RemoteProto.RunOutcomeKind.UNRECOGNIZED);
        // The wire has one kind for each, and only the domain's pass is the wire's pass.
        assertThat(RemoteScenarios.KINDS.values()).hasSize(permitted.size());
        assertThat(RemoteScenarios.KINDS.entrySet().stream()
                .filter(e -> e.getValue() == RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_PASSED).map(java.util.Map.Entry::getKey))
                .containsExactly(ScenarioOutcome.Passed.class);
    }

    @Test
    void eachOutcomeMapsToItsKindAndCarriesWhatItCarries() {
        List<ScenarioOutcome> all = oneOfEveryKind();
        assertThat(all.stream().map(Object::getClass).toList()).as("this test builds one of each").containsExactlyInAnyOrderElementsOf(
                List.of(ScenarioOutcome.class.getPermittedSubclasses()));

        for (ScenarioOutcome outcome : all) {
            RemoteProto.RunOutcome wire = RemoteScenarios.toWire(outcome);
            assertThat(wire.getKind()).as(outcome.toString()).isEqualTo(RemoteScenarios.KINDS.get(outcome.getClass()));
        }
        RemoteProto.RunOutcome unsupported = RemoteScenarios.toWire(all.get(2));
        assertThat(unsupported.getMissingCapabilityIdsList()).containsExactly("a", "x");
        assertThat(unsupported.getDetail()).contains("PREFLIGHT");
        RemoteProto.RunOutcome failed = RemoteScenarios.toWire(all.get(1));
        assertThat(failed.getAssertionsList()).extracting(RemoteProto.AssertionOutcome::getPassed).containsExactly(false);
        assertThat(RemoteScenarios.toWire(all.get(0)).getAssertionsList()).extracting(RemoteProto.AssertionOutcome::getName).containsExactly("a");
    }

    @Test
    void anOutcomeThatEndedBeforeItsVerdictCarriesWhatWasDecidedOnlyAsDiagnosticsAndTheKindsThatJudgedNothingCarryNeither() {
        AssertionResult decided = AssertionResult.pass("decided");
        RemoteProto.RunOutcome cancelled = RemoteScenarios.toWire(new ScenarioOutcome.Cancelled("stopped", List.of(decided)));
        RemoteProto.RunOutcome broke = RemoteScenarios.toWire(new ScenarioOutcome.InfrastructureError("broke", List.of(decided)));
        RemoteProto.RunOutcome passed = RemoteScenarios.toWire(new ScenarioOutcome.Passed(List.of(decided)));
        RemoteProto.RunOutcome failed = RemoteScenarios.toWire(new ScenarioOutcome.Failed(FailureReason.ASSERTION_FAILED,
                List.of(AssertionResult.fail("b", "no")), "an assertion failed"));

        for (RemoteProto.RunOutcome diagnostic : List.of(cancelled, broke)) {
            assertThat(diagnostic.getAssertionsList()).as("never a verdict").isEmpty();
            assertThat(diagnostic.getDiagnosticAssertionsList()).extracting(RemoteProto.AssertionOutcome::getName).containsExactly("decided");
            assertThat(diagnostic.getDiagnosticAssertionsList()).extracting(RemoteProto.AssertionOutcome::getPassed).containsExactly(true);
        }
        for (RemoteProto.RunOutcome verdict : List.of(passed, failed)) {
            assertThat(verdict.getAssertionsList()).isNotEmpty();
            assertThat(verdict.getDiagnosticAssertionsList()).isEmpty();
        }
        for (ScenarioOutcome none : List.of(
                new ScenarioOutcome.Unsupported(Set.of(new CapabilityId("x")), UnsupportedStage.PREFLIGHT, "missing"),
                new ScenarioOutcome.Inapplicable("not here", List.of()), new ScenarioOutcome.Invalid("wrong"),
                new ScenarioOutcome.Cancelled("early"), new ScenarioOutcome.InfrastructureError("early"))) {
            RemoteProto.RunOutcome wire = RemoteScenarios.toWire(none);
            assertThat(wire.getAssertionsList()).as(none.toString()).isEmpty();
            assertThat(wire.getDiagnosticAssertionsList()).as(none.toString()).isEmpty();
        }
    }

    @Test
    void anInapplicableOutcomeStaysItsOwnWireKindAndIsNeverRewrittenByAConsumerPolicy() {
        ScenarioOutcome inapplicable = new ScenarioOutcome.Inapplicable("not here", List.of());
        RemoteProto.RunOutcome wire = RemoteScenarios.toWire(inapplicable);

        // The wire carries the behavioural kind only; the policy is the consumer's and is not part of the result.
        assertThat(wire.getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INAPPLICABLE);
        assertThat(RemoteScenarios.toWire(inapplicable)).isEqualTo(wire);
        // A consumer applying the domain default fails the build; skipping is its explicit choice and changes nothing above.
        for (var policy : studio.goodlabs.kafka.kestrel.domain.outcome.SuitePolicy.values()) {
            assertThat(policy.failsBuild(inapplicable)).isTrue();
            assertThat(policy.failsBuild(inapplicable, studio.goodlabs.kafka.kestrel.domain.outcome.InapplicablePolicy.INAPPLICABLE_IS_SKIP)).isFalse();
        }
        assertThat(RemoteScenarios.toWire(inapplicable).getKind()).isEqualTo(RemoteProto.RunOutcomeKind.RUN_OUTCOME_KIND_INAPPLICABLE);
    }

    private static RemoteProto.ScenarioDefinition.Builder definition() {
        return RemoteProto.ScenarioDefinition.newBuilder().setSchemaVersion(1).setName("n").setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance()))
                .setCluster(RemoteProto.ClusterSpec.newBuilder().setBrokers(1).setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7)))
                .setDeadlineMillis(1000)
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                        .setRequestObserved(RemoteProto.RequestObservedAssertion.newBuilder().setApiKey(0).setAtLeast(1)));
    }

    @Test
    void theFingerprintOfADefinitionIsSemanticAndKeepsTheOrderOfStepsAndAssertions() {
        RemoteProto.ScenarioStep wait = RemoteProto.ScenarioStep.newBuilder().setPrepareObservation(RemoteProto.PrepareObservationStep.newBuilder().setRuleId("obs")
                .setSelector(RemoteProto.FaultSelector.newBuilder().setApiKey(0).setOccurrence(1)
                        .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER))).build();
        RemoteProto.ScenarioStep release = RemoteProto.ScenarioStep.newBuilder()
                .setReleaseHold(RemoteProto.ReleaseHoldStep.newBuilder().setRuleId("r")).build();

        String base = Fingerprint.ofDefinition(definition().build());

        assertThat(Fingerprint.ofDefinition(definition().build())).isEqualTo(base);
        assertThat(Fingerprint.ofDefinition(definition().putArguments("a", "1").putArguments("b", "2").build()))
                .as("the order of map entries is not part of the definition")
                .isEqualTo(Fingerprint.ofDefinition(definition().putArguments("b", "2").putArguments("a", "1").build()));
        assertThat(Fingerprint.ofDefinition(definition().setName("m").build())).isNotEqualTo(base);
        assertThat(Fingerprint.ofDefinition(definition().setDeadlineMillis(1001).build())).isNotEqualTo(base);
        assertThat(Fingerprint.ofDefinition(definition().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setUntyped(com.google.protobuf.Empty.getDefaultInstance())).build())).isNotEqualTo(base);
        assertThat(Fingerprint.ofDefinition(definition().putArguments("a", "1").build())).isNotEqualTo(base);
        RemoteProto.ScenarioStep await = RemoteProto.ScenarioStep.newBuilder()
                .setAwaitObservation(RemoteProto.AwaitObservationStep.newBuilder().setRuleId("obs")).build();
        assertThat(Fingerprint.ofDefinition(definition().addSteps(wait).addSteps(await).build())).isNotEqualTo(
                Fingerprint.ofDefinition(definition().addSteps(wait).addSteps(await.toBuilder()
                        .setAwaitObservation(RemoteProto.AwaitObservationStep.newBuilder().setRuleId("different"))).build()));
        assertThat(Fingerprint.ofDefinition(definition().addSteps(wait).addSteps(await).build())).isNotEqualTo(
                Fingerprint.ofDefinition(definition().addSteps(wait.toBuilder().setPrepareObservation(
                        wait.getPrepareObservation().toBuilder().setRuleId("different"))).addSteps(await).build()));
        assertThat(Fingerprint.ofDefinition(definition().addSteps(wait).addSteps(release).build()))
                .as("the order of steps is meaning").isNotEqualTo(Fingerprint.ofDefinition(definition().addSteps(release).addSteps(wait).build()));
        assertThat(Fingerprint.ofDefinition(definition().addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                .setFaultApplied(RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r").setExactly(0))).build()))
                .isNotEqualTo(Fingerprint.ofDefinition(definition().addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                        .setFaultApplied(RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r"))).build()));
        assertThat(Fingerprint.ofDefinition(definition().clearAssertions().addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                .setRequestObserved(RemoteProto.RequestObservedAssertion.newBuilder().setAtLeast(1))).build()))
                .as("an assertion about any API is not one about Produce").isNotEqualTo(base);
        assertThat(Fingerprint.ofDefinition(definition().build())).as("a run is not a session creation").isNotEqualTo(
                Fingerprint.ofCreate(RemoteProto.CreateSessionRequest.getDefaultInstance()));
    }

    @Test
    void multiConnectionFetchWaitRoundTripsAndFingerprintsItsCount() {
        var entry=studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate("fetch.concurrent-reader-sessions","2",java.util.Map.of("topic","orders"));
        var wire=DefinitionEncoder.definition(entry);
        var decoded=RemoteScenarios.toPlan(wire,true).scenario();
        int i=java.util.stream.IntStream.range(0,wire.getStepsCount()).filter(n->wire.getSteps(n).hasAwaitIncrementalFetch()).findFirst().orElseThrow();
        var wait=wire.getSteps(i).getAwaitIncrementalFetch();
        assertThat(wait.getMinimumConnections()).isEqualTo(2);
        assertThat(decoded.steps()).contains(new studio.goodlabs.kafka.kestrel.domain.scenario.Step.AwaitIncrementalFetch(0,java.time.Duration.ofSeconds(45),2));
        assertThat(Fingerprint.ofDefinition(wire.toBuilder().setSteps(i,wire.getSteps(i).toBuilder().setAwaitIncrementalFetch(wait.toBuilder().setMinimumConnections(3))).build())).isNotEqualTo(Fingerprint.ofDefinition(wire));
    }

    @Test
    void fetchLifetimesRoundTripAndFingerprintEveryWindow() {
        var entry=studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate("fetch.sequential-reader-sessions","2",java.util.Map.of("topic","orders"));
        var wire=DefinitionEncoder.definition(entry);var decoded=RemoteScenarios.toPlan(wire,true).scenario();
        assertThat(decoded.assertions()).containsAll(entry.scenario().assertions());
        int i=java.util.stream.IntStream.range(0,wire.getAssertionsCount()).filter(n->wire.getAssertions(n).hasFetchSessionWindows()).findFirst().orElseThrow();
        var original=wire.getAssertions(i).getFetchSessionWindows();
        for(var changed:List.of(original.toBuilder().setBroker(1).build(),original.toBuilder().setWindows(0,original.getWindows(0).toBuilder().setMinimumConnections(2)).build(),original.toBuilder().setWindows(0,original.getWindows(0).toBuilder().setStart("other")).build(),original.toBuilder().setWindows(1,original.getWindows(1).toBuilder().setEnd("other")).build(),original.toBuilder().clearWindows().addWindows(original.getWindows(1)).addWindows(original.getWindows(0)).build())) {
            assertThat(Fingerprint.ofDefinition(wire.toBuilder().setAssertions(i,wire.getAssertions(i).toBuilder().setFetchSessionWindows(changed)).build())).isNotEqualTo(Fingerprint.ofDefinition(wire));
        }
    }

    @Test
    void fetchLeaderTransitionsRoundTripAndFingerprintTheirEvidence() {
        for (String id : List.of("fetch.successor-fresh-session", "fetch.held-response-leader-move")) {
            var entry = studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue.instantiate(id, "2", java.util.Map.of("topic", "orders"));
            var wire = DefinitionEncoder.definition(entry);
            var decoded = RemoteScenarios.toPlan(wire, true).scenario();
            var oracle = entry.scenario().assertions().stream().filter(studio.goodlabs.kafka.kestrel.domain.assertion.FetchLeaderTransitionOracle.class::isInstance).findFirst().orElseThrow();
            assertThat(decoded.assertions()).contains(oracle);
            int i = java.util.stream.IntStream.range(0, wire.getAssertionsCount()).filter(n -> wire.getAssertions(n).hasFetchLeaderTransition()).findFirst().orElseThrow();
            var original = wire.getAssertions(i).getFetchLeaderTransition();
            for (var changed : List.of(original.toBuilder().setOldBroker(2).build(), original.toBuilder().setNewBroker(2).build(), original.toBuilder().setBefore("other").build(), original.toBuilder().setAfter("other").build(), original.toBuilder().setRequireFreshSuccessor(!original.getRequireFreshSuccessor()).build(), original.toBuilder().setHeldResponseRuleId("different").build())) {
                assertThat(Fingerprint.ofDefinition(wire.toBuilder().setAssertions(i, wire.getAssertions(i).toBuilder().setFetchLeaderTransition(changed)).build())).isNotEqualTo(Fingerprint.ofDefinition(wire));
            }
            if (id.contains("held")) {
                int n = java.util.stream.IntStream.range(0, wire.getStepsCount()).filter(j -> wire.getSteps(j).hasAwaitHold()).findFirst().orElseThrow();
                var await = wire.getSteps(n).getAwaitHold();
                assertThat(await.getResponseWithheldTimeoutMillis()).isEqualTo(20000L);
                assertThat(decoded.steps()).contains(new studio.goodlabs.kafka.kestrel.domain.scenario.Step.AwaitHold(new studio.goodlabs.kafka.kestrel.domain.fault.RuleId(await.getRuleId()), java.util.Optional.of(java.time.Duration.ofSeconds(20))));
                assertThat(Fingerprint.ofDefinition(wire.toBuilder().setSteps(n, wire.getSteps(n).toBuilder().setAwaitHold(await.toBuilder().setResponseWithheldTimeoutMillis(21000))).build())).isNotEqualTo(Fingerprint.ofDefinition(wire));
            }
        }
    }

    @Test
    void theDefinitionDigestIsOfTheDefinitionAloneAndTheRunCreationIdentityAddsTheTargetInItsOwnDomain() {
        RemoteProto.ScenarioDefinition d = definition().build();
        RemoteProto.ExecutionTarget a = RemoteProto.ExecutionTarget.newBuilder().setBackend("a").build();
        RemoteProto.ExecutionTarget other = RemoteProto.ExecutionTarget.newBuilder().setBackend("b").putBackendOptions("x", "1")
                .setEndpoints(RemoteProto.EndpointSpec.newBuilder().setBasePort(9)).build();

        assertThat(Fingerprint.ofDefinition(d)).as("no target is an input of the definition digest").isEqualTo(Fingerprint.ofDefinition(definition().build()));
        assertThat(Fingerprint.ofRunCreation(d, a)).isNotEqualTo(Fingerprint.ofRunCreation(d, other));
        assertThat(Fingerprint.ofRunCreation(d, a)).isEqualTo(Fingerprint.ofRunCreation(definition().build(), a));
        assertThat(Fingerprint.ofRunCreation(d, a)).as("a different domain than the definition's").isNotEqualTo(Fingerprint.ofDefinition(d));
        RemoteProto.ExecutionTarget keyed = a.toBuilder().setSecurity(RemoteProto.SecuritySpec.newBuilder().setSasl(RemoteProto.SaslSpec.newBuilder()
                .addUsers(RemoteProto.SaslUserSpec.newBuilder().setName("u").setPassword("one")))).build();
        RemoteProto.ExecutionTarget keyedOther = keyed.toBuilder().setSecurity(keyed.getSecurity().toBuilder().setSasl(keyed.getSecurity().getSasl().toBuilder()
                .setUsers(0, keyed.getSecurity().getSasl().getUsers(0).toBuilder().setPassword("two")))).build();
        assertThat(Fingerprint.ofRunCreation(d, keyed)).as("a password is an input, as a keyed digest").isNotEqualTo(Fingerprint.ofRunCreation(d, keyedOther));
        assertThat(Fingerprint.ofRunCreation(d, keyed)).doesNotContain("one");
    }
}
