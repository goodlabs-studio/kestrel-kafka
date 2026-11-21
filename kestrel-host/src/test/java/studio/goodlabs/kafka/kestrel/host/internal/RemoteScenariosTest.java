package studio.goodlabs.kafka.kestrel.host.internal;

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
 * The mapping of a run's outcome and the identity of a definition (D9, Proposed). The outcome mapping is exhaustive over the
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

    private static RemoteProto.ScenarioDefinition.Builder definition() {
        return RemoteProto.ScenarioDefinition.newBuilder().setSchemaVersion(1).setName("n").setBackend("b")
                .setCluster(RemoteProto.ClusterSpec.newBuilder().setBrokers(1).setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7)))
                .setDeadlineMillis(1000)
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                        .setRequestObserved(RemoteProto.RequestObservedAssertion.newBuilder().setApiKey(0).setAtLeast(1)));
    }

    @Test
    void theFingerprintOfADefinitionIsSemanticAndKeepsTheOrderOfStepsAndAssertions() {
        RemoteProto.ScenarioStep wait = RemoteProto.ScenarioStep.newBuilder().setWaitFor(RemoteProto.WaitForStep.newBuilder()
                .setSelector(RemoteProto.FaultSelector.newBuilder().setApiKey(0).setOccurrence(1)
                        .setScope(RemoteProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER))).build();
        RemoteProto.ScenarioStep release = RemoteProto.ScenarioStep.newBuilder()
                .setReleaseHold(RemoteProto.ReleaseHoldStep.newBuilder().setRuleId("r")).build();

        String base = Fingerprint.ofRun(definition().build());

        assertThat(Fingerprint.ofRun(definition().build())).isEqualTo(base);
        assertThat(Fingerprint.ofRun(definition().putBackendOptions("a", "1").putBackendOptions("b", "2").build()))
                .as("the order of map entries is not part of the definition")
                .isEqualTo(Fingerprint.ofRun(definition().putBackendOptions("b", "2").putBackendOptions("a", "1").build()));
        assertThat(Fingerprint.ofRun(definition().setName("m").build())).isNotEqualTo(base);
        assertThat(Fingerprint.ofRun(definition().setDeadlineMillis(1001).build())).isNotEqualTo(base);
        assertThat(Fingerprint.ofRun(definition().setExternalWorkload(true).build())).isNotEqualTo(base);
        assertThat(Fingerprint.ofRun(definition().putBackendOptions("a", "1").build())).isNotEqualTo(base);
        assertThat(Fingerprint.ofRun(definition().addSteps(wait).addSteps(release).build()))
                .as("the order of steps is meaning").isNotEqualTo(Fingerprint.ofRun(definition().addSteps(release).addSteps(wait).build()));
        assertThat(Fingerprint.ofRun(definition().addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                .setFaultApplied(RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r").setExactly(0))).build()))
                .isNotEqualTo(Fingerprint.ofRun(definition().addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                        .setFaultApplied(RemoteProto.FaultAppliedAssertion.newBuilder().setRuleId("r"))).build()));
        assertThat(Fingerprint.ofRun(definition().clearAssertions().addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                .setRequestObserved(RemoteProto.RequestObservedAssertion.newBuilder().setAtLeast(1))).build()))
                .as("an assertion about any API is not one about Produce").isNotEqualTo(base);
        assertThat(Fingerprint.ofRun(definition().build())).as("a run is not a session creation").isNotEqualTo(
                Fingerprint.ofCreate(RemoteProto.CreateSessionRequest.getDefaultInstance()));
    }
}
