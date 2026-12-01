// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.*;

/** Canonical portable recipes; all execution and validation use the ordinary scenario engine. */
final class RemoteCatalogue {
    static final String ID = "produce.after-apply-response-loss-retry";
    static final String REVISION = "1";
    private static final TopicPartitionRef PARTITION = TopicPartitionRef.newBuilder().setTopic("t").setPartition(0).build();
    private static final String RULE = "lost";
    private RemoteCatalogue() {}

    static CatalogueScenario describe(HostCore core) {
        var definition = definition();
        var validation = core.validateScenario(ValidateScenarioRequest.newBuilder().setDefinition(definition).build());
        return CatalogueScenario.newBuilder().setId(ID).setRevision(REVISION)
                .setDescription("Idempotent Produce retry preserves batch identity, acknowledgement mode and partition end offsets after an applied disconnect.")
                .setDefinition(definition).setDefinitionDigest(validation.getDefinitionDigest())
                .addAllRequiredCapabilityIds(validation.getRequiredCapabilityIdsList())
                .addWorkloadInstructions("Use one idempotent producer, acks=all, explicit partition t/0, one record per Produce. No other producers to t.")
                .addWorkloadInstructions("ready: start and verify the SUT before signalling arrival; no Produce yet.")
                .addWorkloadInstructions("baseline: send before, wait for acknowledgement, then arrive; wait for resume before sending ambiguous.")
                .addWorkloadInstructions("retried: send ambiguous and wait for acknowledgement, read back before and ambiguous, then arrive; wait for resume.")
                .addWorkloadInstructions("Send after using the same producer; read back all three values in order; complete only after these checks. Record readback is consumer evidence, not a backend log witness.")
                .build();
    }

    static ScenarioDefinition definition() {
        var d = ScenarioDefinition.newBuilder().setSchemaVersion(1).setName(ID).setRevision(REVISION)
                .setDeadlineMillis(180_000).setExternalWorkload(true)
                .setCluster(ClusterSpec.newBuilder().setBrokers(1).setKafkaRelease(KafkaRelease.newBuilder().setMajor(3).setMinor(7))
                        .addTopics(TopicSpec.newBuilder().setName("t").setPartitions(1)))
                .addSteps(ScenarioStep.newBuilder().setStartWorkload(StartWorkloadStep.getDefaultInstance()));
        checkpoint(d, "ready", "empty");
        resume(d, "ready");
        checkpoint(d, "baseline", "before");
        d.addSteps(ScenarioStep.newBuilder().setArm(ArmStep.newBuilder().setRule(FaultRuleSpec.newBuilder().setRuleId(RULE)
                .setSelector(FaultSelector.newBuilder().setApiKey(0).setTopic("t").setPartition(0).setOccurrence(1)
                        .setScope(OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER))
                .setPhase(RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE)
                .setAction(FaultAction.newBuilder().setDisconnectConnection(DisconnectConnectionAction.getDefaultInstance())))));
        resume(d, "baseline");
        checkpoint(d, "retried", "retry");
        resume(d, "retried");
        d.addSteps(ScenarioStep.newBuilder().setAwaitWorkload(AwaitWorkloadStep.getDefaultInstance()));
        d.addSteps(witness("final", WitnessTiming.WITNESS_TIMING_AFTER_WORKLOAD));
        d.addAssertions(ScenarioAssertion.newBuilder().setFaultApplied(FaultAppliedAssertion.newBuilder().setRuleId(RULE).setExactly(1)));
        d.addAssertions(ScenarioAssertion.newBuilder().setRetryIdentity(RetryIdentityAssertion.newBuilder().setRuleId(RULE)
                .setPartition(PARTITION).setAfterWitness("retry")));
        var offsets = StateInvariantAssertion.newBuilder().setName("isolated partition end offsets");
        String[] names = {"empty", "before", "retry", "final"};
        for (int i = 0; i < names.length; i++) {
            offsets.addInvariants(StateInvariantSpec.newBuilder().setEndOffset(EndOffsetInvariant.newBuilder()
                    .setWitness(names[i]).setPartition(PARTITION).setComparison(StateComparison.STATE_COMPARISON_EXACTLY).setValue(i)));
        }
        return d.addAssertions(ScenarioAssertion.newBuilder().setStateInvariant(offsets)).build();
    }
    private static void checkpoint(ScenarioDefinition.Builder d, String name, String witness) {
        d.addSteps(ScenarioStep.newBuilder().setAwaitWorkloadCheckpoint(AwaitWorkloadCheckpointStep.newBuilder().setName(name)));
        d.addSteps(witness(witness, WitnessTiming.WITNESS_TIMING_WHEN_REACHED));
    }
    private static void resume(ScenarioDefinition.Builder d, String name) {
        d.addSteps(ScenarioStep.newBuilder().setResumeWorkload(ResumeWorkloadStep.newBuilder().setName(name)));
    }
    private static ScenarioStep.Builder witness(String name, WitnessTiming timing) {
        return ScenarioStep.newBuilder().setWitness(WitnessStep.newBuilder().setName(name).setTiming(timing)
                .setQuery(StateQuery.newBuilder().setPartitionOffsets(PartitionOffsetsQuery.newBuilder().addPartitions(PARTITION)))
                .setMinimum(StateGuarantee.STATE_GUARANTEE_AT_LEAST_FRONTIER));
    }
}
