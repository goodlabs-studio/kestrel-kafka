// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.host.RunLimits;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The concurrency slot of a run is released before its terminal state can be seen (D9). A client that reads a run
 * as terminal and immediately creates the next one, under a cap of one, must never be refused for the run that just ended.
 * It was: the run became visible as terminal under its own monitor and the slot was released only after leaving it, so a
 * reader could win the race (an intermittent CI failure of the Go form of contract row C80, "1 runs are active").
 *
 * <p>The runs here end by themselves and at once (the backend is not registered, so the scenario is refused as invalid),
 * which puts the reader exactly at the moment a run becomes terminal, thousands of times, with no sleeps.
 */
class HostRunsSlotTest {

    /** A launch on a backend that is not registered, so the run ends at once as invalid. */
    private static RemoteScenarios.Launch plan() {
        RemoteProto.ScenarioDefinition definition = RemoteProto.ScenarioDefinition.newBuilder().setWorkload(studio.goodlabs.kafka.kestrel.host.wire.RemoteProto.WorkloadContract.newBuilder().setNone(com.google.protobuf.Empty.getDefaultInstance()))
                .setSchemaVersion(1).setName("slot")
                .setCluster(RemoteProto.ClusterSpec.newBuilder().setBrokers(1)
                        .setKafkaRelease(RemoteProto.KafkaRelease.newBuilder().setMajor(3).setMinor(7)))
                .setDeadlineMillis(1000)
                .addAssertions(RemoteProto.ScenarioAssertion.newBuilder()
                        .setRequestObserved(RemoteProto.RequestObservedAssertion.newBuilder().setApiKey(0).setAtLeast(1)))
                .build();
        RemoteProto.CreateRunRequest request = RemoteProto.CreateRunRequest.newBuilder().setDefinition(definition).addRequiredFeatures("scenario.workload-contract.v1")
                .setTarget(RemoteProto.ExecutionTarget.newBuilder().setBackend("absent")).build();
        RemoteScenarios.Plan plan = RemoteScenarios.toPlan(definition, false);
        return RemoteScenarios.launch(request, plan, RemoteScenarios.toTarget(request, Set.of("absent")));
    }

    /** How long a run that ends by itself may take; far above what it needs, so only a run that never ends reaches it. */
    private static final long BOUND_NANOS = java.util.concurrent.TimeUnit.SECONDS.toNanos(30);

    private static void spinUntilTerminal(HostRuns runs, String id) {
        long deadline = System.nanoTime() + BOUND_NANOS;
        RemoteProto.RunState state;
        while ((state = runs.get(id).getState()) != RemoteProto.RunState.RUN_STATE_TERMINAL) {
            if (System.nanoTime() - deadline > 0) {
                throw new AssertionError("run " + id + " did not become terminal within 30 seconds; its state is " + state);
            }
            Thread.onSpinWait();
        }
    }

    @Test
    void aRunSeenTerminalHasAlreadyReleasedItsConcurrencySlot() {
        try (BackendRegistry registry = BackendRegistry.of(List.of())) {
            HostRuns runs = new HostRuns(registry, RunLimits.defaults().withMaxConcurrentRuns(1).withMaxRunsPerPrincipal(1_000_000), false);
            RemoteScenarios.Launch plan = plan();
            try {
                for (int i = 0; i < 5000; i++) {
                    String first = runs.create("first-" + i, plan).getCreateRun().getRunId();
                    spinUntilTerminal(runs, first);

                    // At once, with no wait: the slot of the run just seen as terminal must be free.
                    String second = runs.create("second-" + i, plan).getCreateRun().getRunId();

                    assertThat(second).as("iteration %d", i).isNotEqualTo(first);
                    spinUntilTerminal(runs, second);
                }
            } finally {
                runs.shutdown();
            }
        }
    }
}
