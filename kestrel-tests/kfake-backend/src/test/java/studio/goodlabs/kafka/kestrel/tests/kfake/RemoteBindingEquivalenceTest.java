// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.RunEvent;
import studio.goodlabs.kafka.kestrel.api.RunHandle;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorReadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.ControlLaneReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservationBundle;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * The equivalence of the two bindings (consolidation design 8.9, workflow W2r): the same experiment bound locally, to a Java {@code
 * OperationBinding}, and remotely, to the Go reference binding over the host, is judged the same: the same definition digest, the same outcome,
 * the same assertions, the same story of the engine's lane and the same receipts once the transport is left out; a defective implementation
 * fails identically in both.
 *
 * <p>The two meet in a fixture both must produce (kestrel-tests/remote-go/contracts/equivalence/*.shape). This side runs each experiment with
 * the Java binding and requires its shape to be the file; the Go side (workflows/equivalence_test.go) runs it with its binding over the remote
 * host and requires the same file. Neither can drift without the other failing.
 */
class RemoteBindingEquivalenceTest {
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final Path FIXTURES = Path.of("..", "remote-go", "contracts", "equivalence");
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    /**
     * {@code expectedToFail} names a send the definition states is expected to fail (empty: every send must be acknowledged, as the catalogue states it). The
     * Go side applies the same change to the instantiated definition, so the digest, the verdict and the receipts are the same file.
     */
    private record Case(String file, Catalogue.Reference reference, java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> binding, String expectedToFail) {
        Case(String file, Catalogue.Reference reference, java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> binding) { this(file, reference, binding, ""); }
    }

    private static java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> publisher(boolean resilient) { return () -> new OrderPublisherBinding(resilient); }

    /** The negative control of the time the engine measures: a publisher that does not observe the quiet interval it is asked to, yet reports the whole of it. */
    private static java.util.function.Supplier<studio.goodlabs.kafka.kestrel.api.OperationBinding> impatientPublisher() { return () -> new OrderPublisherBinding(true, true); }

    private static final List<Case> CASES = List.of(
            new Case("idempotent-produce", new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "3"), publisher(true)),
            new Case("held-head-pipeline", new Catalogue.Reference("produce.held-head-pipeline", "3"), publisher(true)),
            // Elapsed time is the engine's (S16): the quiet interval of this experiment is measured around the invocation, so the same experiment bound to a publisher
            // that returns at once is Invalid, however much time its own receipt says went by.
            new Case("held-head-pipeline-impatient", new Catalogue.Reference("produce.held-head-pipeline", "3"), impatientPublisher()),
            new Case("unknown-producer-recovery", new Catalogue.Reference("produce.unknown-producer-recovery", "2"), publisher(true)),
            new Case("existing-client-leader-move", new Catalogue.Reference("produce.existing-client-leader-move", "3"), publisher(true)),
            new Case("idempotent-produce-defective", new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "3"), publisher(false)),
            new Case("lost-acknowledgement-retry", new Catalogue.Reference("produce.after-apply-response-loss-retry", "10"), publisher(true)),
            new Case("lost-acknowledgement-retry-defective", new Catalogue.Reference("produce.after-apply-response-loss-retry", "10"), publisher(false)),
            // The same defective publisher against a definition that says the lost acknowledgement of the second send is the point (it expects it to fail): the
            // send is then judged as expected and only the retry identity still fails; against the catalogue's definition both fail (the case above).
            new Case("lost-acknowledgement-retry-defective-failure-expected", new Catalogue.Reference("produce.after-apply-response-loss-retry", "10"), publisher(false), "produce-2"),
            new Case("leader-move-retry", new Catalogue.Reference("produce.leader-move-retry", "4"), publisher(true)),
            // The exact Metadata request, handed to a consumer's own client (S13): the answer it reports is judged against what the engine kept; one it
            // does not report is a request KESTREL cannot tell from a skipped one.
            new Case("metadata-isolation", new Catalogue.Reference(Catalogue.METADATA_ISOLATION, "2"), () -> new MetadataProbeBinding(false)),
            new Case("metadata-isolation-unreported", new Catalogue.Reference(Catalogue.METADATA_ISOLATION, "2"), () -> new MetadataProbeBinding(true)));

    private static String partitionOffsetValue(int partition, long offset, String value) { return partition + "@" + offset + "=" + value; }

    private static String shapeOf(Case c, RunHandle<?> run, RunHandle.Result<?> result) {
        var out = new StringBuilder();
        out.append("experiment ").append(c.reference().id()).append(' ').append(c.reference().revision()).append('\n');
        out.append("digest ").append(run.provenance().definitionDigest().orElseThrow()).append('\n');
        var outcome = result.scenario().outcome();
        List<AssertionResult> assertions = outcome instanceof ScenarioOutcome.Passed p ? p.assertions()
                : outcome instanceof ScenarioOutcome.Failed f ? f.assertions() : List.of();
        out.append("outcome ").append(outcome instanceof ScenarioOutcome.Passed ? "PASSED" : outcome instanceof ScenarioOutcome.Failed ? "FAILED" : outcome.getClass().getSimpleName().toUpperCase()).append('\n');
        assertions.stream().sorted(Comparator.comparing(AssertionResult::assertion)).forEach(a -> out.append("assertion ").append(a.assertion()).append(' ').append(a.passed()).append('\n'));
        for (var event : run.events().after(0)) {
            if (event instanceof RunEvent.CheckpointArrived arrived) out.append("lane arrived:").append(arrived.checkpoint()).append('\n');
            else if (event instanceof RunEvent.CheckpointResumed resumed) out.append("lane resumed:").append(resumed.checkpoint()).append('\n');
            else if (event instanceof RunEvent.InterventionRecorded recorded) out.append("lane intervention:").append(recorded.checkpoint()).append('\n');
        }
        var reports = new ArrayList<WorkloadObservations>();
        result.report().ifPresent(claimed -> {
            var report = (WorkloadObservations) claimed;
            if (report instanceof WorkloadObservationBundle bundle) reports.addAll(bundle.reports()); else reports.add(report);
        });
        for (var report : reports) {
            if (report instanceof ActorReadReport reads) {
                for (var read : reads.reads()) {
                    var records = read.records().stream().map(r -> partitionOffsetValue(r.partition(), r.offset(), r.value())).toList();
                    out.append("read ").append(read.action().value()).append(' ').append(read.kind().name()).append(' ').append(read.isolation().name())
                            .append(" [").append(String.join(" ", records)).append("]\n");
                }
            }
        }
        for (var report : reports) {
            if (report instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport exchanges) {
                for (var receipt : exchanges.receipts()) {
                    if (receipt instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ProtocolExchangeReport.Metadata m) {
                        out.append("metadata ").append(m.action().value()).append(' ').append(m.topic()).append(" error=").append(m.error()).append(" partitions=")
                                .append(m.partitions().stream().map(p -> p.partition() + ":" + p.error()).toList()).append(" brokers=").append(m.brokers().size()).append('\n');
                    }
                }
            }
        }
        for (var report : reports) {
            if (report instanceof ClientOperationReport operations) {
                for (var receipt : operations.receipts()) {
                    var acks = receipt instanceof ClientOperationReport.Produced produced ? produced.acks() : List.of(((ClientOperationReport.Seeded) receipt).ack());
                    out.append("sent ").append(receipt.action().value()).append(" [")
                            .append(String.join(" ", acks.stream().map(a -> a.acknowledged() ? partitionOffsetValue(a.partition(), a.offset(), a.value()) : a.partition() + "@failed=" + a.value()).toList()))
                            .append("]\n");
                }
            }
        }
        for (var report : reports) {
            if (report instanceof ControlLaneReport control) {
                for (var receipt : control.receipts()) {
                    if (receipt instanceof ControlLaneReport.Acknowledged acknowledged) {
                        var acks = acknowledged.callbacks().stream().map(a -> partitionOffsetValue(a.partition(), a.offset(), a.value()) + a.error()).toList();
                        out.append("acknowledged ").append(acknowledged.action().value()).append(" [").append(String.join(" ", acks)).append("]\n");
                    } else if (receipt instanceof ControlLaneReport.Quiet quiet) {
                        out.append("quiet ").append(quiet.action().value()).append(" completions=").append(quiet.completions()).append('\n');
                    }
                }
            }
        }
        return out.toString();
    }

    /** The definition with the outcome of one named send changed from acknowledged to failed, everything else as it was. */
    private static studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario expecting(studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario definition, String send) {
        var scenario = definition.scenario();
        var assertions = new ArrayList<studio.goodlabs.kafka.kestrel.domain.assertion.Assertion>();
        for (var a : scenario.assertions()) {
            if (a instanceof studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle sends) {
                assertions.add(new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle(sends.operations().stream().map(e -> e.action().id().value().equals(send)
                        ? new studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Expected(e.action(), studio.goodlabs.kafka.kestrel.domain.assertion.ClientOperationOracle.Outcome.FAILED) : e).toList()));
            } else assertions.add(a);
        }
        return new studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario(new studio.goodlabs.kafka.kestrel.domain.scenario.Scenario(scenario.name(), scenario.cluster(),
                scenario.requirements(), scenario.steps(), assertions, scenario.deadline(), scenario.compatibility(), scenario.variants(), scenario.premises(), scenario.resolvedFrom()),
                definition.workload());
    }

    @Test void theJavaLocalBindingIsJudgedExactlyAsTheGoRemoteBindingIs() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            for (var c : CASES) {
                var entry = kestrel.catalogue().instantiate(c.reference(), Arguments.of());
                var request = (c.expectedToFail().isEmpty() ? ExecutionRequest.of(entry) : ExecutionRequest.of(expecting(entry.definition(), c.expectedToFail()))).on(target).policy(JUDGED).operations(c.binding().get());
                try (var run = kestrel.scenarios().start(request)) {
                    var result = run.await(BOUND);
                    var shape = shapeOf(c, run, result);
                    var fixture = FIXTURES.resolve(c.file() + ".shape");
                    assertThat(fixture).as("the fixture both sides must produce: %s", c.file()).exists();
                    assertThat(shape).as("the Java local binding's outcome is the one the Go remote binding's is (%s)", c.file()).isEqualTo(Files.readString(fixture).replace("\r\n", "\n"));
                    assertThat(Optional.of(result.scenario().outcome())).isPresent();
                }
            }
        }
    }
}
