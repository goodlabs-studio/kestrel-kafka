// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.KfakeBackendProvider;
import studio.goodlabs.kafka.kestrel.api.ExecutionRequest;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;
import studio.goodlabs.kafka.kestrel.api.RunPolicy;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionEncoder;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/**
 * Operation-family qualification of ProduceAttempt, CommitAttempt and AbandonTransaction (#615) through the hand-authored experiments held in
 * {@link TransactionVariantExperiments}. Each run uses the team's consumer application ({@link ConsumerClientBinding}) through the public facade; the Go reference
 * binding is held to the same recorded runs ({@code workflows/transaction_variants_equivalence_test.go}), which load the same definitions from
 * {@code contracts/equivalence/definitions}. ObserveProducerIdentity remains managed-only and is refused by name on the applications (see
 * {@link TransactionVariantClientTest}).
 */
class TransactionVariantEquivalenceTest {
    private static final Path FIXTURES = Path.of("..", "remote-go", "contracts", "equivalence");
    private static final Path DEFINITIONS = FIXTURES.resolve("definitions");
    private static final Duration BOUND = Duration.ofMinutes(5);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);

    static final Catalogue.Reference PRODUCE_ATTEMPT = new Catalogue.Reference("transaction.produce-attempt", "authored");
    static final Catalogue.Reference PRODUCE_ATTEMPT_IN_TX = new Catalogue.Reference("transaction.produce-attempt-in-transaction", "authored");
    static final Catalogue.Reference COMMIT_SUCCEEDED = new Catalogue.Reference("transaction.commit-attempt-succeeded", "authored");
    static final Catalogue.Reference COMMIT_REFUSED = new Catalogue.Reference("transaction.commit-attempt-refused", "authored");
    static final Catalogue.Reference ABANDON_ABORT = new Catalogue.Reference("transaction.abandon-with-abort", "authored");

    private record Run(String file, Catalogue.Reference experiment, PortableScenario definition, Supplier<OperationBinding> binding) {}

    private static Supplier<OperationBinding> honest() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE); }
    private static Supplier<OperationBinding> unreported() { return () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)); }

    private static Map<String, PortableScenario> definitions() {
        var all = new LinkedHashMap<String, PortableScenario>();
        all.put("tx-produce-attempt", TransactionVariantExperiments.produceAttempt());
        all.put("tx-produce-attempt-in-transaction", TransactionVariantExperiments.produceAttemptInTransaction());
        all.put("tx-commit-attempt-succeeded", TransactionVariantExperiments.commitAttemptSucceeded());
        all.put("tx-commit-attempt-refused", TransactionVariantExperiments.commitAttemptRefusedThenAbandoned());
        all.put("tx-abandon-with-abort", TransactionVariantExperiments.abandonWithAbort());
        return all;
    }

    private static List<Run> runs() {
        var produce = TransactionVariantExperiments.produceAttempt();
        var inTx = TransactionVariantExperiments.produceAttemptInTransaction();
        var commitOk = TransactionVariantExperiments.commitAttemptSucceeded();
        var commitRefused = TransactionVariantExperiments.commitAttemptRefusedThenAbandoned();
        var abandon = TransactionVariantExperiments.abandonWithAbort();
        return List.of(
                new Run("tx-produce-attempt", PRODUCE_ATTEMPT, produce, honest()),
                new Run("tx-produce-attempt-unreported", PRODUCE_ATTEMPT, produce, unreported()),
                new Run("tx-produce-attempt-in-transaction", PRODUCE_ATTEMPT_IN_TX, inTx, honest()),
                new Run("tx-produce-attempt-in-transaction-unreported", PRODUCE_ATTEMPT_IN_TX, inTx, unreported()),
                new Run("tx-commit-attempt-succeeded", COMMIT_SUCCEEDED, commitOk, honest()),
                new Run("tx-commit-attempt-succeeded-unreported", COMMIT_SUCCEEDED, commitOk, unreported()),
                new Run("tx-commit-attempt-refused", COMMIT_REFUSED, commitRefused, honest()),
                new Run("tx-commit-attempt-refused-unreported", COMMIT_REFUSED, commitRefused, unreported()),
                new Run("tx-abandon-with-abort", ABANDON_ABORT, abandon, honest()),
                new Run("tx-abandon-with-abort-unreported", ABANDON_ABORT, abandon, unreported()));
    }

    @Test void theDefinitionsTheGoSubmissionLoadsAreTheOnesTheJavaBuildersProduce() throws IOException {
        boolean update = System.getenv("KESTREL_UPDATE_EQUIVALENCE") != null;
        for (var experiment : definitions().entrySet()) {
            var file = DEFINITIONS.resolve(experiment.getKey() + ".textproto");
            var text = DefinitionEncoder.authored(experiment.getValue()).toString();
            if (update) { Files.createDirectories(DEFINITIONS); Files.writeString(file, text); continue; }
            assertThat(file).as("the definition the Go submission loads: %s", file).exists();
            assertThat(Files.readString(file).replace("\r\n", "\n")).as("the Go submission loads what the Java builders produce (%s)", experiment.getKey()).isEqualTo(text);
        }
    }

    @Test void theJavaLocalBindingIsJudgedExactlyAsTheGoRemoteBindingIsForTheRemainingTransactionVariants() throws Exception {
        boolean update = System.getenv("KESTREL_UPDATE_EQUIVALENCE") != null;
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            for (var run : runs()) {
                var request = ExecutionRequest.of(run.definition()).on(target).policy(JUDGED).operations(run.binding().get());
                try (var started = kestrel.scenarios().start(request)) {
                    var result = started.await(BOUND);
                    var shape = RemoteBindingEquivalenceTest.shapeOf(
                            new RemoteBindingEquivalenceTest.Case(run.file(), run.experiment(), run.binding(), "", 0, false, ProbeFamilyEquivalenceTest.HAND_AUTHORED),
                            started, result);
                    var fixture = FIXTURES.resolve(run.file() + ".shape");
                    if (update) { Files.writeString(fixture, shape); continue; }
                    assertThat(fixture).as("the fixture both sides must produce: %s", run.file()).exists();
                    assertThat(shape).as("the Java local binding's outcome is the one the Go remote binding's is (%s)", run.file()).isEqualTo(Files.readString(fixture).replace("\r\n", "\n"));
                }
            }
        }
    }
}
