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
 * The operation-family qualification of the keyed Produce (#525, S24g), through the hand-authored experiments held in {@link KeyedExperiments} and not registered in the catalogue. Each
 * runs with the team's consumer application ({@link ConsumerClientBinding}) through the public facade, honest, with its receipts removed, reporting another partition than the one the
 * broker wrote, and reporting acknowledgements for records it never sent; the Go reference binding is held to the same recorded runs ({@code workflows/keyed_produce_equivalence_test.go}),
 * which load the same definitions from {@code contracts/equivalence/definitions}. The fixtures print the partition and offset of every record in the order it was sent: the default key
 * partitioner of the Java client and the one of franz-go hash the key alike, and a fixture that differed would say that they do not.
 */
class KeyedProduceEquivalenceTest {
    private static final Path FIXTURES = Path.of("..", "remote-go", "contracts", "equivalence");
    private static final Path DEFINITIONS = FIXTURES.resolve("definitions");
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
    static final Catalogue.Reference KEYED_PRODUCE = new Catalogue.Reference("keyed.produce", "authored");
    static final Catalogue.Reference KEYED_PRODUCE_NAMED_TOPIC = new Catalogue.Reference("keyed.produce-named-topic", "authored");

    private record Run(String file, Catalogue.Reference experiment, PortableScenario definition, Supplier<OperationBinding> binding) {}

    private static Supplier<OperationBinding> honest() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE); }
    private static Supplier<OperationBinding> unreported() { return () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)); }
    private static Supplier<OperationBinding> misplaced() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.REPORTS_A_WRONG_KEYED_PARTITION); }
    private static Supplier<OperationBinding> wrongTopic() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.PRODUCES_TO_THE_PRIMARY_TOPIC); }
    private static Supplier<OperationBinding> sendsNothing() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.SENDS_NO_KEYED_RECORDS); }

    private static Map<String, PortableScenario> definitions() {
        var all = new LinkedHashMap<String, PortableScenario>();
        all.put("keyed-produce", KeyedExperiments.keyedProduce());
        all.put("keyed-produce-named-topic", KeyedExperiments.keyedProduceNamedTopic());
        return all;
    }

    private static List<Run> runs() {
        var produce = KeyedExperiments.keyedProduce();
        var named = KeyedExperiments.keyedProduceNamedTopic();
        return List.of(
                new Run("keyed-produce", KEYED_PRODUCE, produce, honest()),
                new Run("keyed-produce-unreported", KEYED_PRODUCE, produce, unreported()),
                new Run("keyed-produce-wrong-partition", KEYED_PRODUCE, produce, misplaced()),
                new Run("keyed-produce-sends-nothing", KEYED_PRODUCE, produce, sendsNothing()),
                new Run("keyed-produce-named-topic", KEYED_PRODUCE_NAMED_TOPIC, named, honest()),
                new Run("keyed-produce-named-topic-unreported", KEYED_PRODUCE_NAMED_TOPIC, named, unreported()),
                new Run("keyed-produce-named-topic-wrong-topic", KEYED_PRODUCE_NAMED_TOPIC, named, wrongTopic()));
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

    @Test void theJavaLocalBindingIsJudgedExactlyAsTheGoRemoteBindingIsForTheKeyedProduce() throws Exception {
        boolean update = System.getenv("KESTREL_UPDATE_EQUIVALENCE") != null;
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            for (var run : runs()) {
                var request = ExecutionRequest.of(run.definition()).on(target).policy(JUDGED).operations(run.binding().get());
                try (var started = kestrel.scenarios().start(request)) {
                    var result = started.await(BOUND);
                    var shape = RemoteBindingEquivalenceTest.shapeOf(new RemoteBindingEquivalenceTest.Case(run.file(), run.experiment(), run.binding(), "", 0, false, ProbeFamilyEquivalenceTest.HAND_AUTHORED), started, result);
                    var fixture = FIXTURES.resolve(run.file() + ".shape");
                    if (update) { Files.writeString(fixture, shape); continue; }
                    assertThat(fixture).as("the fixture both sides must produce: %s", run.file()).exists();
                    assertThat(shape).as("the Java local binding's outcome is the one the Go remote binding's is (%s)", run.file()).isEqualTo(Files.readString(fixture).replace("\r\n", "\n"));
                }
            }
        }
    }
}
