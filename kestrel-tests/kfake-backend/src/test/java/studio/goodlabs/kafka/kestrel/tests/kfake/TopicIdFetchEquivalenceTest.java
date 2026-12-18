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
 * The operation-family qualification of the Fetch addressed by an identity the application finds itself (#616), through the hand-authored experiment held in
 * {@link TopicIdFetchExperiments} and not registered in the catalogue. It runs with the team's consumer application ({@link ConsumerClientBinding}) through the public facade, honest,
 * with its receipts removed, reporting another identity than the cluster's, reporting a refused read as accepted and never sending the Fetch; the Go reference binding is held to the
 * same recorded runs ({@code workflows/topic_id_fetch_equivalence_test.go}), which load the same definition from {@code contracts/equivalence/definitions}.
 */
class TopicIdFetchEquivalenceTest {
    private static final Path FIXTURES = Path.of("..", "remote-go", "contracts", "equivalence");
    private static final Path DEFINITIONS = FIXTURES.resolve("definitions");
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
    static final Catalogue.Reference TOPIC_ID_FETCH = new Catalogue.Reference("fetch.topic-id-application-resolved", "authored");

    private record Run(String file, Catalogue.Reference experiment, PortableScenario definition, Supplier<OperationBinding> binding) {}

    private static Supplier<OperationBinding> honest() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE); }
    private static Supplier<OperationBinding> unreported() { return () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)); }
    private static Supplier<OperationBinding> foreign() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.REPORTS_A_FOREIGN_TOPIC_ID); }
    private static Supplier<OperationBinding> acceptsEverything() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.ACCEPTS_EVERY_READ); }
    private static Supplier<OperationBinding> sendsNothing() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.FETCHES_NOTHING); }

    private static Map<String, PortableScenario> definitions() {
        var all = new LinkedHashMap<String, PortableScenario>();
        all.put("topic-id-fetch-v16", TopicIdFetchExperiments.applicationResolvedFetch());
        return all;
    }

    private static List<Run> runs() {
        var fetch = TopicIdFetchExperiments.applicationResolvedFetch();
        return List.of(
                new Run("topic-id-fetch-v16", TOPIC_ID_FETCH, fetch, honest()),
                new Run("topic-id-fetch-v16-unreported", TOPIC_ID_FETCH, fetch, unreported()),
                new Run("topic-id-fetch-v16-foreign-identity", TOPIC_ID_FETCH, fetch, foreign()),
                new Run("topic-id-fetch-v16-accepts-every-read", TOPIC_ID_FETCH, fetch, acceptsEverything()),
                new Run("topic-id-fetch-v16-sends-nothing", TOPIC_ID_FETCH, fetch, sendsNothing()));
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

    @Test void theJavaLocalBindingIsJudgedExactlyAsTheGoRemoteBindingIsForTheFetchTheApplicationResolves() throws Exception {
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
