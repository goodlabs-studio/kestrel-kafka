// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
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
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ThrottleApi;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.WireThrottleProbe;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;

/**
 * The operation-family qualification of the ApiVersions probe and the exact throttle probe (#525, S21), through hand-authored experiments held in {@link ProbeExperiments} and not
 * registered in the catalogue: the family is qualified by what ran, and nothing is claimed for a catalogue recipe that also uses it. Each experiment runs with the team's consumer
 * application ({@link ConsumerClientBinding}, over raw protocol frames) through the public facade, an {@code ExecutionRequest} and an {@code OperationBinding}, honest, with its
 * receipts removed, answering wrongly, and sending nothing while reporting a plausible answer; the Go reference binding is held to the same recorded runs
 * ({@code workflows/probe_family_equivalence_test.go}), which load the same definitions from {@code contracts/equivalence/definitions}.
 */
class ProbeFamilyEquivalenceTest {
    private static final Path FIXTURES = Path.of("..", "remote-go", "contracts", "equivalence");
    private static final Path DEFINITIONS = FIXTURES.resolve("definitions");
    private static final Duration BOUND = Duration.ofMinutes(3);
    private static final RunPolicy JUDGED = RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
    static final String HAND_AUTHORED = "hand-authored experiment held in tests";
    static final Catalogue.Reference API_VERSIONS = new Catalogue.Reference("probe.api-versions", "authored");
    static final Catalogue.Reference THROTTLE = new Catalogue.Reference("probe.throttle-produce", "authored");
    static final Catalogue.Reference THROTTLE_FETCH = new Catalogue.Reference("probe.throttle-fetch", "authored");
    static final Catalogue.Reference THROTTLE_METADATA = new Catalogue.Reference("probe.throttle-metadata", "authored");
    static final Catalogue.Reference PROBE_PAIR = new Catalogue.Reference("probe.protocol-probe-pair", "authored");

    private record Run(String file, Catalogue.Reference experiment, PortableScenario definition, Supplier<OperationBinding> binding, String derivation) {}

    private static Supplier<OperationBinding> honest() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE); }
    private static Supplier<OperationBinding> unreported() { return () -> new UnreportingBinding(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE)); }
    private static Supplier<OperationBinding> wrong() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.REPORTS_A_WRONG_PROBE_ANSWER); }
    private static Supplier<OperationBinding> sendsNothing() { return () -> new ConsumerClientBinding(ConsumerClientBinding.Defect.PROBES_NOTHING); }

    private static List<Run> runs() {
        var versions = ProbeExperiments.apiVersions();
        var throttle = ProbeExperiments.throttle();
        var observedOnly = DerivedDefinitions.observedOnly(throttle);
        var fetch = ProbeExperiments.throttle(ThrottleApi.FETCH);
        var metadata = ProbeExperiments.throttle(ThrottleApi.METADATA);
        var derivedObservedOnly = HAND_AUTHORED + ", every answer observed only";
        var pair = ProbeExperiments.protocolProbe();
        return List.of(
                new Run("probe-api-versions", API_VERSIONS, versions, honest(), HAND_AUTHORED),
                new Run("probe-api-versions-unreported", API_VERSIONS, versions, unreported(), HAND_AUTHORED),
                new Run("probe-api-versions-wrong-range", API_VERSIONS, versions, wrong(), HAND_AUTHORED),
                new Run("probe-api-versions-sends-nothing", API_VERSIONS, versions, sendsNothing(), HAND_AUTHORED),
                new Run("probe-throttle-produce", THROTTLE, throttle, honest(), HAND_AUTHORED),
                new Run("probe-throttle-produce-unreported", THROTTLE, throttle, unreported(), HAND_AUTHORED),
                new Run("probe-throttle-produce-wrong-throttle", THROTTLE, throttle, wrong(), HAND_AUTHORED),
                new Run("probe-throttle-produce-sends-nothing", THROTTLE, throttle, sendsNothing(), HAND_AUTHORED),
                new Run("probe-throttle-produce-observed-only", THROTTLE, observedOnly, honest(), derivedObservedOnly),
                new Run("probe-throttle-produce-observed-only-unreported", THROTTLE, observedOnly, unreported(), derivedObservedOnly),
                new Run("probe-throttle-fetch", THROTTLE_FETCH, fetch, honest(), HAND_AUTHORED),
                new Run("probe-throttle-fetch-unreported", THROTTLE_FETCH, fetch, unreported(), HAND_AUTHORED),
                new Run("probe-throttle-fetch-wrong-throttle", THROTTLE_FETCH, fetch, wrong(), HAND_AUTHORED),
                new Run("probe-throttle-fetch-sends-nothing", THROTTLE_FETCH, fetch, sendsNothing(), HAND_AUTHORED),
                new Run("probe-throttle-fetch-observed-only", THROTTLE_FETCH, DerivedDefinitions.observedOnly(fetch), honest(), derivedObservedOnly),
                new Run("probe-throttle-fetch-observed-only-unreported", THROTTLE_FETCH, DerivedDefinitions.observedOnly(fetch), unreported(), derivedObservedOnly),
                new Run("probe-throttle-metadata", THROTTLE_METADATA, metadata, honest(), HAND_AUTHORED),
                new Run("probe-throttle-metadata-unreported", THROTTLE_METADATA, metadata, unreported(), HAND_AUTHORED),
                new Run("probe-throttle-metadata-wrong-throttle", THROTTLE_METADATA, metadata, wrong(), HAND_AUTHORED),
                new Run("probe-throttle-metadata-sends-nothing", THROTTLE_METADATA, metadata, sendsNothing(), HAND_AUTHORED),
                new Run("probe-throttle-metadata-observed-only", THROTTLE_METADATA, DerivedDefinitions.observedOnly(metadata), honest(), derivedObservedOnly),
                new Run("probe-throttle-metadata-observed-only-unreported", THROTTLE_METADATA, DerivedDefinitions.observedOnly(metadata), unreported(), derivedObservedOnly),
                new Run("probe-protocol-pair", PROBE_PAIR, pair, honest(), HAND_AUTHORED),
                new Run("probe-protocol-pair-unreported", PROBE_PAIR, pair, unreported(), HAND_AUTHORED),
                new Run("probe-protocol-pair-wrong-outcome", PROBE_PAIR, pair, wrong(), HAND_AUTHORED),
                new Run("probe-protocol-pair-sends-nothing", PROBE_PAIR, pair, sendsNothing(), HAND_AUTHORED));
    }

    /** The definition as the Go submission loads it: one file per experiment, written only by an explicit update and otherwise required to be exactly what the builders produce. */
    private static String definitionText(PortableScenario definition) { return DefinitionEncoder.authored(definition).toString(); }

    /** The cells the application does not build: another API, a version outside the built range, a route the cell is not performed by, and a tag the codec cannot carry exactly (an id of 2^31-1 or more). */
    private static List<PortableScenario> unsupportedCells() {
        return List.of(
                ProbeExperiments.protocolProbeCell(3, 12, studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute.ANY_BROKER, 65_000),
                ProbeExperiments.protocolProbeCell(0, 13, studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute.LEADER, 65_000),
                ProbeExperiments.protocolProbeCell(0, 9, studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute.CONNECTION_LOCAL, 65_000),
                ProbeExperiments.protocolProbeCell(18, 3, studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute.LEADER, 65_000),
                ProbeExperiments.protocolProbeCell(18, 3, studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProbeRoute.CONNECTION_LOCAL, 2_147_483_647L));
    }

    @Test void aProbeCellTheApplicationDoesNotBuildIsRefusedAtPreflightByNameAndNeverRunAsAnotherOperation() throws Exception {
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            for (var cell : unsupportedCells()) {
                var refusal = kestrel.scenarios().preflight(ExecutionRequest.of(cell).on(target).policy(JUDGED).operations(new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE))).refusalOutcome();
                assertThat(refusal).as("an unsupported cell is refused before anything is provisioned").isPresent();
                assertThat(refusal.get()).isInstanceOf(studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Unsupported.class);
                assertThat(((studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome.Unsupported) refusal.get()).detail()).contains("ProtocolProbePair");
            }
            // the invariant when the engine is not asked: the session refuses the cell by name before any connection is made, so nothing is sent in its place
            for (var cell : unsupportedCells()) {
                var plan = cell.actorPlan().orElseThrow();
                var pair = plan.operations().stream().filter(studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload.ProtocolProbePair.class::isInstance).findFirst().orElseThrow();
                var id = plan.actions().stream().filter(a -> a.action().equals(pair)).findFirst().orElseThrow().id();
                try (var session = new ConsumerClientBinding(ConsumerClientBinding.Defect.NONE).open(plan, new studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints(List.of("127.0.0.1:1")), null)) {
                    org.assertj.core.api.Assertions.assertThatThrownBy(() -> session.execute(id, pair)).isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("ProtocolProbePair");
                }
            }
        }
    }

    /** The exact throttle probe is one version per API (Produce v7, Fetch v12, Metadata v12): another version, or a record value on an API that sends none, is not a definition, so no application is ever asked for it. */
    @Test void aThrottleProbeOfAnotherVersionThanTheExactOneOrOfARecordOnAnAPIThatSendsNoneIsNotADefinition() {
        for (var api : ThrottleApi.values()) {
            int exact = api == ThrottleApi.PRODUCE ? 7 : 12;
            String value = api == ThrottleApi.PRODUCE ? "v" : "";
            assertThatCode(() -> new WireThrottleProbe("probe", api, 0, exact, value, 20_000)).as("%s at its exact version", api).doesNotThrowAnyException();
            for (int wrong : new int[] {exact - 1, exact + 1, 19 - exact})
                assertThatThrownBy(() -> new WireThrottleProbe("probe", api, 0, wrong, value, 20_000)).as("%s at version %d", api, wrong)
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("invalid exact throttle probe");
            if (api != ThrottleApi.PRODUCE)
                assertThatThrownBy(() -> new WireThrottleProbe("probe", api, 0, exact, "a record", 20_000)).as("%s sends no record", api).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test void theDefinitionsTheGoSubmissionLoadsAreTheOnesTheJavaBuildersProduce() throws IOException {
        boolean update = System.getenv("KESTREL_UPDATE_EQUIVALENCE") != null;
        for (var experiment : Map.of("probe-api-versions", ProbeExperiments.apiVersions(), "probe-throttle-produce", ProbeExperiments.throttle(),
                "probe-throttle-fetch", ProbeExperiments.throttle(ThrottleApi.FETCH),
                "probe-throttle-metadata", ProbeExperiments.throttle(ThrottleApi.METADATA), "probe-protocol-pair", ProbeExperiments.protocolProbe()).entrySet()) {
            var file = DEFINITIONS.resolve(experiment.getKey() + ".textproto");
            var text = definitionText(experiment.getValue());
            if (update) { Files.createDirectories(DEFINITIONS); Files.writeString(file, text); continue; }
            assertThat(file).as("the definition the Go submission loads: %s", file).exists();
            assertThat(Files.readString(file).replace("\r\n", "\n")).as("the Go submission loads what the Java builders produce (%s)", experiment.getKey()).isEqualTo(text);
        }
    }

    @Test void theJavaLocalBindingIsJudgedExactlyAsTheGoRemoteBindingIsForTheProbeFamilies() throws Exception {
        boolean update = System.getenv("KESTREL_UPDATE_EQUIVALENCE") != null;
        try (var sidecar = new SidecarProcess(0);
                var registry = BackendRegistry.of(List.of(new KfakeBackendProvider()));
                var kestrel = Kestrel.builder().sharedRegistry(registry).build()) {
            var target = new ExecutionTarget("kfake", Map.of("address", sidecar.address()));
            for (var run : runs()) {
                var request = ExecutionRequest.of(run.definition()).on(target).policy(JUDGED).operations(run.binding().get());
                try (var started = kestrel.scenarios().start(request)) {
                    var result = started.await(BOUND);
                    var shape = RemoteBindingEquivalenceTest.shapeOf(new RemoteBindingEquivalenceTest.Case(run.file(), run.experiment(), run.binding(), "", 0, false, run.derivation()), started, result);
                    var fixture = FIXTURES.resolve(run.file() + ".shape");
                    if (update) { Files.writeString(fixture, shape); continue; }
                    assertThat(fixture).as("the fixture both sides must produce: %s", run.file()).exists();
                    assertThat(shape).as("the Java local binding's outcome is the one the Go remote binding's is (%s)", run.file()).isEqualTo(Files.readString(fixture).replace("\r\n", "\n"));
                }
            }
        }
    }
}
