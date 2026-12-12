// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.codeUnits;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import com.tngtech.archunit.library.dependencies.SliceAssignment;
import com.tngtech.archunit.library.dependencies.SliceIdentifier;
import java.util.ArrayList;
import java.util.List;

/**
 * The dependency rule, enforced. Gradle module boundaries stop the wrong module being on a
 * classpath; these rules cover what Gradle cannot: which packages may use which.
 *
 * <p>Rules that select a package nothing occupies yet (generated protocol classes)
 * allow an empty selection, so they hold from day one and bite as soon as code appears.
 */
@AnalyzeClasses(packages = "studio.goodlabs.kafka.kestrel", importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureRulesTest {

    private static final String[] BACKEND_SPECIFIC = {
        "..kfake..", "..franz..", "..kmsg..", "com.twmb.."
    };

    private static final String[] TRANSPORT = {
        "io.grpc..", "com.google.protobuf..", "studio.goodlabs.kafka.kestrel.protocol.."
    };

    @ArchTest
    static final ArchRule domain_depends_on_the_jdk_only = classes()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.domain..")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage("studio.goodlabs.kafka.kestrel.domain..", "java..");

    @ArchTest
    static final ArchRule application_depends_on_domain_only = classes()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.application..")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage("studio.goodlabs.kafka.kestrel.application..", "studio.goodlabs.kafka.kestrel.domain..", "java..");

    @ArchTest
    static final ArchRule application_does_not_discover_backends = noClasses()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.application..")
            .or()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.domain..")
            .should()
            .dependOnClassesThat()
            .haveFullyQualifiedName("java.util.ServiceLoader")
            .because("backend discovery belongs to the composition root, studio.goodlabs.kafka.kestrel.bootstrap");

    /**
     * Protobuf and gRPC live in the backend adapter, in the remote host (ADR-0017, "Changes it needs": a second slice
     * permitted to use them) and in the shared definition codec (#525, O3: one canonical encoder and digest for the Java engine and
     * the host), and nowhere else; the host's generated types are as much a wire contract as the adapter's. The domain and the
     * application stay protobuf-free by the two rules above, and the composition root reaches the codec only through its
     * protobuf-free facade (the rule below).
     */
    @ArchTest
    static final ArchRule only_the_grpc_adapter_and_the_host_touch_transport_types = noClasses()
            .that()
            .resideOutsideOfPackages("studio.goodlabs.kafka.kestrel.adapters.grpc..", "studio.goodlabs.kafka.kestrel.host..",
                    "studio.goodlabs.kafka.kestrel.definition..")
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage(TRANSPORT)
            .allowEmptyShould(true)
            .because("protobuf and gRPC types are an infrastructure contract and never enter the core");

    /** The generated protobuf and gRPC classes, which live inside the adapter and nowhere else. */
    private static final String WIRE = "studio.goodlabs.kafka.kestrel.adapters.grpc.wire";

    private static final String HOST_WIRE = "studio.goodlabs.kafka.kestrel.host.wire";

    private static final ArchCondition<JavaCodeUnit> NOT_EXPOSE_GENERATED_TYPES =
            new ArchCondition<>("not expose generated wire types in their signature") {
                @Override
                public void check(JavaCodeUnit unit, ConditionEvents events) {
                    List<JavaClass> types = new ArrayList<>(unit.getRawParameterTypes());
                    if (unit instanceof JavaMethod method) {
                        types.add(method.getRawReturnType());
                    }
                    for (JavaClass type : types) {
                        if (type.getPackageName().startsWith(WIRE) || type.getPackageName().startsWith(HOST_WIRE)) {
                            events.add(SimpleConditionEvent.violated(unit, unit.getFullName() + " exposes " + type.getName()));
                        }
                    }
                }
            };

    @ArchTest
    static final ArchRule the_grpc_adapter_public_api_exposes_no_generated_types = codeUnits()
            .that()
            .areDeclaredInClassesThat()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.adapters.grpc")
            .and()
            .arePublic()
            .should(NOT_EXPOSE_GENERATED_TYPES)
            .allowEmptyShould(true)
            .because("callers of the adapter see only the application ports, never the wire types");

    @ArchTest
    static final ArchRule the_host_public_api_exposes_no_generated_types = codeUnits()
            .that()
            .areDeclaredInClassesThat()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.host")
            .and()
            .arePublic()
            .should(NOT_EXPOSE_GENERATED_TYPES)
            .allowEmptyShould(true)
            .because("a caller of the host starts it and reads its address; the consumer contract is the schema, not a Java type");

    /**
     * The packages whose types are stable public API (ADR-0008) and those that are implementation are
     * designated in one place, {@code kestrel-dist/package-classification.txt} (#114), which
     * {@code :kestrel-dist:verifyDistribution} reads too. Not {@code application.service}, the in-memory double
     * or anything in an {@code internal} package, which are implementation.
     */
    @ArchTest
    static final ArchRule public_api_exposes_no_internal_or_wire_type =
            PublicApiBoundary.rule(PackageClassification.ofRepository());
    /** The JUnit adapter is optional (ADR-0008): neither the core nor the composition root may depend on it or on JUnit. */
    @ArchTest
    static final ArchRule core_and_wiring_never_depend_on_junit_or_its_adapter = noClasses()
            .that()
            .resideInAnyPackage(
                    "studio.goodlabs.kafka.kestrel.domain..",
                    "studio.goodlabs.kafka.kestrel.application..",
                    "studio.goodlabs.kafka.kestrel.bootstrap..")
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("org.junit..", "org.opentest4j..", "studio.goodlabs.kafka.kestrel.adapters.junit5..");

    /**
     * The host is a driving adapter above the composition root: nothing of the core, the backends or the wiring may know it. Its
     * generated message classes are the one exception, and only for the shared definition codec that compiles them (next rule).
     */
    @ArchTest
    static final ArchRule nothing_depends_on_the_host = noClasses()
            .that()
            .resideOutsideOfPackage("studio.goodlabs.kafka.kestrel.host..")
            .should()
            .dependOnClassesThat(JavaClass.Predicates.resideInAPackage("studio.goodlabs.kafka.kestrel.host..")
                    .and(JavaClass.Predicates.resideOutsideOfPackage("studio.goodlabs.kafka.kestrel.host.wire..")))
            .allowEmptyShould(true);

    /** The generated consumer-API messages (the host's wire package) are used by the host and by the shared definition codec alone. */
    @ArchTest
    static final ArchRule only_the_host_and_the_definition_codec_use_the_generated_messages = noClasses()
            .that()
            .resideOutsideOfPackages("studio.goodlabs.kafka.kestrel.host..", "studio.goodlabs.kafka.kestrel.definition..")
            .should()
            .dependOnClassesThat()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.host.wire..")
            .allowEmptyShould(true);

    /**
     * The shared definition codec (#525, O3) depends inward on the domain and on the protobuf runtime, and on nothing else: no
     * application, no composition root, no transport (gRPC), no backend, no host.
     */
    @ArchTest
    static final ArchRule the_definition_codec_depends_on_the_domain_and_protobuf_only = classes()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.definition..")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage(
                    "studio.goodlabs.kafka.kestrel.definition..",
                    "studio.goodlabs.kafka.kestrel.domain..",
                    "studio.goodlabs.kafka.kestrel.host.wire..",
                    "com.google.protobuf..",
                    // The keyed digest a write-only secret is reduced to in an identity form.
                    "javax.crypto..",
                    "java..")
            .allowEmptyShould(true);

    /** The codec's protobuf-facing classes are internal: the composition root and the Java API see only the protobuf-free facade. */
    @ArchTest
    static final ArchRule only_the_host_uses_the_definition_codec_internals = noClasses()
            .that()
            .resideOutsideOfPackages("studio.goodlabs.kafka.kestrel.host..", "studio.goodlabs.kafka.kestrel.definition..")
            .should()
            .dependOnClassesThat()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.definition.internal..")
            .allowEmptyShould(true)
            .because("the facade studio.goodlabs.kafka.kestrel.definition exposes no protobuf type; the codec's internals do");

    @ArchTest
    static final ArchRule the_definition_facade_exposes_no_generated_types = codeUnits()
            .that()
            .areDeclaredInClassesThat()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.definition")
            .and()
            .arePublic()
            .should(NOT_EXPOSE_GENERATED_TYPES)
            .allowEmptyShould(true)
            .because("the Java engine asks for a digest in domain terms and never sees the wire form");

    /** The host drives the application through its ports and the composition root; it holds no backend, adapter or engine. */
    @ArchTest
    static final ArchRule the_host_drives_through_ports_and_the_composition_root = classes()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.host..")
            .should()
            .onlyDependOnClassesThat(JavaClass.Predicates.resideInAnyPackage(
                    "studio.goodlabs.kafka.kestrel.host..",
                    "studio.goodlabs.kafka.kestrel.definition..",
                    "studio.goodlabs.kafka.kestrel.domain..",
                    "studio.goodlabs.kafka.kestrel.application.port..",
                    "studio.goodlabs.kafka.kestrel.bootstrap",
                    // The spi composition root: the host is the one runnable composition that wires a backend to the application.
                    "studio.goodlabs.kafka.kestrel.api.spi",
                    "io.grpc..",
                    "com.google.protobuf..",
                    "com.google.rpc..",
                    "com.google.common..",
                    "javax.annotation..",
                    // The JDK's own cryptography: the keyed digest a write-only secret is reduced to in a request identity.
                    "javax.crypto..",
                    "java..")
            .or(JavaClass.Predicates.belongToAnyOf(
                    // The three backend-free application classes the host shares with the Java API instead of re-implementing:
                    // the external-run lifecycle, the definition validation and the composition (an extension under a declared slot,
                    // and a derivation; #525, S6, so Java and the host produce one definition and one digest). Nothing else of
                    // application.service is open.
                    studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl.class,
                    studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation.class,
                    studio.goodlabs.kafka.kestrel.application.service.ScenarioComposition.class,
                    // The managed-execution contract the host shares with the Java API (consumer-SDK proposal, ADR-0022):
                    // one provider boundary, one registry and one driver, so the host never re-implements the runner.
                    studio.goodlabs.kafka.kestrel.api.OperationBinding.class,
                    studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.class,
                    studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry.class,
                    studio.goodlabs.kafka.kestrel.api.ManagedActorExecution.class,
                    studio.goodlabs.kafka.kestrel.api.ExecutionTarget.class,
                    // The one structured preflight (#525, S4). docs/policy/ARCHITECTURE.md defines the remote API as access to "the same Java
                    // engine", and docs/ARCHITECTURE.md has the host map each command onto what the Java API uses, so the host answers
                    // PreflightRun by putting the decoded request to the very admission Kestrel.ScenarioAccess#preflight answers with, and a
                    // Java and a remote caller cannot judge a definition differently. It builds the request value and reads the answer; it
                    // holds no admission of its own. Exactly these five classes, as the managed contract above is shared, and nothing else of api.
                    studio.goodlabs.kafka.kestrel.api.Kestrel.class,
                    studio.goodlabs.kafka.kestrel.api.ExecutionRequest.class,
                    studio.goodlabs.kafka.kestrel.api.Draft.class,
                    studio.goodlabs.kafka.kestrel.api.ExternalWorkloadBinding.class,
                    studio.goodlabs.kafka.kestrel.api.Preflight.class)))
            .allowEmptyShould(true);

    /**
     * A driving adapter is a layer over the consumer facade (consolidation design 9, #525 S9): it reaches the engine only through
     * {@code Kestrel} and the consumer-level api, the ports and the registry, never through the spi composition root; it holds no backend,
     * transport or engine of its own.
     */
    @ArchTest
    static final ArchRule the_junit_adapter_is_a_layer_over_the_facade = classes()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.adapters.junit5..")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage(
                    "studio.goodlabs.kafka.kestrel.adapters.junit5..",
                    "studio.goodlabs.kafka.kestrel.domain..",
                    "studio.goodlabs.kafka.kestrel.application.port..",
                    "studio.goodlabs.kafka.kestrel.api",
                    "studio.goodlabs.kafka.kestrel.bootstrap",
                    "org.junit..",
                    "org.opentest4j..",
                    "java..");

    /** Native actor I/O is an optional driving adapter, not a second scenario engine. */
    @ArchTest
    static final ArchRule native_actor_adapter_depends_only_on_the_consumer_contract_and_kafka_client = classes()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.adapters.kafkaactors..")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage("studio.goodlabs.kafka.kestrel.adapters.kafkaactors..",
                    "studio.goodlabs.kafka.kestrel.domain..", "studio.goodlabs.kafka.kestrel.api..",
                    "org.apache.kafka..", "java..");

    @ArchTest
    static final ArchRule core_never_references_a_specific_simulator = noClasses()
            .that()
            .resideInAnyPackage(
                    "studio.goodlabs.kafka.kestrel.domain..", "studio.goodlabs.kafka.kestrel.application..")
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage(BACKEND_SPECIFIC);

    @ArchTest
    static final ArchRule core_does_not_know_implementations = noClasses()
            .that()
            .resideInAnyPackage(
                    "studio.goodlabs.kafka.kestrel.domain..", "studio.goodlabs.kafka.kestrel.application..")
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage(
                    "studio.goodlabs.kafka.kestrel.backends..", "studio.goodlabs.kafka.kestrel.adapters..", "studio.goodlabs.kafka.kestrel.bootstrap..");

    @ArchTest
    static final ArchRule backends_do_not_depend_on_wiring_or_adapters = noClasses()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.backends..")
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("studio.goodlabs.kafka.kestrel.bootstrap..", "studio.goodlabs.kafka.kestrel.adapters..")
            .allowEmptyShould(true);

    /**
     * The top-level packages, with each adapter as a slice of its own: a driving adapter (JUnit, ADR-0008) sits
     * above the composition root and a driven one (the compatibility registry) below it, so "adapters" as a single
     * slice would be a cycle through {@code bootstrap} that is not one. The consumer API's generated messages
     * ({@code host.wire}) are a slice of their own too: they depend on nothing of KESTREL, and both the host and the shared definition
     * codec (#525) use them, so counting them with the host would make the codec and the host one cycle that is not one.
     */
    private static final SliceAssignment TOP_LEVEL_WITH_EACH_ADAPTER_SEPARATE = new SliceAssignment() {
        private static final String ROOT = "studio.goodlabs.kafka.kestrel.";

        @Override
        public String getDescription() {
            return "top-level package, adapters and the generated messages one by one";
        }

        @Override
        public SliceIdentifier getIdentifierOf(JavaClass javaClass) {
            String name = javaClass.getPackageName();
            if (!name.startsWith(ROOT)) {
                return SliceIdentifier.ignore();
            }
            String[] parts = name.substring(ROOT.length()).split("[.]");
            boolean separate = parts.length > 1 && (parts[0].equals("adapters") || parts[0].equals("host") && parts[1].equals("wire"));
            return SliceIdentifier.of(separate ? parts[0] + "." + parts[1] : parts[0]);
        }
    };

    @ArchTest
    static final ArchRule top_level_packages_are_free_of_cycles = slices()
            .assignedFrom(TOP_LEVEL_WITH_EACH_ADAPTER_SEPARATE)
            .should()
            .beFreeOfCycles();

    @ArchTest
    static final ArchRule domain_packages_are_free_of_cycles = slices()
            .matching("studio.goodlabs.kafka.kestrel.domain.(*)..")
            .should()
            .beFreeOfCycles();

    @ArchTest
    static final ArchRule application_packages_are_free_of_cycles = slices()
            .matching("studio.goodlabs.kafka.kestrel.application.(*)..")
            .should()
            .beFreeOfCycles();
}
