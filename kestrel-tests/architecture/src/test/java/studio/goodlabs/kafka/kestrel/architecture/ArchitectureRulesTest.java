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
     * Protobuf and gRPC live in the backend adapter and in the remote host (ADR-0017, "Changes it needs": a second slice
     * permitted to use them), and nowhere else; the host's generated types are as much a wire contract as the adapter's.
     */
    @ArchTest
    static final ArchRule only_the_grpc_adapter_and_the_host_touch_transport_types = noClasses()
            .that()
            .resideOutsideOfPackages("studio.goodlabs.kafka.kestrel.adapters.grpc..", "studio.goodlabs.kafka.kestrel.host..")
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

    /** The host is a driving adapter above the composition root: nothing of the core, the backends or the wiring may know it. */
    @ArchTest
    static final ArchRule nothing_depends_on_the_host = noClasses()
            .that()
            .resideOutsideOfPackage("studio.goodlabs.kafka.kestrel.host..")
            .should()
            .dependOnClassesThat()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.host..")
            .allowEmptyShould(true);

    /** The host drives the application through its ports and the composition root; it holds no backend, adapter or engine. */
    @ArchTest
    static final ArchRule the_host_drives_through_ports_and_the_composition_root = classes()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.host..")
            .should()
            .onlyDependOnClassesThat(JavaClass.Predicates.resideInAnyPackage(
                    "studio.goodlabs.kafka.kestrel.host..",
                    "studio.goodlabs.kafka.kestrel.domain..",
                    "studio.goodlabs.kafka.kestrel.application.port..",
                    "studio.goodlabs.kafka.kestrel.bootstrap",
                    "io.grpc..",
                    "com.google.protobuf..",
                    "com.google.rpc..",
                    "com.google.common..",
                    "javax.annotation..",
                    // The JDK's own cryptography: the keyed digest a write-only secret is reduced to in a request identity.
                    "javax.crypto..",
                    "java..")
            .or(JavaClass.Predicates.belongToAnyOf(
                    // The two backend-free application classes the host shares with the Java API instead of re-implementing:
                    // the external-run lifecycle and the definition validation. Nothing else of application.service is open.
                    studio.goodlabs.kafka.kestrel.application.service.ExternalWorkloadControl.class,
                    studio.goodlabs.kafka.kestrel.application.service.ScenarioValidation.class,
                    // The managed-execution contract the host shares with the Java API (consumer-SDK proposal, ADR-0022):
                    // one provider boundary, one registry and one driver, so the host never re-implements the runner.
                    studio.goodlabs.kafka.kestrel.api.ActorExecutor.class,
                    studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider.class,
                    studio.goodlabs.kafka.kestrel.api.ManagedExecutorRegistry.class,
                    studio.goodlabs.kafka.kestrel.api.ManagedActorExecution.class,
                    studio.goodlabs.kafka.kestrel.api.ExecutionTarget.class,
                    studio.goodlabs.kafka.kestrel.api.RunOptions.class)))
            .allowEmptyShould(true);

    /** A driving adapter drives the application through its ports; it holds no backend, transport or engine. */
    @ArchTest
    static final ArchRule the_junit_adapter_drives_through_ports_and_the_composition_root = classes()
            .that()
            .resideInAPackage("studio.goodlabs.kafka.kestrel.adapters.junit5..")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage(
                    "studio.goodlabs.kafka.kestrel.adapters.junit5..",
                    "studio.goodlabs.kafka.kestrel.domain..",
                    "studio.goodlabs.kafka.kestrel.application.port..",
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
     * slice would be a cycle through {@code bootstrap} that is not one.
     */
    private static final SliceAssignment TOP_LEVEL_WITH_EACH_ADAPTER_SEPARATE = new SliceAssignment() {
        private static final String ROOT = "studio.goodlabs.kafka.kestrel.";

        @Override
        public String getDescription() {
            return "top-level package, adapters one by one";
        }

        @Override
        public SliceIdentifier getIdentifierOf(JavaClass javaClass) {
            String name = javaClass.getPackageName();
            if (!name.startsWith(ROOT)) {
                return SliceIdentifier.ignore();
            }
            String[] parts = name.substring(ROOT.length()).split("[.]");
            return SliceIdentifier.of(parts[0].equals("adapters") && parts.length > 1 ? "adapters." + parts[1] : parts[0]);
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
