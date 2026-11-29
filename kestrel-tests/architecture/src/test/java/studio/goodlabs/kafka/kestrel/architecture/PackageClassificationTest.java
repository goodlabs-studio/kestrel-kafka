// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * #114: the classification file is the one home of the designated public packages. It is read by
 * {@link PublicApiBoundary} (through {@link ArchitectureRulesTest}) and by {@code verifyDistribution}; this
 * test pins the semantics both rely on and shows that the real production packages are all classified.
 */
class PackageClassificationTest {

    private static final String K = "studio.goodlabs.kafka.kestrel.";

    private static final PackageClassification SAMPLE = PackageClassification.parse(List.of(
            "# a comment",
            "",
            "public " + K + "domain..",
            "public " + K + "bootstrap",
            "internal ..internal..",
            "internal " + K + "application.service.."));

    @Test
    void aPublicPatternClassifiesItsPackageAndThoseBelowIt() {
        assertThat(SAMPLE.classify(K + "domain")).isEqualTo(PackageClassification.Kind.PUBLIC);
        assertThat(SAMPLE.classify(K + "domain.event")).isEqualTo(PackageClassification.Kind.PUBLIC);
    }

    @Test
    void aPlainNameIsOnlyThatPackage() {
        assertThat(SAMPLE.classify(K + "bootstrap")).isEqualTo(PackageClassification.Kind.PUBLIC);
        assertThat(SAMPLE.classify(K + "bootstrap.sub")).isEqualTo(PackageClassification.Kind.UNCLASSIFIED);
    }

    @Test
    void internalWinsOverPublic() {
        assertThat(SAMPLE.classify(K + "domain.internal")).isEqualTo(PackageClassification.Kind.INTERNAL);
        assertThat(SAMPLE.classify(K + "application.service")).isEqualTo(PackageClassification.Kind.INTERNAL);
    }

    @Test
    void aPackageThatMatchesNothingIsUnclassified() {
        assertThat(SAMPLE.classify(K + "surprise")).isEqualTo(PackageClassification.Kind.UNCLASSIFIED);
    }

    @Test
    void aMalformedLineIsRefused() {
        assertThatThrownBy(() -> PackageClassification.parse(List.of("public")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PackageClassification.parse(List.of("friendly " + K + "x")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PackageClassification.parse(List.of("public " + K + "*")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void everyPackageOfTheModulesThatBecomePublishedArtifactsIsClassified() {
        PackageClassification classification = PackageClassification.ofRepository();
        // The published artifacts merge the domain, the application, the composition root, the compatibility
        // registry, the gRPC adapter and the JUnit adapter; the host is classified too (it is unpublished).
        // Test doubles, the contract suite and the architecture tests themselves are not part of any artifact.
        Set<String> unclassified = new TreeSet<>();
        for (JavaClass type : new ClassFileImporter()
                .withImportOption(new ImportOption.DoNotIncludeTests())
                .importPackages("studio.goodlabs.kafka.kestrel")) {
            String pkg = type.getPackageName();
            boolean notShipped = pkg.startsWith(K + "backends.inmemory")
                    || pkg.startsWith(K + "contract")
                    || pkg.startsWith(K + "architecture");
            if (!notShipped && classification.classify(pkg) == PackageClassification.Kind.UNCLASSIFIED) {
                unclassified.add(pkg);
            }
        }
        assertThat(unclassified)
                .as("packages of production modules that kestrel-dist/package-classification.txt does not classify")
                .isEmpty();
    }

    @Test
    void theFileDesignatesTheApiPackagesTheArchitectureRulesCheck() {
        PackageClassification classification = PackageClassification.ofRepository();
        assertThat(classification.patterns(PackageClassification.Kind.PUBLIC)).contains(
                K + "domain..", K + "application.port..", K + "bootstrap");
        assertThat(classification.patterns(PackageClassification.Kind.INTERNAL)).contains(
                "..internal..", "..wire..", "..application.service..");
    }
}
