// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

/**
 * The API levels (consolidation design 4, #525 S9): a consumer or authoring type never exposes an spi type, so an
 * ordinary consumer's signatures cannot reach an extension contract by accident. A level is the package's, unless the
 * type (or the type that encloses it) carries {@code @Spi} or {@code @Consumer}, which is how a mixed package is split.
 * The fixtures carry one deliberate violation per kind and the legitimate uses of the same types.
 */
@Tag("slice:S9")
class PublicApiLevelsTest {

    private static final String LEVELS = "studio.goodlabs.kafka.kestrel.architecture.fixtures.levels";

    private static final PackageClassification FIXTURES = PackageClassification.parse(List.of(
            "public-consumer " + LEVELS + ".consumer",
            "public-authoring " + LEVELS + ".authoring",
            "public-spi " + LEVELS + ".spi"));

    private static List<String> violations() {
        JavaClasses classes = new ClassFileImporter().importPackages(LEVELS);
        return PublicApiBoundary.levelRule(FIXTURES).evaluate(classes).getFailureReport().getDetails();
    }

    private static void assertDetected(List<String> violations, String member, String exposed) {
        assertThat(violations).as("violations of the level fixtures, for %s %s", member, exposed)
                .anyMatch(line -> line.contains(member) && line.contains(exposed));
    }

    @Test
    void aConsumerTypeThatExposesAnSpiTypeIsDetectedForEveryKindOfExposure() {
        List<String> violations = violations();
        String port = "levels.spi.Port";
        assertDetected(violations, "consumer.ExposesSpi.fieldOfSpiType has the type", port);
        assertDetected(violations, "consumer.ExposesSpi.returnsSpi returns", port);
        assertDetected(violations, "consumer.ExposesSpi.takesSpi takes", port);
        assertDetected(violations, "consumer.ExposesSpi.returnsSpiInAGeneric returns", port);
    }

    @Test
    void aTypeMarkedSpiInAConsumerPackageIsSpiAndSoIsItsNestedType() {
        List<String> violations = violations();
        assertDetected(violations, "consumer.ExposesSpi.returnsAMarkedSpiType returns", "levels.consumer.MarkedSpi");
        assertDetected(violations, "consumer.ExposesSpi.returnsANestedTypeOfAMarkedSpiType returns", "MarkedSpi$Nested");
    }

    @Test
    void anAuthoringTypeThatExposesAnSpiTypeIsDetected() {
        assertDetected(violations(), "authoring.ExposesSpi.authoringReturnsSpi returns", "levels.spi.Port");
    }

    @Test
    void legitimateUsesAreNotViolations() {
        assertThat(violations())
                .as("Clean uses an authoring type and a consumer-marked type, and an spi type only where no caller sees it;"
                        + " a type marked spi may expose spi types, and a method marked spi is a declared gateway")
                .noneMatch(line -> line.contains("consumer.Clean"))
                .noneMatch(line -> line.contains("gateway"))
                .noneMatch(line -> line.contains("consumer.MarkedSpi.port"));
    }

    @Test
    void theRepositoryHoldsNoConsumerOrAuthoringTypeThatExposesAnSpiType() {
        JavaClasses classes = new ClassFileImporter()
                .withImportOption(new ImportOption.DoNotIncludeTests())
                .importPackages("studio.goodlabs.kafka.kestrel");
        PublicApiBoundary.levelRule(PackageClassification.ofRepository()).check(classes);
    }
}
