// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.EvaluationResult;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The public API rule is only worth having if it bites. The fixtures under {@code fixtures.leaky} carry one
 * deliberate violation per kind of exposure, and {@code fixtures.clean} the legitimate uses of the same
 * types; each case here names the member, so a detection that stops working fails a named assertion.
 */
class PublicApiBoundaryTest {

    private static final String FIXTURES = "studio.goodlabs.kafka.kestrel.architecture.fixtures";
    private static final String LEAKY = FIXTURES + ".leaky";
    private static final String CLEAN = FIXTURES + ".clean";

    /** The fixtures have their own packages; these are the shapes of the repository's internal entries. */
    private static final String[] FIXTURE_INTERNAL = {"..internal..", "..wire..", "..application.service.."};

    private static List<String> violationsIn(String root, String designated) {
        JavaClasses classes = new ClassFileImporter().importPackages(root);
        EvaluationResult result = PublicApiBoundary.rule(FIXTURE_INTERNAL, designated).evaluate(classes);
        return result.getFailureReport().getDetails();
    }

    private static List<String> leaky() {
        return violationsIn(LEAKY, LEAKY + ".api");
    }

    private static void assertDetected(List<String> violations, String member, String exposed) {
        assertThat(violations).as("violations of the leaky fixtures, for %s %s", member, exposed)
                .anyMatch(line -> line.contains(member) && line.contains(exposed));
    }

    @Test
    void everyKindOfExposureOfAnInternalTypeIsDetected() {
        List<String> violations = leaky();
        String hidden = "leaky.internal.Hidden";
        assertDetected(violations, "Leaks.fieldOfInternalType has the type", hidden);
        assertDetected(violations, "Leaks.<init> takes", hidden);
        assertDetected(violations, "Leaks.returnsInternal returns", hidden);
        assertDetected(violations, "Leaks.takesInternal takes", hidden);
        assertDetected(violations, "Leaks.returnsInternalInAGeneric returns", hidden);
        assertDetected(violations, "Leaks.returnsInternalNested returns", hidden);
        assertDetected(violations, "Leaks.takesInternalInAWildcard takes", hidden);
        assertDetected(violations, "Leaks.returnsAnArrayOfInternal returns", hidden);
        assertDetected(violations, "Leaks.throwsInternal throws", "leaky.internal.HiddenFailure");
    }

    @Test
    void aWirePackageIsInternalToo() {
        List<String> violations = leaky();
        assertDetected(violations, "Leaks.protectedFieldOfWireType has the type", "leaky.wire.Generated");
        assertDetected(violations, "Leaks.protectedReturnsWire returns", "leaky.wire.Generated");
    }

    @Test
    void aServiceImplementationTypeIsInternalToo() {
        assertDetected(leaky(), "TakesAService.run takes", "leaky.application.service.Runner");
    }

    @Test
    void boundsOfDeclaredTypeParametersAreDetectedEvenWhenNothingElseUsesThem() {
        List<String> violations = leaky();
        assertDetected(violations, "BoundedLeaks declares T bounded by", "leaky.internal.Hidden");
        assertDetected(violations, "BoundedLeaks.operation declares U bounded by", "leaky.internal.Hidden");
        assertDetected(violations, "BoundedLeaks.<init> declares V bounded by", "leaky.internal.Hidden");
    }

    @Test
    void inheritedPublicApiCounts() {
        List<String> violations = leaky();
        assertDetected(violations, "Leaks (inherited from " + LEAKY + ".support.PlainBase).inherited returns",
                "leaky.internal.Hidden");
        assertDetected(violations, "Leaks (inherited from " + LEAKY + ".support.PlainBase).inheritedProtected returns",
                "leaky.internal.Hidden");
    }

    @Test
    void aSupertypeFromAnInternalPackageIsDetected() {
        List<String> violations = leaky();
        assertDetected(violations, "ExtendsInternal extends", "leaky.internal.Hidden");
        assertDetected(violations,
                "ExtendsInternal (inherited from " + LEAKY + ".internal.Hidden).hidden returns", "leaky.internal.Hidden");
        assertDetected(violations, "ImplementsInternal implements", "leaky.internal.Port");
    }

    @Test
    void internalTypesWhereNoCallerCanSeeThemAreNotViolations() {
        assertThat(violationsIn(CLEAN, CLEAN + ".api.."))
                .as("a private, package-private, final-class-protected or inaccessible use, or an implementation class"
                        + " in an internal subpackage that the selector also picks up")
                .isEmpty();
    }

    @Test
    void theRuleOnlyLooksAtTheDesignatedPackages() {
        assertThat(violationsIn(LEAKY, LEAKY + ".support"))
                .as("PlainBase is the only designated package, and it does expose Hidden")
                .anyMatch(line -> line.contains("PlainBase.inherited returns"))
                .noneMatch(line -> line.contains("Leaks."));
    }
}
