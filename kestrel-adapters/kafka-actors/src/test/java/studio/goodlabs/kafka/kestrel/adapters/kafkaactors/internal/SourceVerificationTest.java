// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

/**
 * Source verification, the second of three separate statuses of an operation kind (the others: preflight admitted, and artifact
 * qualified by a run of the distributed artifact). The admitted kinds are derived from the sealed action permits and the admission
 * itself ({@link AdmittedOperationKinds}); the verified kinds are those a contract test marks with {@link SourceVerifies}. Nothing here
 * lists either set. An admitted kind that no contract test claims fails by name, so a new kind cannot be admitted without one; a claim
 * for a kind that is not admitted fails too, so a mark cannot outlive the admission it verified.
 */
@Tag("slice:S15")
class SourceVerificationTest {
    /** The kinds that some test in this package claims to verify, read from the marks on the test classes. */
    static Set<Class<?>> claimed() throws Exception {
        var claimed = new LinkedHashSet<Class<?>>();
        var directory = Path.of(SourceVerificationTest.class.getProtectionDomain().getCodeSource().getLocation().toURI())
                .resolve(SourceVerificationTest.class.getPackageName().replace('.', '/'));
        try (var files = Files.list(directory)) {
            for (var file : files.filter(f -> f.getFileName().toString().endsWith(".class")).toList()) {
                var name = file.getFileName().toString();
                var type = Class.forName(SourceVerificationTest.class.getPackageName() + "." + name.substring(0, name.length() - ".class".length()), false,
                        SourceVerificationTest.class.getClassLoader());
                for (var method : type.getDeclaredMethods()) {
                    var mark = method.getAnnotation(SourceVerifies.class);
                    if (mark != null) claimed.addAll(Set.of(mark.value()));
                }
            }
        }
        return claimed;
    }

    @Test void everyAdmittedOperationKindHasASourceVerificationTest() throws Exception {
        var admitted = AdmittedOperationKinds.admitted();
        assertFalse(admitted.isEmpty(), "no kind is admitted: the derivation from the catalogue found nothing to verify");
        var missing = new TreeSet<>(AdmittedOperationKinds.names(admitted));
        missing.removeAll(AdmittedOperationKinds.names(claimed()));
        assertTrue(missing.isEmpty(), "admitted operation kinds with no source-verification test (mark a contract test with @SourceVerifies): " + missing);
    }

    @Test void aClaimedKindIsAnAdmittedKind() throws Exception {
        var stale = new TreeSet<>(AdmittedOperationKinds.names(claimed()));
        stale.removeAll(AdmittedOperationKinds.names(AdmittedOperationKinds.admitted()));
        assertTrue(stale.isEmpty(), "source-verification tests claim kinds that admission no longer lets through: " + stale);
    }

    @Test void theDerivationFindsKindsOnlyAmongThePermittedActions() {
        assertTrue(AdmittedOperationKinds.universe().containsAll(AdmittedOperationKinds.admitted()));
        assertTrue(AdmittedOperationKinds.universe().size() > AdmittedOperationKinds.admitted().size(),
                "admission refuses some permitted kinds, so the universe is not the admitted set");
    }
}
