// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;

/**
 * Records, as generated evidence, the operation kinds whose source-verification contract test <em>passed</em> (S15): one simple class name per
 * line, appended to the file named by {@value #PROPERTY} (set by {@code :kestrel-adapters:kafka-actors:sourceVerification}, which removes the
 * file first so a stale one is never read). A failed, aborted or disabled test records nothing, so the file holds only kinds a passing test
 * claimed through {@link SourceVerifies}; the qualification report reads it to state, per revision, whether every kind of its plan is verified.
 * Registered by {@link SourceVerifies} itself, so a claim cannot be made without being recorded when it succeeds.
 */
final class SourceVerificationRecorder implements TestWatcher {
    static final String PROPERTY = "kestrel.sourceVerification.evidence";
    private static final Set<String> RECORDED = ConcurrentHashMap.newKeySet();

    @Override public void testSuccessful(ExtensionContext context) {
        var mark = context.getRequiredTestMethod().getAnnotation(SourceVerifies.class);
        if (mark == null) return;
        var file = System.getProperty(PROPERTY);
        if (file == null || file.isBlank()) return;
        var kinds = new TreeSet<String>();
        for (var kind : mark.value()) kinds.add(kind.getSimpleName());
        record(Path.of(file), kinds, RECORDED);
    }

    /** Appends the kinds {@code seen} does not hold yet; several forks of one build append to one file, and a kind listed twice is harmless to the reader. */
    static synchronized void record(Path file, Set<String> kinds, Set<String> seen) {
        var fresh = new TreeSet<String>();
        for (var kind : kinds) if (seen.add(kind)) fresh.add(kind);
        if (fresh.isEmpty()) return;
        try {
            Files.createDirectories(Optional.ofNullable(file.toAbsolutePath().getParent()).orElseThrow());
            Files.writeString(file, String.join("\n", fresh) + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot record source-verification evidence in " + file, e);
        }
    }
}
