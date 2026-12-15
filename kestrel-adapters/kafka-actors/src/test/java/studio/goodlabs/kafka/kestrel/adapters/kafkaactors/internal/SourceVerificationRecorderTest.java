// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

/** The evidence of source verification is what passing contract tests claimed, recorded once, and nothing a failing or skipped test claimed. */
class SourceVerificationRecorderTest {
    @Test void aClaimIsRegisteredWithTheRecorderByTheMarkItself() {
        assertThat(SourceVerifies.class.getAnnotation(ExtendWith.class)).isNotNull();
        assertThat(SourceVerifies.class.getAnnotation(ExtendWith.class).value()).containsExactly(SourceVerificationRecorder.class);
    }

    @Test void aPassingClaimRecordsItsKindsOnceAndInOrder(@TempDir Path directory) throws IOException {
        var file = directory.resolve("evidence/source-verified-kinds.txt");
        var seen = new HashSet<String>();
        SourceVerificationRecorder.record(file, Set.of("Produce", "Open"), seen);
        SourceVerificationRecorder.record(file, Set.of("Open", "Close"), seen);
        assertThat(Files.readAllLines(file)).containsExactly("Open", "Produce", "Close");
    }

    /** Negative control: a test that does not pass is never reported to the recorder as successful, so the kind it claimed stays unrecorded. */
    @Test void aFailedOrAbortedOrDisabledClaimRecordsNothing(@TempDir Path directory) throws Exception {
        var file = directory.resolve("source-verified-kinds.txt");
        System.setProperty(SourceVerificationRecorder.PROPERTY, file.toString());
        try {
            var recorder = new SourceVerificationRecorder();
            recorder.testFailed(null, new AssertionError("the effect did not reach the peer"));
            recorder.testAborted(null, new RuntimeException("assumption"));
            recorder.testDisabled(null, java.util.Optional.of("disabled"));
            assertThat(file).doesNotExist();
        } finally {
            System.clearProperty(SourceVerificationRecorder.PROPERTY);
        }
    }
}
