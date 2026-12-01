// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The lifecycle of a child process, against children that misbehave in the ways a sidecar might. */
@Timeout(120)
class ManagedProcessTest {

    private static final Duration STARTUP = Duration.ofSeconds(30);
    private static final ManagedProcess.Bounds QUICK =
            new ManagedProcess.Bounds(Duration.ofMillis(500), Duration.ofSeconds(3), Duration.ofSeconds(10));

    /** For children that are meant to leave on their own: a slow machine must not turn that into a forced stop. */
    private static final ManagedProcess.Bounds PATIENT =
            new ManagedProcess.Bounds(Duration.ofSeconds(30), Duration.ofSeconds(5), Duration.ofSeconds(10));

    private static ManagedProcess start(String mode) throws IOException {
        return ManagedProcess.start(StubChild.command(mode), "listening ", STARTUP, PATIENT);
    }

    /** The child has finished writing, so what follows is only its reaction to its owner letting go. */
    private static void awaitFlooded(ManagedProcess process) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
        while (!process.diagnostics().contains("flooded")) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the child never finished writing; its output: " + process.diagnostics());
            }
            Thread.sleep(50);
        }
    }

    @Test
    void aProcessThatSaysItIsReadyIsReturnedWithWhatItSaid() throws Exception {
        try (ManagedProcess process = start("obedient")) {
            assertThat(process.readyValue()).isEqualTo("127.0.0.1:1");
            assertThat(process.isAlive()).isTrue();
        }
    }

    @Test
    void closingTellsTheProcessToLeaveByEndingItsInputAndItLeavesOnItsOwn() throws Exception {
        ManagedProcess process = start("obedient");

        process.close();

        assertThat(process.isAlive()).isFalse();
        assertThat(process.terminatedForcibly()).as("it left when its input ended, nobody had to terminate it").isFalse();
        assertThat(process.diagnostics()).contains("bye");
    }

    @Test
    void interruptedOwnerStillConfirmsDeathAndDrainsOutput() throws Exception {
        ManagedProcess process = start("obedient");
        try {
            Thread.currentThread().interrupt();
            process.close();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(process.isAlive()).isFalse();
            assertThat(process.terminatedForcibly()).isFalse();
            assertThat(process.diagnostics()).contains("bye");
        } finally {
            Thread.interrupted();
            process.close();
        }
    }

    @Test
    void closingIsIdempotent() throws Exception {
        ManagedProcess process = start("obedient");

        process.close();
        process.close();

        assertThat(process.isAlive()).isFalse();
    }

    @Test
    void aProcessThatIgnoresItsOwnerLettingGoIsTerminatedWithinTheBoundsAndItIsReported() throws Exception {
        ManagedProcess process = ManagedProcess.start(StubChild.command("deaf"), "listening ", STARTUP, QUICK);
        long started = System.nanoTime();

        process.close();

        assertThat(process.isAlive()).isFalse();
        assertThat(process.terminatedForcibly()).isTrue();
        assertThat(Duration.ofNanos(System.nanoTime() - started))
                .as("shutdown is bounded however the process behaves")
                .isLessThan(QUICK.graceful().plus(QUICK.terminate()).plus(QUICK.kill()));
    }

    @Test
    void outputIsDrainedWhileTheProcessRunsSoAChattyProcessNeverBlocks() throws Exception {
        // 3 MB before it is ready would block it for ever on an unread pipe, so it could not be ready.
        try (ManagedProcess process = start("flood-before")) {
            assertThat(process.readyValue()).isEqualTo("127.0.0.1:1");
            assertThat(process.diagnostics().length()).as("what is kept is bounded").isLessThan(250 * 1003);
        }
    }

    @Test
    void outputAfterReadinessIsDrainedToo() throws Exception {
        ManagedProcess process = start("flood-after");
        awaitFlooded(process);

        process.close();

        // Had nobody read it, the process would be stuck writing and could never notice its input end.
        assertThat(process.terminatedForcibly()).isFalse();
        assertThat(process.isAlive()).isFalse();
    }

    @Test
    void aHugeUnbrokenLineBeforeReadinessCostsNoMoreMemoryThanAShortOne() throws Exception {
        // 200 MB with no newline: a reader that waits for the line holds it all, and this test JVM cannot.
        try (ManagedProcess process = start("longline-before")) {
            assertThat(process.readyValue()).isEqualTo("127.0.0.1:1");
            assertThat(process.diagnostics().lines().allMatch(line -> line.length() <= 1003)).isTrue();
            assertThat(process.diagnostics()).contains("yyyy...");
        }
    }

    @Test
    void aHugeUnbrokenLineAfterReadinessIsDrainedAndTheProcessStillLeavesOnItsOwn() throws Exception {
        ManagedProcess process = start("longline-after");
        awaitFlooded(process);

        process.close();

        assertThat(process.terminatedForcibly()).isFalse();
        assertThat(process.diagnostics().lines().allMatch(line -> line.length() <= 1003)).isTrue();
    }

    @Test
    void aProcessThatExitsBeforeItIsReadyFailsTheStartAndTheMessageCarriesItsOutput() {
        assertThatThrownBy(() -> start("crash"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("exited before it was ready")
                .hasMessageContaining("boom: cannot start");
    }

    @Test
    void aProcessThatIsNotReadyInTimeIsStoppedAndNothingIsLeftRunning() {
        Throwable failure = org.assertj.core.api.Assertions.catchThrowable(() ->
                ManagedProcess.start(StubChild.command("silent"), "listening ", Duration.ofMillis(500), QUICK));

        assertThat(failure).isInstanceOf(IOException.class).hasMessageContaining("was ready within");
        Matcher pid = Pattern.compile("the process (\\d+)").matcher(failure.getMessage());
        assertThat(pid.find()).isTrue();
        assertThat(ProcessHandle.of(Long.parseLong(pid.group(1))).map(ProcessHandle::isAlive).orElse(false))
                .as("the process that never became ready was stopped")
                .isFalse();
    }

    @Test
    void aProcessThatCannotBeStartedIsAnIoError() {
        assertThatThrownBy(() -> ManagedProcess.start(
                        java.util.List.of("no-such-executable-for-kestrel"), "listening ", STARTUP, QUICK))
                .isInstanceOf(IOException.class);
    }
}
