// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * The two orders of a cancel and the engine's own interrupt (the race that made a cancelled run end as an infrastructure error on a loaded machine): the
 * session may answer the engine that the run is cancelled before the interrupt of the run reaches the engine's thread, or after it. Either way the
 * engine's thread ends with the interrupt, never earlier, because a workload that ends before its run has seen the cancel is a workload that failed.
 * Nothing here sleeps: the test waits for the engine's thread to be parked, which is a state it reaches, and then does the next thing.
 */
class EngineWaitTest {
    private static final long BOUND = 60_000;

    private static final BindingMachine.Ending CANCELLED = new BindingMachine.Ending(BindingMachine.EndKind.CANCELLED, "the run was cancelled");

    private record Ran(Thread thread, AtomicReference<Throwable> ended, AtomicReference<BindingMachine.Resolved> answered, AtomicInteger told) {}

    private static Ran engine(CompletableFuture<BindingMachine.Resolved> command, boolean interruptedFirst) {
        var ended = new AtomicReference<Throwable>();
        var answered = new AtomicReference<BindingMachine.Resolved>();
        var told = new AtomicInteger();
        var thread = new Thread(() -> {
            if (interruptedFirst) Thread.currentThread().interrupt();
            try {
                answered.set(EngineWait.await(command, told::incrementAndGet, BOUND));
            } catch (Throwable t) {
                ended.set(t);
            }
        }, "engine");
        thread.setDaemon(true);
        return new Ran(thread, ended, answered, told);
    }

    /** Waits for the thread to reach {@code state} (or to have ended, which the assertions that follow then report). */
    private static void reaches(Thread thread, Thread.State state) {
        while (thread.getState() != state && thread.getState() != Thread.State.TERMINATED) Thread.onSpinWait();
    }

    @Test
    void theAnswerThatTheRunIsCancelledIsNotGivenBeforeTheEngineIsInterrupted() throws Exception {
        var command = new CompletableFuture<BindingMachine.Resolved>();
        var run = engine(command, false);
        run.thread.start();
        reaches(run.thread, Thread.State.WAITING); // waiting for the session's answer
        command.complete(new BindingMachine.Resolved.Ended(CANCELLED)); // the session decided first
        reaches(run.thread, Thread.State.TIMED_WAITING); // held, waiting for its own interrupt
        assertThat(run.thread.isAlive()).as("the engine's thread is held, not failed, while the run has not interrupted it").isTrue();
        assertThat(run.ended.get()).isNull();
        run.thread.interrupt(); // the run's cancel reaches the thread
        run.thread.join();
        assertThat(run.ended.get()).isInstanceOf(InterruptedException.class);
        assertThat(run.told.get()).as("the session was already told").isZero();
    }

    @Test
    void anEngineInterruptedBeforeTheSessionAnswersTellsTheSessionAndEndsAsInterrupted() throws Exception {
        var command = new CompletableFuture<BindingMachine.Resolved>();
        var run = engine(command, false);
        run.thread.start();
        reaches(run.thread, Thread.State.WAITING);
        run.thread.interrupt(); // the run's cancel reached the thread first
        run.thread.join();
        assertThat(run.ended.get()).isInstanceOf(InterruptedException.class);
        assertThat(run.told.get()).as("the session learns of the cancel from the engine's interrupt").isEqualTo(1);
    }

    @Test
    void anEngineAlreadyInterruptedWhenTheAnswerIsAlreadyThereEndsAsInterruptedAtOnce() throws Exception {
        var command = CompletableFuture.completedFuture((BindingMachine.Resolved) new BindingMachine.Resolved.Ended(CANCELLED));
        var run = engine(command, true);
        run.thread.start();
        run.thread.join();
        assertThat(run.ended.get()).isInstanceOf(InterruptedException.class);
    }

    @Test
    void anAnswerThatIsNotACancellationIsGivenAtOnce() throws Exception {
        var failed = new CompletableFuture<BindingMachine.Resolved>();
        failed.complete(new BindingMachine.Resolved.Ended(new BindingMachine.Ending(BindingMachine.EndKind.INFRASTRUCTURE, "binding lost")));
        var run = engine(failed, false);
        run.thread.start();
        run.thread.join();
        assertThat(run.ended.get()).isInstanceOf(IllegalStateException.class).hasMessage("binding lost");

        var broken = new CompletableFuture<BindingMachine.Resolved>();
        broken.completeExceptionally(new IllegalStateException("the machine met a defect"));
        var second = engine(broken, false);
        second.thread.start();
        second.thread.join();
        assertThat(second.ended.get()).isInstanceOf(IllegalStateException.class).hasMessage("the machine met a defect");

        var opened = CompletableFuture.completedFuture((BindingMachine.Resolved) new BindingMachine.Resolved.Opened());
        var third = engine(opened, false);
        third.thread.start();
        third.thread.join();
        assertThat(third.ended.get()).isNull();
        assertThat(third.answered.get()).isInstanceOf(BindingMachine.Resolved.Opened.class);
    }
}
