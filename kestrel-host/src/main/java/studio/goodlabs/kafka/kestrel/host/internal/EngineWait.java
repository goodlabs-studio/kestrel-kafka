// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;

/**
 * How the engine's thread learns the answer to its one command. The answer of a run that is being cancelled is not given to the engine before the
 * engine's own cancellation reaches it: a binding that ended its thread with an exception while the runner had not yet seen the cancel would be
 * read as a workload that failed (an infrastructure error), and the cancel that caused it would lose to its consequence. The session's ending is
 * therefore held until the engine's thread is interrupted, which the host does, always, when it admits a cancellation (the run's thread is
 * interrupted, the runner stops its actors); the hold is bounded only so that a defect can never leave the thread parked for ever.
 */
final class EngineWait {
    private EngineWait() {}

    static BindingMachine.Resolved await(CompletableFuture<BindingMachine.Resolved> future, Runnable interruptedBy, long holdMillis) throws Exception {
        BindingMachine.Resolved resolved;
        try {
            resolved = future.get();
        } catch (InterruptedException interrupted) {
            interruptedBy.run();
            throw interrupted;
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof Exception cause) throw cause;
            throw failed;
        }
        if (resolved instanceof BindingMachine.Resolved.Ended ended) throw ending(ended.ending(), holdMillis);
        return resolved;
    }

    private static Exception ending(BindingMachine.Ending ending, long holdMillis) throws InterruptedException {
        switch (ending.kind()) {
            case INFRASTRUCTURE: return new IllegalStateException(ending.detail());
            case INVALID: return new WorkloadDriver.Rejected(ending.detail());
            default:
                // CANCELLED and DEADLINE: wait for the interrupt that is on its way (a thread that is already interrupted ends the wait at once).
                try {
                    new CountDownLatch(1).await(holdMillis, TimeUnit.MILLISECONDS);
                } catch (InterruptedException interrupted) {
                    throw interrupted;
                }
                return new InterruptedException(ending.detail());
        }
    }
}
