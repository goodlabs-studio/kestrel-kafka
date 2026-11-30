// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.determinism.ManualTimeSource;

/**
 * A wait of a probe is registered with every way it can end, so that a harness asking "is this thread blocked" is told the truth for a
 * thread that has been released and not yet scheduled. The ways are the condition it waits for, the real-time watchdog, and its
 * deadline having been reached on the clock it is measured on: the last is what a logical deadline is.
 */
class ObservationProbeReleaseConditionTest {

    @Test
    void aWaitIsReleasedWhenItsLogicalDeadlineIsReachedAndNotBefore() {
        ManualTimeSource time = new ManualTimeSource();
        long deadline = time.nanoTime() + Duration.ofSeconds(10).toNanos();
        BooleanSupplier released = ObservationProbe.releaseCondition(() -> false, () -> false, time, deadline);

        assertThat(released.getAsBoolean()).as("nothing has ended the wait").isFalse();
        time.advance(Duration.ofSeconds(10).minusNanos(1));
        assertThat(released.getAsBoolean()).as("the clock is a nanosecond short of the deadline").isFalse();
        time.advance(Duration.ofNanos(1));
        assertThat(released.getAsBoolean()).as("the logical deadline has been reached: the wait is over, whether or not its thread has run")
                .isTrue();
    }

    @Test
    void theConditionAndTheWatchdogReleaseAWaitBeforeItsDeadline() {
        ManualTimeSource time = new ManualTimeSource();
        long deadline = time.nanoTime() + Duration.ofSeconds(10).toNanos();

        AtomicBoolean condition = new AtomicBoolean();
        BooleanSupplier byCondition = ObservationProbe.releaseCondition(condition::get, () -> false, time, deadline);
        assertThat(byCondition.getAsBoolean()).isFalse();
        condition.set(true);
        assertThat(byCondition.getAsBoolean()).isTrue();

        AtomicBoolean watchdog = new AtomicBoolean();
        BooleanSupplier byWatchdog = ObservationProbe.releaseCondition(() -> false, watchdog::get, time, deadline);
        assertThat(byWatchdog.getAsBoolean()).isFalse();
        watchdog.set(true);
        assertThat(byWatchdog.getAsBoolean()).isTrue();
    }
}
