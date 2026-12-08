// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.kafkaactors.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** One action budget is spent by what happened, so each nested request is given only what is left of it. The clock is driven by the test. */
class DeadlineTest {
    private final AtomicLong now = new AtomicLong();
    private void spend(long millis) { now.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis)); }

    @Test void aNestedRequestIsGivenOnlyWhatTheEarlierOnesLeft() throws Exception {
        var budget = new KafkaActorSession.Deadline(1_000, now::get);
        assertThat(budget.millis()).isEqualTo(1_000);
        spend(400);
        assertThat(budget.millis()).as("the second request of the same action").isEqualTo(600);
        spend(550);
        assertThat(budget.millis()).as("the third").isEqualTo(50);
    }

    @Test void aSpentBudgetIsAFailureNotAFreshAllowance() {
        var budget = new KafkaActorSession.Deadline(1_000, now::get);
        spend(1_000);
        assertThatThrownBy(budget::millis).isInstanceOf(TimeoutException.class);
        spend(5_000);
        assertThatThrownBy(budget::remaining).isInstanceOf(TimeoutException.class);
        assertThat(budget.left()).isZero();
    }

    @Test void aSubMillisecondRemainderIsStillARequestNotAZeroTimeout() throws Exception {
        var budget = new KafkaActorSession.Deadline(1_000, now::get);
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(1_000) - 10);
        assertThat(budget.millis()).as("a zero socket timeout would mean wait forever").isEqualTo(1);
    }
}
