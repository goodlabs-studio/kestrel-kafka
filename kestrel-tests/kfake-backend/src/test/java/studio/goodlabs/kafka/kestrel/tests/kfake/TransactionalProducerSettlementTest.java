// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

/**
 * The settlement of a resolution that could not commit is bounded by the abort budget the resolution was given (#525, S24d): the native producer's own abort takes no deadline, so the
 * client ends the settlement with the budget and reports an abort that did not complete in time, instead of waiting for the producer-wide blocking limit.
 */
class TransactionalProducerSettlementTest {
    /** A producer whose commit is refused and whose abort completes only when released. */
    private static final class Stuck extends MockProducer<byte[], byte[]> {
        final CountDownLatch release = new CountDownLatch(1);
        final boolean completes;

        Stuck(boolean completes) { super(true, new ByteArraySerializer(), new ByteArraySerializer()); this.completes = completes; }

        @Override public void commitTransaction() { throw new KafkaException("the commit is refused"); }

        @Override public void abortTransaction() {
            if (completes) return;
            try { release.await(); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        }
    }

    @Test void theSettlementEndsWithTheAbortBudgetWhenTheAbortDoesNotComplete() {
        var producer = new Stuck(false);
        try (var client = new TransactionalProducerClient(producer)) {
            var resolution = client.resolve("t", 0, null, 0, 0, 200, true, 300);
            assertThat(resolution.committed()).isFalse();
            assertThat(resolution.commitAttempted()).isTrue();
            assertThat(resolution.commitError()).as("the commit was refused").isEqualTo(KafkaException.class.getName());
            assertThat(resolution.abortMillis()).as("the budget the resolution was given is kept for its settlement").isEqualTo(300);
            long started = System.nanoTime();
            var abortError = client.settle(resolution.abortMillis());
            var took = Duration.ofNanos(System.nanoTime() - started);
            assertThat(abortError).as("an abort that did not complete in time is reported as a timeout").isEqualTo(org.apache.kafka.common.errors.TimeoutException.class.getName());
            assertThat(took).as("the budget bounds the settlement").isBetween(Duration.ofMillis(250), Duration.ofSeconds(3));
        } finally {
            producer.release.countDown();
        }
    }

    @Test void anAbortThatCompletesWithinTheBudgetIsReportedAsCompleted() {
        try (var client = new TransactionalProducerClient(new Stuck(true))) {
            var resolution = client.resolve("t", 0, null, 0, 0, 200, false, 5000);
            assertThat(client.settle(resolution.abortMillis())).isEmpty();
        }
    }
}
