// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------
package studio.goodlabs.kafka.kestrel.api;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioResult;
import static org.junit.jupiter.api.Assertions.*;

class RunHandleTest {
    @Test void waitTimeoutDoesNotCancelAndCancellationIsRetained() throws Exception {
        var entered=new CountDownLatch(1); var release=new CountDownLatch(1);
        var run=new RunHandle<WorkloadObservations>(TestProvenance.of(), progress->{
            entered.countDown();
            try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            return new ScenarioResult(new ScenarioOutcome.Passed(java.util.List.of()),Optional.empty());
        },()->null);
        run.start();
        try {
            assertTrue(entered.await(2,java.util.concurrent.TimeUnit.SECONDS));
            assertThrows(TimeoutException.class,()->run.await(Duration.ofMillis(10)));
            assertEquals(RunHandle.State.RUNNING,run.state());
            run.cancel();
            var result=run.await(Duration.ofSeconds(2));
            assertInstanceOf(ScenarioOutcome.Cancelled.class,result.scenario().outcome());
            assertSame(result,run.await(Duration.ofSeconds(1)));
        } finally { release.countDown(); run.close(); }
    }
}
