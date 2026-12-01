// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.bootstrap.BackendRegistry;
import studio.goodlabs.kafka.kestrel.host.internal.HostCore;
import studio.goodlabs.kafka.kestrel.host.internal.Verifier;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Host ownership regressions at the actual host command boundary, independent of gRPC scheduling. */
class HostShutdownTest {
    private static final String SECRET = "session-secret-for-tests-0123456789";

    @Test
    void shutdownSealsAdmissionAndReleasesAClusterThatReturnsAfterItsSnapshot() throws Exception {
        var backend = new ScriptedBackend();
        try (var registry = BackendRegistry.of(List.of(backend))) {
            var core = core(registry);
            var initial = core.create(core.validate(RemoteClient.create("initial", SECRET).build()));
            assertThat(initial.getCreateSession().hasOpened()).isTrue();
            backend.startEntered = new CountDownLatch(1);
            backend.startGate = new CountDownLatch(1);
            backend.closeEntered = new CountDownLatch(1);
            backend.closeGate = new CountDownLatch(1);
            var workers = Executors.newFixedThreadPool(2);
            try {
                var pending = workers.submit(() -> core.create(core.validate(RemoteClient.create("late", SECRET).build())));
                assertThat(backend.startEntered.await(10, TimeUnit.SECONDS)).isTrue();
                var closing = workers.submit(core::releaseAll);
                // Closing an already owned handle proves the ownership snapshot has been taken.
                assertThat(backend.closeEntered.await(10, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> core.create(core.validate(RemoteClient.create("new", SECRET).build())))
                        .isInstanceOf(io.grpc.StatusRuntimeException.class)
                        .satisfies(error -> assertThat(RemoteClient.kindOf((io.grpc.StatusRuntimeException) error))
                                .isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_INFRASTRUCTURE));
                assertThat(core.operationOfCreation("late").getState()).isEqualTo(RemoteProto.OperationState.PENDING);
                assertThat(core.create(core.validate(RemoteClient.create("initial", SECRET).build()))).isEqualTo(initial);
                backend.closeGate.countDown();
                backend.startGate.countDown();
                assertThat(pending.get(10, TimeUnit.SECONDS).getCreateSession().hasCancelled()).isTrue();
                closing.get(10, TimeUnit.SECONDS);
                assertThat(backend.open()).isZero();
                assertThat(core.operationOfCreation("late").getCreateSession().hasCancelled()).isTrue();
                assertThatThrownBy(() -> core.operationOfCreation("new")).isInstanceOf(io.grpc.StatusRuntimeException.class);
            } finally {
                backend.closeGate.countDown();
                backend.startGate.countDown();
                workers.shutdownNow();
                assertThat(workers.awaitTermination(20, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void failedReleaseIsReportedAndRetainsOwnershipForRetry() {
        var backend = new ScriptedBackend();
        try (var registry = BackendRegistry.of(List.of(backend))) {
            var core = core(registry);
            assertThat(core.create(core.validate(RemoteClient.create("initial", SECRET).build())).getCreateSession().hasOpened()).isTrue();
            backend.failClose = true;
            try {
                assertThatThrownBy(core::releaseAll).isInstanceOf(IllegalStateException.class)
                        .satisfies(error -> assertThat(error.getSuppressed()).isNotEmpty());
                assertThat(backend.open()).isEqualTo(1);
            } finally {
                backend.failClose = false;
            }
            core.releaseAll();
            assertThat(backend.open()).isZero();
        }
    }

    private static HostCore core(BackendRegistry registry) {
        return new HostCore(registry, Verifier.sha256Of(new byte[] {1}), HostLimits.defaults(), true, true, true, true, RunLimits.defaults());
    }
}
