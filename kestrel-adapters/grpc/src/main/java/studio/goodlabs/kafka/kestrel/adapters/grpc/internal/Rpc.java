// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

import io.grpc.Channel;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcBackendOptions;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.KestrelControlGrpc;

/** The channel and timeouts shared by a backend handle and its sessions, and the one place a failed call becomes a {@code BackendError}. */
public final class Rpc {

    private final Channel channel;
    private final GrpcBackendOptions options;
    private final java.util.function.BooleanSupplier ownerDead;

    public GrpcBackendOptions options() {
        return options;
    }

    public Rpc(Channel channel, GrpcBackendOptions options) {
        this(channel, options, () -> false);
    }

    public Rpc(Channel channel, GrpcBackendOptions options, java.util.function.BooleanSupplier ownerDead) {
        this.ownerDead = Objects.requireNonNull(ownerDead, "ownerDead");
        this.channel = Objects.requireNonNull(channel, "channel");
        this.options = Objects.requireNonNull(options, "options");
    }

    /** Process death is resource-release evidence only, not RPC or observation success. */
    public boolean confirmedOwnerDeath() { return ownerDead.getAsBoolean(); }

    /** One unary call with a fresh deadline. */
    public <T> T unary(String operation, Duration timeout, Function<KestrelControlGrpc.KestrelControlBlockingStub, T> call) {
        try {
            return call.apply(KestrelControlGrpc.newBlockingStub(channel).withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS));
        } catch (StatusRuntimeException e) {
            throw ControlErrors.toBackendError(e, operation);
        }
    }

    public <T> T unary(String operation, Function<KestrelControlGrpc.KestrelControlBlockingStub, T> call) {
        return unary(operation, options.callTimeout(), call);
    }

    /**
     * One mutating unary call (arming or disarming a rule, executing a mutation). It differs from
     * {@link #unary} only in what a failure means: the request may have reached the backend, so a failure that
     * does not say whether it took effect is a {@code BackendError.Unresolved}, not a timeout or a transport
     * failure (see {@link ControlErrors#toMutationError}).
     */
    public <T> T mutating(String operation, Function<KestrelControlGrpc.KestrelControlBlockingStub, T> call) {
        try {
            return call.apply(KestrelControlGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(options.callTimeout().toMillis(), TimeUnit.MILLISECONDS));
        } catch (StatusRuntimeException e) {
            throw ControlErrors.toMutationError(e, operation);
        }
    }

    public KestrelControlGrpc.KestrelControlStub async() {
        return KestrelControlGrpc.newStub(channel);
    }
}
