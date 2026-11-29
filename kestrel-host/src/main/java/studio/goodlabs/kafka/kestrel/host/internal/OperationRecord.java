// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The retained record of one idempotency key: the canonical fingerprint of the request that owns it, and the operation as
 * it stands. It starts {@code PENDING} when the key is admitted, before the backend is called, and is settled once.
 */
final class OperationRecord {

    private final String key;
    private final String fingerprint;
    private volatile RemoteProto.Operation operation;

    OperationRecord(String key, String fingerprint) {
        this.key = key;
        this.fingerprint = fingerprint;
        this.operation = RemoteProto.Operation.newBuilder()
                .setIdempotencyKey(key)
                .setState(RemoteProto.OperationState.PENDING)
                .build();
    }

    String key() {
        return key;
    }

    String fingerprint() {
        return fingerprint;
    }

    RemoteProto.Operation operation() {
        return operation;
    }

    /** Records how the operation ended and returns it. */
    RemoteProto.Operation settle(RemoteProto.Operation.Builder outcome) {
        operation = outcome.setIdempotencyKey(key).build();
        return operation;
    }

    RemoteProto.Operation settle(RemoteProto.Operation settled) {
        operation = settled;
        return operation;
    }
}
