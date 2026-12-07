// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

import java.util.Arrays;
import java.util.Objects;

/** An exact unsigned Kafka tag ID and immutable binary payload. The codec must prove it is unknown at the selected version. */
public record UnknownBodyTag(long id, byte[] payload) {
    public static final int MAX_PAYLOAD_BYTES = 128;
    public UnknownBodyTag {
        Objects.requireNonNull(payload, "payload");
        if (id < 0 || id > 0xffff_ffffL || payload.length > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("invalid body tag ID or payload size");
        }
        payload = payload.clone();
    }
    @Override public byte[] payload() { return payload.clone(); }
    @Override public boolean equals(Object other) {
        return other instanceof UnknownBodyTag that && id == that.id && Arrays.equals(payload, that.payload);
    }
    @Override public int hashCode() { return 31 * Long.hashCode(id) + Arrays.hashCode(payload); }
    @Override public String toString() { return "UnknownBodyTag[id=" + id + ", payload=" + payload.length + " bytes]"; }
}
