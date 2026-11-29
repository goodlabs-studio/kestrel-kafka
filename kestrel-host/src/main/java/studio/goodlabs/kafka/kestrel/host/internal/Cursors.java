// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import com.google.protobuf.ByteString;
import java.nio.ByteBuffer;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;

/**
 * The opaque cursor of the remote API: the position of the next event to deliver (a version byte and the sequence).
 * Clients echo it and never read it; the encoding is the host's to change.
 */
final class Cursors {

    private static final byte VERSION = 1;

    private Cursors() {}

    static ByteString of(long nextSequence) {
        return ByteString.copyFrom(ByteBuffer.allocate(9).put(VERSION).putLong(nextSequence).array());
    }

    /** The cursor of a position; empty for the live position, which has no number. */
    static ByteString of(ReplayPosition position) {
        if (position instanceof ReplayPosition.From from) {
            return of(from.sequence());
        }
        return ByteString.EMPTY;
    }

    /** @throws IllegalArgumentException if the bytes are not a cursor this host issued */
    static long sequenceOf(ByteString cursor) {
        byte[] bytes = cursor.toByteArray();
        if (bytes.length != 9 || bytes[0] != VERSION) {
            throw new IllegalArgumentException("not a cursor this host issued");
        }
        long sequence = ByteBuffer.wrap(bytes, 1, 8).getLong();
        if (sequence < 1) {
            throw new IllegalArgumentException("not a cursor this host issued");
        }
        return sequence;
    }
}
