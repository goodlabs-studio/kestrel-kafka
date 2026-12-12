// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import studio.goodlabs.kafka.kestrel.application.port.Consumer;

/**
 * Where an observation subscription starts (ADR-0006). Positions are strict: a requested
 * position that has already been evicted fails the subscription at once with
 * {@link BackendError.ObservationLost}; it never silently starts from the oldest retained event.
 */
@Consumer
public sealed interface ReplayPosition {

    /** Deliver event {@code sequence}, then the ones after it, in order. Sequences start at 1. */
    record From(long sequence) implements ReplayPosition {
        public From {
            if (sequence < 1) {
                throw new IllegalArgumentException("sequences start at 1: " + sequence);
            }
        }
    }

    /**
     * The events recorded after the subscription is established. The backend fixes the position
     * at the same instant it registers the subscription with its recorder, so no event can be
     * recorded between reading the latest sequence and starting to deliver.
     */
    record Live() implements ReplayPosition {}

    static ReplayPosition from(long sequence) {
        return new From(sequence);
    }

    /** The first event of the session: {@code from(1)}. */
    static ReplayPosition startOfSession() {
        return new From(1);
    }

    static ReplayPosition live() {
        return new Live();
    }
}
