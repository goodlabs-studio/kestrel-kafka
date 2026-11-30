// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.service.TimeSource;

/**
 * Implemented by a session of a test double whose time a test controls: an {@link ObservationProbe} subscribed to it measures the
 * bounds of its waits on that clock. A real backend's session does not implement it, so its probes use the system clock.
 */
public interface ObservationClock {

    /** The clock the waits of a probe on this session are bounded on. */
    TimeSource observationTime();
}
