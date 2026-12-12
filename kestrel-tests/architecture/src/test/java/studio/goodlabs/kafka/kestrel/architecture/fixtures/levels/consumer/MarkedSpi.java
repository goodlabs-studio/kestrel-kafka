// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.consumer;

import studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.spi.Port;
import studio.goodlabs.kafka.kestrel.application.port.Spi;

/** In a consumer package, and marked as spi: it is spi, so it may expose spi types and no consumer type may expose it. */
@Spi
public interface MarkedSpi {
    Port port();

    /** A nested type belongs to the level of its enclosing type. */
    interface Nested {}
}
