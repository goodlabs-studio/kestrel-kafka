// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.consumer;

import java.util.List;
import studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.spi.Port;

/** One deliberate violation per member. */
public class ExposesSpi {
    public Port fieldOfSpiType;

    public Port returnsSpi() {
        return null;
    }

    public void takesSpi(Port parameter) {}

    public List<Port> returnsSpiInAGeneric() {
        return null;
    }

    public MarkedSpi returnsAMarkedSpiType() {
        return null;
    }

    public MarkedSpi.Nested returnsANestedTypeOfAMarkedSpiType() {
        return null;
    }
}
