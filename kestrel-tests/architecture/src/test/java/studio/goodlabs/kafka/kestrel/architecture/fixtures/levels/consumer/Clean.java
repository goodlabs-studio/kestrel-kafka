// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.consumer;

import studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.authoring.Definition;
import studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.spi.ConsumerFacing;
import studio.goodlabs.kafka.kestrel.application.port.Spi;
import studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.spi.Port;

/** The legitimate uses: authoring and consumer-marked types are exposed, an spi type only where no caller sees it. */
public class Clean {
    private Port privateUse;

    Port packagePrivateUse() {
        return null;
    }

    public Definition authoring() {
        return null;
    }

    /** A declared gateway into the spi level: the one place a consumer signature may name an spi type. */
    @Spi
    public Port gateway(Port registered) {
        return registered;
    }

    public ConsumerFacing markedConsumer() {
        return null;
    }
}
