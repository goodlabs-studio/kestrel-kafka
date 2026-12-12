// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.authoring;

import studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.spi.Port;

/** Authoring exposes no spi type either. */
public class ExposesSpi {
    public Port authoringReturnsSpi() {
        return null;
    }
}
