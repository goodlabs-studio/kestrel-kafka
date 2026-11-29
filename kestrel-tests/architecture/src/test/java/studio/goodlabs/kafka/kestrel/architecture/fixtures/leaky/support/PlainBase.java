// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.support;

import studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.internal.Hidden;

/** Not designated public API itself; what it exposes reaches callers only through a designated subclass. */
public class PlainBase {
    public Hidden inherited() {
        return new Hidden();
    }

    protected Hidden inheritedProtected() {
        return new Hidden();
    }
}
