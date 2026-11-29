// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.clean.api.internal;

import studio.goodlabs.kafka.kestrel.architecture.fixtures.clean.internal.Hidden;

/** Implementation inside a package that a broad selector also picks up: not public API, so free to use internals. */
public class Impl {
    public Hidden hidden() {
        return new Hidden();
    }
}
