// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.api;

import studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.internal.Port;

/** Implementing an internal interface. */
public class ImplementsInternal implements Port<String> {
    @Override
    public String port() {
        return "";
    }
}
