// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.api;

import studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.internal.Hidden;

/** Bounds that nothing else refers to, so only the declarations can reveal them. */
public class BoundedLeaks<T extends Hidden> {
    public <U extends Hidden> void operation() {}

    public <V extends Comparable<Hidden>> BoundedLeaks(V unrelated) {}

    public BoundedLeaks() {}
}
