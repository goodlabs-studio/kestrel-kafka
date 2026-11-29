// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.api;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.internal.Hidden;
import studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.internal.HiddenFailure;
import studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.support.PlainBase;
import studio.goodlabs.kafka.kestrel.architecture.fixtures.leaky.wire.Generated;

/** One deliberate violation per member, each named so a test can say which was missed. */
public class Leaks extends PlainBase {
    public Hidden fieldOfInternalType;
    protected Generated protectedFieldOfWireType;

    public Leaks(Hidden constructorParameter) {}

    public Hidden returnsInternal() {
        return null;
    }

    public void takesInternal(Hidden parameter) {}

    public List<Hidden> returnsInternalInAGeneric() {
        return null;
    }

    public Map<String, Optional<Hidden>> returnsInternalNested() {
        return null;
    }

    public void takesInternalInAWildcard(List<? extends Hidden> parameter) {}

    public Hidden[] returnsAnArrayOfInternal() {
        return null;
    }

    public void throwsInternal() throws HiddenFailure {}

    protected Generated protectedReturnsWire() {
        return null;
    }
}
