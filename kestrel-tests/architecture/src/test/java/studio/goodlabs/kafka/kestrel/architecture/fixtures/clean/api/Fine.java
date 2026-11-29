// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.clean.api;

import java.util.List;
import studio.goodlabs.kafka.kestrel.architecture.fixtures.clean.internal.Hidden;

/** Uses internal types freely wherever a caller cannot see them. */
public final class Fine {
    private Hidden privateField = new Hidden();
    Hidden packageField;
    protected Hidden protectedFieldOfAFinalClass; // nobody can extend Fine, so no caller reaches it

    public Fine() {}

    Fine(Hidden packagePrivateConstructor) {}

    private Hidden privateMethod() {
        return privateField;
    }

    Hidden packageMethod(Hidden in) {
        return in;
    }

    protected List<Hidden> protectedMethodOfAFinalClass() {
        return List.of(privateMethod());
    }

    public String callsInternalCode() {
        return String.valueOf(new Hidden().self() == privateMethod());
    }
}
