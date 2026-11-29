// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

import java.util.Objects;
import java.util.Set;

/**
 * What the workload's client selects, declared by the workload adapter before execution. A broker
 * profile cannot say this: a backend can present the consumer group protocol while the
 * workload's client never selects it. The profile is a <em>claim</em>, later checked against what
 * the client was observed doing (ADR-0007); it is not trusted for what happened on the wire.
 *
 * <p>A workload that declares nothing is {@link #undeclared()}, and every client requirement
 * against it is indeterminate.
 */
public record ClientProfile(boolean declared, String library, Set<ClientProtocolMode> selectedModes) {

    public ClientProfile {
        Objects.requireNonNull(library, "library");
        selectedModes = Set.copyOf(selectedModes);
        if (!declared && !selectedModes.isEmpty()) {
            throw new IllegalArgumentException("an undeclared client profile cannot select modes");
        }
    }

    public static ClientProfile undeclared() {
        return new ClientProfile(false, "", Set.of());
    }

    public static ClientProfile declared(String library, Set<ClientProtocolMode> selectedModes) {
        return new ClientProfile(true, library, selectedModes);
    }
}
