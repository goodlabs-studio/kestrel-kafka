// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.identity;

import java.util.Objects;

/** A reference to a workload checkpoint by its name: the pause the steps and the typed plan share. Never an action, actor or witness. */
public record CheckpointRef(String name) {
    public CheckpointRef {
        Objects.requireNonNull(name, "checkpoint");
        if (!name.matches("[A-Za-z][A-Za-z0-9_-]{0,63}")) throw new IllegalArgumentException("invalid checkpoint name '" + name + "'");
    }

    public static CheckpointRef of(String name) { return new CheckpointRef(name); }

    @Override public String toString() { return name; }
}
