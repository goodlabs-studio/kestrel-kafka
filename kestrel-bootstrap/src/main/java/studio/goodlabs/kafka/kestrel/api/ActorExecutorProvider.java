// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;

/** Proposed managed-executor registration boundary. A locally installed provider owns no run resources.
 * Discovery and construction are pure; actual client I/O and cleanup belong to OperationBinding.Session.
 * One provider creates one fresh executor for a complete plan; the canonical runner still owns action order. */
public interface ActorExecutorProvider {
    /** Non-secret identity, stable for the lifetime of a registered provider. */
    record Reference(String id, String revision) {
        public Reference {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(revision, "revision");
            if (id.isBlank() || revision.isBlank()) throw new IllegalArgumentException("exact executor id and revision required");
        }
    }

    /** The actual client profile is a declaration, not proof of traffic or plan support. */
    record Descriptor(Reference reference, String description, ClientProfile clientProfile) {
        public Descriptor {
            Objects.requireNonNull(reference, "reference");
            Objects.requireNonNull(description, "description");
            Objects.requireNonNull(clientProfile, "clientProfile");
        }
    }

    /** Pure, immutable descriptor. It must match the profile of every executor this provider creates. */
    Descriptor descriptor();

    /** Fresh executor with no allocated clients, processes, sockets or backend. Thread-safe factory. */
    OperationBinding create();
}
