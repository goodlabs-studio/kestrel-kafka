// -- KESTREL License --------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- End KESTREL License ----------------------------------

package studio.goodlabs.kafka.kestrel.domain.outcome;

/** When a missing capability was discovered. */
public enum UnsupportedStage {
    /** Before any cluster was provisioned, from the backend's static capabilities and the requested configuration. */
    PREFLIGHT,
    /** After a session started, from what that session actually supports. */
    RUNTIME
}
