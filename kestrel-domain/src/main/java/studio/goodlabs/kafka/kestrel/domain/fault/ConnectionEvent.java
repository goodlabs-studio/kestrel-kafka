// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

/**
 * Connection lifecycle events. Deliberately not a {@link RequestPhase}: a connection event
 * has no request and no applied state, so the two must not share a vocabulary. No rule can
 * be scoped to a connection event yet.
 */
public enum ConnectionEvent {
    OPENED,
    CLOSED
}
