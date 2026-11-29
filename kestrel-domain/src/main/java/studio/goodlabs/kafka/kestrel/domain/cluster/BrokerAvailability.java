// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

/**
 * Whether a broker that is a member of the cluster admits connections. It is independent of membership: an unavailable
 * or crashed broker keeps its endpoint, its logs, its leadership and what the cluster advertises, which is what
 * distinguishes it from {@link ClusterMutation.RemoveBroker}.
 */
public enum BrokerAvailability {
    /** The broker admits connections at its endpoint. */
    AVAILABLE,
    /** The broker has closed, in order, the connections it had admitted, and refuses new ones until it is restored. */
    UNAVAILABLE,
    /** As {@link #UNAVAILABLE}, but the admitted connections are reset (a simulated crash, not an orderly close). */
    CRASHED
}
