// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import java.util.List;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;

/**
 * What a caller that holds a session of the real Kafka backend can ask of it beyond the ports: the address of the witness
 * listener, and diagnostics of the interposer. They exist for an <em>independent</em> witness, which must read Kafka's
 * own state without passing through the interposer, and for a check that it did not. They are not a second control
 * surface: nothing here changes the cluster or a rule.
 */
public final class RealKafkaSessions {

    private RealKafkaSessions() {}

    /**
     * A bootstrap address on a listener whose advertised addresses never lead to the interposer. A client that uses it
     * is invisible to rules and to the session's events, however the cluster's metadata changes.
     *
     * @throws IllegalArgumentException if {@code session} is not a session of the real Kafka backend
     */
    public static String witnessBootstrap(ClusterSession session) {
        return of(session).witnessBootstrap();
    }

    /** The sequence of the last event the session recorded. */
    public static long lastRecordedSequence(ClusterSession session) {
        return of(session).lastRecordedSequence();
    }

    /** Every connection the interposer has accepted, in the order it accepted them. */
    public static List<ConnectionId> acceptedConnections(ClusterSession session) {
        return of(session).acceptedConnections();
    }

    /** How many requests were relayed without being decoded: their API or version is not one the interposer's parser knows. */
    public static int unattributedRequests(ClusterSession session) {
        return of(session).unattributedRequests();
    }

    /** The Kafka release the cluster reports, or {@code "unknown"}: never a guess. */
    public static String kafkaRelease(ClusterSession session) {
        return of(session).kafkaRelease();
    }

    /** The profile of the cluster, as the provisioner could establish it. */
    public static String effectiveProfile(ClusterSession session) {
        return of(session).effectiveProfile();
    }

    private static RealKafkaSession of(ClusterSession session) {
        if (session instanceof RealKafkaSession real) {
            return real;
        }
        throw new IllegalArgumentException("not a session of the real Kafka backend: " + session.getClass().getName());
    }
}
