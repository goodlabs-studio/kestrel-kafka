// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.util.List;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;

/**
 * How a backend's test class makes the backend hold state a witness can read: records in the log of
 * {@code contract-topic}, partition 0, and the offset a consumer group committed for it. For a real backend
 * this is an unmodified Kafka client (a producer and a consumer that commits), so the state is the effect of
 * ordinary traffic and not of a test hook; for a double it is whatever makes the double hold the same state.
 */
public interface StateTraffic {

    /**
     * The sequence of the last event the backend has recorded for {@code session} (0 if none), read after a
     * stimulus has returned: the contracts compare it with the frontier of a witness taken afterwards.
     */
    long lastRecordedSequence(ClusterSession session);

    /**
     * Produces one record per key to {@code contract-topic}, partition 0, each keyed by the UTF-8 bytes of the
     * key, and returns once every one has been acknowledged.
     */
    void produceKeyed(ClusterSession session, List<String> keys);

    /**
     * Has a consumer of group {@code group} read {@code records} records from the start of
     * {@code contract-topic}, partition 0, and commit its position (the committed offset becomes {@code records}).
     * Returns once the commit has been acknowledged.
     */
    void consumeAndCommit(ClusterSession session, String group, int records);
}
