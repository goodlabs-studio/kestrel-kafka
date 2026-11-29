// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.time.Duration;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;

/**
 * How a backend's test class makes the backend handle a request that a hold will hold, and loses that request's
 * connection, which the hold contract needs and the suite cannot do itself (#125, #58). For a real backend this is
 * an unmodified Kafka client on a connection of its own; for a double it is whatever makes the double behave as that
 * client would.
 *
 * <p>A request is <em>started</em> and not awaited: a held request does not answer, so the client waits in the
 * background, and the contract decides when to look at what the client came to know.
 */
public interface HoldTraffic extends TrafficClock {

    /** The APIs a hold is driven on: the two whose effect a state witness can show. */
    enum Api {
        /** One record produced to {@code contract-topic}, partition 0: its effect is the partition's end offset. */
        PRODUCE(0),
        /**
         * One commit of {@link HoldTraffic#COMMIT_OFFSET} for {@link OffsetCommitFaultContract#GROUP}, by a consumer
         * that is assigned the partition and is not a member of the group: its effect is the group's committed offset.
         */
        OFFSET_COMMIT(8),
        /**
         * The commit of one transaction of one record to {@code contract-topic}, partition 0, by a transactional
         * producer of its own (D3-12): the transaction is begun and its record is acknowledged before the request, and
         * the request is the {@code EndTxn} that commits it. Its effect is the partition's last stable offset reaching
         * the end of the log (the record and the commit marker); an open transaction pins it at the transaction's
         * first record.
         */
        END_TXN(26);

        private final int key;

        Api(int key) {
            this.key = key;
        }

        /** The numeric Kafka API key. */
        public int key() {
            return key;
        }
    }

    /** The offset the commit of {@link Api#OFFSET_COMMIT} commits. */
    long COMMIT_OFFSET = 42;

    /** The sequence of the last event recorded for {@code session}, read after a stimulus has returned. */
    long lastRecordedSequence(ClusterSession session);

    /**
     * Starts one request of {@code api} on a connection of its own that no other request uses, and returns once it
     * has been sent, not once it was answered. The client then waits for the answer.
     */
    PendingRequest start(ClusterSession session, Api api);

    /** What a client knows about a request it has sent. */
    interface PendingRequest {

        /** What the client came to know, empty while it is still waiting. */
        Optional<Outcome> outcome();

        /** Waits for what the client comes to know; fails with an assertion if it learns nothing in {@code timeout}. */
        Outcome awaitOutcome(Duration timeout);

        /**
         * Loses the connection the request was sent on, abruptly and from the client's side (the client goes away),
         * and returns once the connection is closed. Afterwards the client's outcome is {@link Outcome#CONNECTION_LOST}.
         */
        void loseConnection();
    }

    /** What a client knows: it was acknowledged, its connection was lost, or it was told an error. */
    enum Outcome {
        ACKNOWLEDGED,
        CONNECTION_LOST,
        FAILED
    }
}
