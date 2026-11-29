// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import java.util.OptionalInt;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;

/**
 * How a backend's test class makes the backend handle offset commits, which the offset-commit fault contract
 * needs and the suite cannot do itself. For a real backend this is an unmodified Kafka consumer; for a double it
 * is whatever makes the double behave as that client would.
 */
public interface OffsetCommitTraffic {

    /** The sequence of the last event recorded for {@code session}, read after a stimulus has returned. */
    long lastRecordedSequence(ClusterSession session);

    /**
     * Has a consumer of {@code group}, assigned partition 0 of {@code contract-topic} and not a member of the
     * group, commit {@code offset} with one commit call, and returns what the client came to know. A client
     * retries a retriable error itself (the coordinator is not available, it is not the coordinator), so for
     * such an error the result is the acknowledgment of the retry, and the trace holds both requests.
     */
    CommitResult commit(ClusterSession session, String group, long offset);

    /** What a commit looked like from the client: acknowledged, failed with a Kafka error, or its connection was lost. */
    record CommitResult(boolean acknowledged, OptionalInt errorCode, boolean connectionLost) {
        public static CommitResult ok() {
            return new CommitResult(true, OptionalInt.empty(), false);
        }

        public static CommitResult error(int code) {
            return new CommitResult(false, OptionalInt.of(code), false);
        }

        public static CommitResult disconnected() {
            return new CommitResult(false, OptionalInt.empty(), true);
        }
    }
}
