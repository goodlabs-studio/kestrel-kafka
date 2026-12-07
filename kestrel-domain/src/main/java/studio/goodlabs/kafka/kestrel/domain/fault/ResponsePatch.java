// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

import java.util.Objects;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;

/**
 * One typed change to what the genuine response of a request <em>reports</em> (ADR-0015 amendment, "typed response patches"). A
 * patch never changes the cluster, the protocol encoding or the delivery of the answer: native state, representation and
 * transport stay independent. The set is closed and each operation is typed to the response it edits; there is no callback and
 * no general patch language. A patched response is structurally valid and may be deliberately inconsistent (a leader the brokers
 * do not list); a malformed encoding is a wire fault, not a patch. The API an operation applies to is the rule's: a broker patch
 * of a Produce answer is refused naming {@code fault.before-send.patch.api-0.drop-broker}, never ignored.
 */
public sealed interface ResponsePatch {

    /** A stable kebab-case name for the operation, used in capability ids. */
    String kind();

    /** A Metadata answer that omits the broker; the partitions that name it as leader are left as they are. */
    record DropBroker(int broker) implements ResponsePatch {
        @Override
        public String kind() {
            return "drop-broker";
        }
    }

    /** A Metadata answer that reports the broker at another host and port. */
    record RewriteBroker(int broker, String host, int port) implements ResponsePatch {
        public RewriteBroker {
            Objects.requireNonNull(host, "host");
            if (host.isBlank()) {
                throw new IllegalArgumentException("a host is not blank");
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("a port is between 1 and 65535: " + port);
            }
        }

        @Override
        public String kind() {
            return "rewrite-broker";
        }
    }

    /** A Metadata answer that reports another leader for a partition (the leader epoch is left as it is). */
    record SetPartitionLeader(String topic, int partition, int leader) implements ResponsePatch {
        public SetPartitionLeader {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank() || partition < 0) {
                throw new IllegalArgumentException("a patch names a topic and a non-negative partition");
            }
        }

        @Override
        public String kind() {
            return "set-leader";
        }
    }

    /**
     * A Metadata answer that reports other replicas and in-sync replicas for a partition: a follower that appears in the sets a client
     * reads. The leader, the log and the brokers are untouched; a replica the cluster does not have is a deliberate inconsistency.
     */
    record SetPartitionReplicas(String topic, int partition, java.util.List<Integer> replicas, java.util.List<Integer> isr)
            implements ResponsePatch {
        public SetPartitionReplicas {
            Objects.requireNonNull(topic, "topic");
            replicas = java.util.List.copyOf(replicas);
            isr = java.util.List.copyOf(isr);
            if (topic.isBlank() || partition < 0 || replicas.isEmpty()) {
                throw new IllegalArgumentException("a patch names a topic, a non-negative partition and at least one replica");
            }
        }

        @Override
        public String kind() {
            return "set-partition-replicas";
        }
    }

    /**
     * An answer that reports an error for a partition (for example LEADER_NOT_AVAILABLE in Metadata). The rule's API says which
     * answer: Metadata, Fetch (the partition's error beside its watermarks and records) or Produce (one entity of a multi-topic
     * answer is rewritten and the others, and what the cluster stored, are as they were).
     */
    record SetPartitionError(String topic, int partition, KafkaErrorCode error) implements ResponsePatch {
        public SetPartitionError {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(error, "error");
            if (topic.isBlank() || partition < 0) {
                throw new IllegalArgumentException("a patch names a topic and a non-negative partition");
            }
        }

        @Override
        public String kind() {
            return "set-partition-error";
        }
    }

    /**
     * A frame-level fault: the answer is written, but not as the broker meant it. Unlike the other operations it does not edit the
     * decoded response; it spoils the encoded frame, so it is the only patch of its rule. A frame with a wrong correlation id or a
     * garbage body is a complete frame and is recorded as the response of its request; a truncated frame is never recorded as a
     * response, and the connection it was cut on is lost with the fault as its cause.
     */
    record CorruptFrame(Mode mode, java.util.OptionalInt keepBytes) implements ResponsePatch {
        /** The most bytes a truncation may keep. */
        public static final int MAX_KEEP_BYTES = 1 << 20;

        /** How the frame is spoiled. */
        public enum Mode {
            /** The correlation id is not the request's: the client cannot match the answer to anything. */
            WRONG_CORRELATION_ID("wrong-correlation-id"),
            /** The frame has the length and correlation id it should, and a body that is not a response. */
            GARBAGE_BODY("garbage-body"),
            /**
             * Only the first half of the frame is written, and the connection is lost; with {@code keepBytes}, exactly that many bytes of
             * the frame (its 4-byte length prefix included), and never the whole frame: a value at or past its length cuts it one byte short.
             */
            TRUNCATE("truncate");

            private final String kind;

            Mode(String kind) {
                this.kind = kind;
            }

            public String kind() {
                return kind;
            }
        }

        public CorruptFrame {
            Objects.requireNonNull(mode, "mode");
            Objects.requireNonNull(keepBytes, "keepBytes");
            if (keepBytes.isPresent()) {
                if (mode != Mode.TRUNCATE) {
                    throw new IllegalArgumentException("keep bytes belongs to a truncation only: " + mode);
                }
                if (keepBytes.getAsInt() < 1 || keepBytes.getAsInt() > MAX_KEEP_BYTES) {
                    throw new IllegalArgumentException("a truncation keeps 1 to " + MAX_KEEP_BYTES + " bytes: " + keepBytes.getAsInt());
                }
            }
        }

        /** A frame spoiled as {@code mode} says, at the backend's own boundary for a truncation. */
        public CorruptFrame(Mode mode) {
            this(mode, java.util.OptionalInt.empty());
        }

        /** A frame cut after {@code bytes} bytes, its length prefix included. Needs {@code ...patch.api-N.truncate.keep-bytes}. */
        public static CorruptFrame truncateKeeping(int bytes) {
            return new CorruptFrame(Mode.TRUNCATE, java.util.OptionalInt.of(bytes));
        }

        @Override
        public String kind() {
            return mode.kind();
        }
    }

    /**
     * Keeps the genuine response of the matched request under a name, whole as it is encoded, and delivers it unchanged. Capture is
     * explicit: nothing is captured unless a rule says so, arming a rule puts no request to the cluster, and the capture is recorded
     * (the rule's FaultApplied, caused by the request) so a run can say it happened. The only patch of its rule.
     */
    record CaptureResponse(String snapshot) implements ResponsePatch {
        public CaptureResponse {
            Objects.requireNonNull(snapshot, "snapshot");
            if (snapshot.isBlank()) {
                throw new IllegalArgumentException("a capture names its snapshot");
            }
        }

        @Override
        public String kind() {
            return "capture-response";
        }
    }

    /**
     * Answers the matched request with the snapshot of that name instead of its genuine response, under the request's own correlation
     * id. The request is handled natively first, so the cluster moves on and only what the client is told is stale. A snapshot that
     * was never captured, or that answers another API or version, cannot be replayed: the genuine response is written and the
     * session fails. The only patch of its rule.
     */
    record ReplayResponse(String snapshot) implements ResponsePatch {
        public ReplayResponse {
            Objects.requireNonNull(snapshot, "snapshot");
            if (snapshot.isBlank()) {
                throw new IllegalArgumentException("a replay names its snapshot");
            }
        }

        @Override
        public String kind() {
            return "replay-response";
        }
    }

    /**
     * FindCoordinator: the error reported for one coordinator key. From version 4 an answer has one entry per key, so only the
     * entry of {@code key} changes and the others are as the cluster answered; before it the one answer carries the error.
     * Where the coordinator really is, and the group, are the cluster's own and untouched.
     */
    record SetCoordinatorError(String key, KafkaErrorCode error) implements ResponsePatch {
        public SetCoordinatorError {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(error, "error");
            if (key.isBlank()) {
                throw new IllegalArgumentException("a patch names a coordinator key");
            }
        }

        @Override
        public String kind() {
            return "set-coordinator-error";
        }
    }

    /**
     * Fetch: the high watermark reported for one partition (a truncating election makes a consumer see a watermark below
     * its position). The records, the log and the cluster are untouched.
     */
    record SetHighWatermark(String topic, int partition, long offset) implements ResponsePatch {
        public SetHighWatermark {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank() || partition < 0) {
                throw new IllegalArgumentException("a patch names a topic and a non-negative partition");
            }
        }

        @Override
        public String kind() {
            return "set-high-watermark";
        }
    }

    /**
     * Fetch (version 11 and later): the replica a client is told to read one partition from (KIP-392). The log and the leader are
     * untouched; it is a hint a consumer may follow.
     */
    record SetPreferredReadReplica(String topic, int partition, int replica) implements ResponsePatch {
        public SetPreferredReadReplica {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank() || partition < 0 || replica < 0) {
                throw new IllegalArgumentException("a patch names a topic, a non-negative partition and a broker");
            }
        }

        @Override
        public String kind() {
            return "set-preferred-read-replica";
        }
    }

    /** Fetch: the last stable offset reported for one partition; the records, the log and the cluster are untouched. */
    record SetLastStableOffset(String topic, int partition, long offset) implements ResponsePatch {
        public SetLastStableOffset {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank() || partition < 0) {
                throw new IllegalArgumentException("a patch names a topic and a non-negative partition");
            }
        }

        @Override
        public String kind() {
            return "set-last-stable-offset";
        }
    }

    /**
     * A Metadata answer that reports an error for a whole topic, with no partitions in its entry (a topic still being created, one
     * that is unknown), as a broker's answer is. The cluster is untouched: the topic and its partitions exist as they did.
     */
    record SetTopicError(String topic, KafkaErrorCode error) implements ResponsePatch {
        public SetTopicError {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(error, "error");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("a patch names a topic");
            }
        }

        @Override
        public String kind() {
            return "set-topic-error";
        }
    }

    /** A Metadata answer (version 7 and later) that reports another leader epoch for a partition; the leader is untouched. */
    record SetLeaderEpoch(String topic, int partition, int epoch) implements ResponsePatch {
        public SetLeaderEpoch {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank() || partition < 0 || epoch < -1) {
                throw new IllegalArgumentException("a patch names a topic, a non-negative partition and an epoch of -1 or more");
            }
        }

        @Override
        public String kind() {
            return "set-leader-epoch";
        }
    }

    /** Add a positive delta to the Metadata leader epoch in the ordered patch list, starting from the genuine response. Unknown (-1) and overflow are refused at application. */
    record AdvanceLeaderEpoch(String topic, int partition, int delta) implements ResponsePatch {
        public AdvanceLeaderEpoch {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank() || partition < 0 || delta <= 0) {
                throw new IllegalArgumentException("an epoch advance names a topic, partition and positive delta");
            }
        }
        @Override public String kind() { return "advance-leader-epoch"; }
    }

    /**
     * A Metadata answer whose replica list for a partition has {@code replicas} appended to what the cluster reported
     * ({@link SetPartitionReplicas} replaces it). The in-sync replicas are untouched: a listed follower that is not in sync.
     */
    record AppendPartitionReplicas(String topic, int partition, java.util.List<Integer> replicas) implements ResponsePatch {
        public AppendPartitionReplicas {
            Objects.requireNonNull(topic, "topic");
            replicas = java.util.List.copyOf(replicas);
            if (topic.isBlank() || partition < 0 || replicas.isEmpty()) {
                throw new IllegalArgumentException("a patch names a topic, a non-negative partition and at least one replica");
            }
        }

        @Override
        public String kind() {
            return "append-partition-replicas";
        }
    }

    /** A Metadata answer (version 5 and later) that reports {@code replicas} as the offline replicas of a partition. */
    record SetOfflineReplicas(String topic, int partition, java.util.List<Integer> replicas) implements ResponsePatch {
        public SetOfflineReplicas {
            Objects.requireNonNull(topic, "topic");
            replicas = java.util.List.copyOf(replicas);
            if (topic.isBlank() || partition < 0 || replicas.isEmpty()) {
                throw new IllegalArgumentException("a patch names a topic, a non-negative partition and at least one replica");
            }
        }

        @Override
        public String kind() {
            return "set-offline-replicas";
        }
    }

    /** A Fetch answer (version 5 and later) that reports another log start offset for a partition; the log is untouched. */
    record SetLogStartOffset(String topic, int partition, long offset) implements ResponsePatch {
        public SetLogStartOffset {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank() || partition < 0 || offset < 0) {
                throw new IllegalArgumentException("a patch names a topic, a non-negative partition and a non-negative offset");
            }
        }

        @Override
        public String kind() {
            return "set-log-start-offset";
        }
    }

    /**
     * A Fetch answer that carries no records for a partition: its watermarks are as the cluster answered, so a consumer is told
     * there is data it is not given (what a leader that redirects a read to another replica answers). The log is untouched.
     */
    record StripRecords(String topic, int partition) implements ResponsePatch {
        public StripRecords {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank() || partition < 0) {
                throw new IllegalArgumentException("a patch names a topic and a non-negative partition");
            }
        }

        @Override
        public String kind() {
            return "strip-records";
        }
    }

    /**
     * Metadata (from version 1) and DescribeCluster: the answer names {@code broker} as the controller. Only what the answer reports
     * changes: the cluster's own controller, which broker serves controller requests, and every other answer are untouched. A client is
     * told a controller that is not the one that serves, as it is while a controller change settles.
     */
    record SetControllerId(int broker) implements ResponsePatch {
        public SetControllerId {
            if (broker < 0) {
                throw new IllegalArgumentException("a controller id is not negative: " + broker);
            }
        }

        @Override
        public String kind() {
            return "set-controller-id";
        }
    }

    /** An answer that reports another throttle time. */
    record SetThrottle(int millis) implements ResponsePatch {
        public SetThrottle {
            if (millis < 0) {
                throw new IllegalArgumentException("a throttle time is not negative: " + millis);
            }
        }

        @Override
        public String kind() {
            return "set-throttle";
        }
    }
}
