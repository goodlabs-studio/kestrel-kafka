// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

import java.util.Map;
import java.util.Optional;

/**
 * Names for the Kafka ids KESTREL currently needs. This is a naming convenience, not
 * the set of valid ids: anything not listed here is still a valid {@link KafkaApiKey}
 * or {@link KafkaErrorCode}. Add entries when a scenario needs them.
 */
public final class KnownKafkaIds {

    public static final KafkaApiKey PRODUCE = KafkaApiKey.of(0);
    public static final KafkaApiKey FETCH = KafkaApiKey.of(1);
    public static final KafkaApiKey METADATA = KafkaApiKey.of(3);
    public static final KafkaApiKey LIST_OFFSETS = KafkaApiKey.of(2);
    public static final KafkaApiKey OFFSET_COMMIT = KafkaApiKey.of(8);
    public static final KafkaApiKey OFFSET_FETCH = KafkaApiKey.of(9);
    public static final KafkaApiKey FIND_COORDINATOR = KafkaApiKey.of(10);
    public static final KafkaApiKey INIT_PRODUCER_ID = KafkaApiKey.of(22);
    public static final KafkaApiKey CREATE_TOPICS = KafkaApiKey.of(19);
    public static final KafkaApiKey DELETE_TOPICS = KafkaApiKey.of(20);
    public static final KafkaApiKey ADD_PARTITIONS_TO_TXN = KafkaApiKey.of(24);
    public static final KafkaApiKey END_TXN = KafkaApiKey.of(26);
    public static final KafkaApiKey DESCRIBE_CONFIGS = KafkaApiKey.of(32);
    public static final KafkaApiKey CREATE_PARTITIONS = KafkaApiKey.of(37);
    public static final KafkaApiKey INCREMENTAL_ALTER_CONFIGS = KafkaApiKey.of(44);

    public static final KafkaErrorCode UNKNOWN_SERVER_ERROR = KafkaErrorCode.of(-1);
    public static final KafkaErrorCode NONE = KafkaErrorCode.of(0);
    public static final KafkaErrorCode LEADER_NOT_AVAILABLE = KafkaErrorCode.of(5);
    public static final KafkaErrorCode NOT_LEADER_OR_FOLLOWER = KafkaErrorCode.of(6);
    public static final KafkaErrorCode REQUEST_TIMED_OUT = KafkaErrorCode.of(7);
    public static final KafkaErrorCode OFFSET_METADATA_TOO_LARGE = KafkaErrorCode.of(12);
    public static final KafkaErrorCode COORDINATOR_NOT_AVAILABLE = KafkaErrorCode.of(15);
    public static final KafkaErrorCode NOT_COORDINATOR = KafkaErrorCode.of(16);
    public static final KafkaErrorCode TOPIC_AUTHORIZATION_FAILED = KafkaErrorCode.of(29);
    public static final KafkaErrorCode GROUP_AUTHORIZATION_FAILED = KafkaErrorCode.of(30);

    private static final Map<KafkaApiKey, String> API_NAMES = Map.ofEntries(
            Map.entry(PRODUCE, "Produce"),
            Map.entry(FETCH, "Fetch"),
            Map.entry(METADATA, "Metadata"),
            Map.entry(OFFSET_COMMIT, "OffsetCommit"),
            Map.entry(LIST_OFFSETS, "ListOffsets"),
            Map.entry(OFFSET_FETCH, "OffsetFetch"),
            Map.entry(FIND_COORDINATOR, "FindCoordinator"),
            Map.entry(INIT_PRODUCER_ID, "InitProducerId"),
            Map.entry(CREATE_TOPICS, "CreateTopics"),
            Map.entry(DELETE_TOPICS, "DeleteTopics"),
            Map.entry(ADD_PARTITIONS_TO_TXN, "AddPartitionsToTxn"),
            Map.entry(END_TXN, "EndTxn"),
            Map.entry(DESCRIBE_CONFIGS, "DescribeConfigs"),
            Map.entry(CREATE_PARTITIONS, "CreatePartitions"),
            Map.entry(INCREMENTAL_ALTER_CONFIGS, "IncrementalAlterConfigs"));

    private static final Map<KafkaErrorCode, String> ERROR_NAMES = Map.of(
            UNKNOWN_SERVER_ERROR, "UNKNOWN_SERVER_ERROR",
            NONE, "NONE",
            LEADER_NOT_AVAILABLE, "LEADER_NOT_AVAILABLE",
            NOT_LEADER_OR_FOLLOWER, "NOT_LEADER_OR_FOLLOWER",
            REQUEST_TIMED_OUT, "REQUEST_TIMED_OUT",
            OFFSET_METADATA_TOO_LARGE, "OFFSET_METADATA_TOO_LARGE",
            COORDINATOR_NOT_AVAILABLE, "COORDINATOR_NOT_AVAILABLE",
            NOT_COORDINATOR, "NOT_COORDINATOR",
            TOPIC_AUTHORIZATION_FAILED, "TOPIC_AUTHORIZATION_FAILED",
            GROUP_AUTHORIZATION_FAILED, "GROUP_AUTHORIZATION_FAILED");

    private KnownKafkaIds() {}

    static Optional<String> apiName(KafkaApiKey key) {
        return Optional.ofNullable(API_NAMES.get(key));
    }

    static Optional<String> errorName(KafkaErrorCode code) {
        return Optional.ofNullable(ERROR_NAMES.get(code));
    }
}
