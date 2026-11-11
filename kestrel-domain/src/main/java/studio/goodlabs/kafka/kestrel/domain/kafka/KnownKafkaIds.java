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

    public static final KafkaErrorCode UNKNOWN_SERVER_ERROR = KafkaErrorCode.of(-1);
    public static final KafkaErrorCode NONE = KafkaErrorCode.of(0);
    public static final KafkaErrorCode LEADER_NOT_AVAILABLE = KafkaErrorCode.of(5);
    public static final KafkaErrorCode NOT_LEADER_OR_FOLLOWER = KafkaErrorCode.of(6);
    public static final KafkaErrorCode REQUEST_TIMED_OUT = KafkaErrorCode.of(7);

    private static final Map<KafkaApiKey, String> API_NAMES = Map.of(
            PRODUCE, "Produce",
            FETCH, "Fetch",
            METADATA, "Metadata");

    private static final Map<KafkaErrorCode, String> ERROR_NAMES = Map.of(
            UNKNOWN_SERVER_ERROR, "UNKNOWN_SERVER_ERROR",
            NONE, "NONE",
            LEADER_NOT_AVAILABLE, "LEADER_NOT_AVAILABLE",
            NOT_LEADER_OR_FOLLOWER, "NOT_LEADER_OR_FOLLOWER",
            REQUEST_TIMED_OUT, "REQUEST_TIMED_OUT");

    private KnownKafkaIds() {}

    static Optional<String> apiName(KafkaApiKey key) {
        return Optional.ofNullable(API_NAMES.get(key));
    }

    static Optional<String> errorName(KafkaErrorCode code) {
        return Optional.ofNullable(ERROR_NAMES.get(code));
    }
}
