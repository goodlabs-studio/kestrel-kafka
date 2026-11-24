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

    /** A Metadata answer that reports an error for a partition (for example LEADER_NOT_AVAILABLE). */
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
