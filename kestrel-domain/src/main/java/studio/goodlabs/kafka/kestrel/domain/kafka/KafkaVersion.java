package studio.goodlabs.kafka.kestrel.domain.kafka;

/** A Kafka release line, such as 3.7. Used to state which protocol a cluster must speak. */
public record KafkaVersion(int major, int minor) {

    public KafkaVersion {
        if (major < 0 || minor < 0) {
            throw new IllegalArgumentException("version components must be non-negative");
        }
    }

    @Override
    public String toString() {
        return major + "." + minor;
    }
}
