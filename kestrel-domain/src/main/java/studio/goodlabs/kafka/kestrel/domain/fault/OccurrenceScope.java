package studio.goodlabs.kafka.kestrel.domain.fault;

/**
 * The population over which matching requests are counted. "The 3rd Produce" is ambiguous
 * until the scope says what is being counted, so every {@link Occurrence} names one.
 */
public enum OccurrenceScope {
    /** Matching requests are counted across the whole cluster. */
    CLUSTER,
    /** Matching requests are counted separately per receiving broker. */
    BROKER,
    /** Matching requests are counted separately per topic-partition they address. */
    TOPIC_PARTITION
}
