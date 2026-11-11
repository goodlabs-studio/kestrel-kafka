package studio.goodlabs.kafka.kestrel.domain.state;

/** Marker for a request to inspect cluster state. Concrete queries (offsets, records, groups, transactions) are added when a scenario needs them. */
public interface StateQuery {}
