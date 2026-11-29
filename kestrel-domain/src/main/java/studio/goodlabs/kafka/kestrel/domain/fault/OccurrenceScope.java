// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.fault;

/**
 * The population over which matching requests are counted. "The 3rd Produce" is ambiguous
 * until the scope says what is being counted, so every {@link Occurrence} names one.
 *
 * <p>An occurrence counts <em>requests</em>, never the entities inside them: a request that
 * addresses several partitions is still one request. A rule fires once per scope key (once for
 * the cluster, once per broker, once per topic-partition), and counting starts when the rule is
 * armed. A retried request is a new request. See ADR-0005.
 */
public enum OccurrenceScope {
    /** Matching requests are counted across the whole cluster. A multi-partition request counts once. */
    CLUSTER,
    /** Matching requests are counted separately per receiving broker. A multi-partition request counts once. */
    BROKER,
    /**
     * Matching requests are counted separately per topic-partition they address. A request that
     * addresses two partitions counts once for each, independently.
     */
    TOPIC_PARTITION
}
