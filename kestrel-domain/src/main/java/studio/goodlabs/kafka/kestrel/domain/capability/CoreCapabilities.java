// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.capability;

/**
 * Capabilities that correspond to the optional parts of a cluster session. A backend that
 * does not advertise one must reject the matching operation rather than ignore it. This is
 * not a catalog of Kafka behaviors; those ids belong to the scenarios that need them.
 */
public final class CoreCapabilities {

    /** {@code faults().arm(...)} is available. */
    public static final CapabilityId FAULT_ARMING = new CapabilityId("fault.arming");

    /** {@code mutations().execute(...)} is available. */
    public static final CapabilityId CLUSTER_MUTATION = new CapabilityId("cluster.mutation");

    /** {@code observations().events(...)} is available. */
    public static final CapabilityId OBSERVATION = new CapabilityId("observation.events");

    /** {@code state().snapshot(...)} is available. */
    public static final CapabilityId STATE_INSPECTION = new CapabilityId("state.inspection");

    /**
     * Brokers bind one host and advertise another, optionally on pinned ports (#83). Derived by
     * {@code Scenario.requiredCapabilities()} from a non-default {@code ClusterSpecification.endpoints()}.
     */
    public static final CapabilityId CLUSTER_ENDPOINTS = new CapabilityId("cluster.endpoints");

    /**
     * Topics carry Kafka topic configurations that the cluster honours and reports back (#84). Derived from a
     * {@code TopicSpec} with configs, at startup or in a {@code CreateTopic} mutation.
     */
    public static final CapabilityId TOPIC_CONFIG = new CapabilityId("cluster.topic.config");
    /**
     * A topic created with {@code max.message.bytes} has it <em>enforced</em>: a record batch over it is refused with
     * {@code MESSAGE_TOO_LARGE} by the backend, never merely stored. Derived from the topic's configuration, so a backend that
     * stores the setting and ignores it is refused, not silently run.
     */
    public static final CapabilityId TOPIC_MAX_MESSAGE_BYTES = new CapabilityId("cluster.topic.config.max-message-bytes");

    /** A request for an unknown topic creates it (#84). Derived from an enabled {@code TopicAutoCreation}. */
    public static final CapabilityId TOPIC_AUTO_CREATE = new CapabilityId("cluster.topic.auto-create");

    /**
     * The data-plane endpoints speak TLS with the certificate the caller supplied (D6-07). Derived from a
     * {@code ClusterSpecification.security()} with TLS settings.
     */
    public static final CapabilityId CLUSTER_TLS = new CapabilityId("cluster.security.tls");

    /**
     * ACL checks are enforced and a user that is not a superuser is denied what its entries do not allow (D6-11).
     * Derived from {@code SaslSettings.authorisation()}. The authentication ids are
     * {@code cluster.security.sasl.<mechanism>}, one per mechanism a user has
     * ({@code SaslMechanism.capability()}).
     */
    public static final CapabilityId CLUSTER_AUTHORISATION = new CapabilityId("cluster.security.authorisation");

    /**
     * The session presents the address of its controller, reachable without passing through the target the system under test uses, for an exchange that addresses the controller
     * directly (#525, S21). Derived from a typed plan that needs it ({@code PerformerRequirement.ControllerEndpoint}) and stated by the run of a consumer's binding, so a backend
     * that presents none is refused at preflight; never a guess and never one of the bootstrap addresses unless the cluster has nothing between the two.
     */
    public static final CapabilityId CONTROLLER_ENDPOINT = new CapabilityId("session.controller-endpoint");

    private CoreCapabilities() {}
}
