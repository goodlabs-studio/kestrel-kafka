// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;

/**
 * A change to logical cluster state. Mutations are modelled once, here. A request-matching
 * rule can trigger one through {@code RuleAction.ApplyMutation}, so what changes is kept
 * separate from what causes the change.
 */
public sealed interface ClusterMutation {

    /** A stable kebab-case name for this kind of mutation, such as {@code move-leader}. */
    String kind();

    /**
     * What a backend must provide to apply this mutation: the general mutation capability
     * and the one for this specific kind.
     */
    default Set<CapabilityId> requiredCapabilities() {
        return Set.of(CoreCapabilities.CLUSTER_MUTATION, new CapabilityId("cluster.mutation." + kind()));
    }

    /** Creates a topic while the cluster runs. One that already exists is an error, never a no-op. */
    record CreateTopic(TopicSpec topic) implements ClusterMutation {
        public CreateTopic {
            Objects.requireNonNull(topic, "topic");
        }

        @Override
        public String kind() {
            return "create-topic";
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            Set<CapabilityId> required = new java.util.LinkedHashSet<>(ClusterMutation.super.requiredCapabilities());
            if (!topic.configs().isEmpty()) {
                required.add(CoreCapabilities.TOPIC_CONFIG);
            }
            if (topic.configs().containsKey("max.message.bytes")) {
                required.add(CoreCapabilities.TOPIC_MAX_MESSAGE_BYTES);
            }
            return Set.copyOf(required);
        }
    }

    /** Deletes a topic and its data. A topic that does not exist is an error, never a no-op. */
    record DeleteTopic(String topic) implements ClusterMutation {
        public DeleteTopic {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("topic name must not be blank");
            }
        }

        @Override
        public String kind() {
            return "delete-topic";
        }
    }

    /** Grows a topic to {@code partitions} partitions; Kafka cannot shrink one. */
    record ExpandPartitions(String topic, int partitions) implements ClusterMutation {
        public ExpandPartitions {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("topic name must not be blank");
            }
            if (partitions < 2) {
                throw new IllegalArgumentException("a topic is expanded to at least two partitions: " + partitions);
            }
        }

        @Override
        public String kind() {
            return "expand-partitions";
        }
    }

    /**
     * Adds a broker while the cluster runs. Without an id the backend picks the next one; with one, an id
     * that is already in the cluster is an error. The partition leaders of the cluster are not promised to
     * stay where they were.
     */
    record AddBroker(OptionalInt brokerId, boolean newEndpoint) implements ClusterMutation {
        public AddBroker(OptionalInt brokerId) {
            this(brokerId, false);
        }

        public AddBroker {
            Objects.requireNonNull(brokerId, "brokerId");
            if (brokerId.isPresent() && brokerId.getAsInt() < 0) {
                throw new IllegalArgumentException("broker id must be non-negative: " + brokerId.getAsInt());
            }
        }

        public static AddBroker next() {
            return new AddBroker(OptionalInt.empty());
        }

        public static AddBroker withId(int id) {
            return new AddBroker(OptionalInt.of(id));
        }

        /**
         * A broker added under {@code id} that listens on a port chosen afresh, never the one its id maps to under a base port: added again
         * under the id of a broker that was removed, it is a new endpoint (the broker re-homed). Needs
         * {@code cluster.mutation.add-broker.new-endpoint}.
         */
        public static AddBroker withIdOnNewEndpoint(int id) {
            return new AddBroker(OptionalInt.of(id), true);
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            if (!newEndpoint) {
                return ClusterMutation.super.requiredCapabilities();
            }
            Set<CapabilityId> required = new java.util.LinkedHashSet<>(ClusterMutation.super.requiredCapabilities());
            required.add(new CapabilityId("cluster.mutation.add-broker.new-endpoint"));
            return Set.copyOf(required);
        }

        @Override
        public String kind() {
            return "add-broker";
        }
    }

    /**
     * Removes a broker for good: it ends the broker id's incarnation. The broker leaves the cluster, its connections end (recorded as
     * {@code BROKER_REMOVED}), a client sees it gone, and an outage it had goes with it, so the id may be added again as a broker that
     * serves. If it was the controller the backend selects the lowest surviving broker id as the controller and records the move
     * ({@code ControllerMoved}): a deterministic selection, not an election. An unknown broker and the last one are errors, never
     * no-ops.
     */
    record RemoveBroker(BrokerId brokerId) implements ClusterMutation {
        public RemoveBroker {
            Objects.requireNonNull(brokerId, "brokerId");
        }

        @Override
        public String kind() {
            return "remove-broker";
        }
    }

    /**
     * Makes a broker that stays a member of the cluster available, unavailable or crashed. Completion means the
     * connections the broker had admitted are closed locally (closed in order for {@code UNAVAILABLE}, reset for
     * {@code CRASHED}) and no further connection is admitted until the broker is made available again; it does not
     * mean a remote client has noticed. Membership, endpoint, logs, leadership and the advertised metadata are not
     * touched. An unknown broker is an error, never a no-op.
     */
    record SetBrokerAvailability(BrokerId brokerId, BrokerAvailability availability) implements ClusterMutation {
        public SetBrokerAvailability {
            Objects.requireNonNull(brokerId, "brokerId");
            Objects.requireNonNull(availability, "availability");
        }

        @Override
        public String kind() {
            return "set-broker-availability";
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            Set<CapabilityId> required = new java.util.LinkedHashSet<>(ClusterMutation.super.requiredCapabilities());
            if (availability == BrokerAvailability.CRASHED) {
                required.add(new CapabilityId("cluster.mutation.set-broker-availability.crashed"));
            }
            return Set.copyOf(required);
        }
    }

    /**
     * Closes, in order, every connection the broker has already admitted, without touching its availability or its
     * membership. Completion means those connections are closed locally, each reporting one close with the reason
     * {@code CONNECTIONS_CLOSED}; it does not mean a remote client has noticed. The broker stays a member and
     * available: a connection dialled afterwards is admitted at the same endpoint and served, and its endpoint, logs,
     * leadership and advertised metadata are not touched. Other brokers' connections are untouched. An unknown broker
     * is an error, never a no-op.
     */
    record CloseBrokerConnections(BrokerId brokerId) implements ClusterMutation {
        public CloseBrokerConnections {
            Objects.requireNonNull(brokerId, "brokerId");
        }

        @Override
        public String kind() {
            return "close-broker-connections";
        }
    }

    /**
     * Lowers the maximum version of {@code api} that a broker (every broker when none is named) <em>advertises</em> in its
     * ApiVersions answer, or restores the native maximum when {@code maxVersion} is empty. It never raises a maximum, closes no
     * connection and enforces nothing: a request above the advertised ceiling that the backend natively supports is still
     * accepted, so a test can prove from the request itself that a client sent a version it should not have. A matching
     * ApiVersions fault takes precedence over the ceiling and leaves it in place.
     */
    record SetApiVersionCeiling(java.util.Optional<BrokerId> broker, studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey api,
            OptionalInt maxVersion) implements ClusterMutation {
        public SetApiVersionCeiling {
            Objects.requireNonNull(broker, "broker");
            Objects.requireNonNull(api, "api");
            Objects.requireNonNull(maxVersion, "maxVersion");
            if (maxVersion.isPresent() && maxVersion.getAsInt() < 0) {
                throw new IllegalArgumentException("a version ceiling is not negative: " + maxVersion.getAsInt());
            }
        }

        @Override
        public String kind() {
            return "set-api-version-ceiling";
        }
    }

    /**
     * Changes the host that the cluster <em>advertises</em> for a live broker, or restores the one it advertised when
     * {@code host} is empty. It changes what the broker's address is reported as in the answers that carry one (the brokers of
     * Metadata, the coordinator of FindCoordinator, the brokers of DescribeCluster) and nothing else: the broker keeps
     * listening where it was, every open connection stays open, and the port it advertises is unchanged. A client that
     * refreshes its metadata dials the new host (which the test makes resolve to the same listener, as a DNS rotation does).
     * A broker the cluster does not have is an error, never a no-op.
     */
    record SetAdvertisedHost(BrokerId broker, java.util.Optional<String> host) implements ClusterMutation {
        public SetAdvertisedHost {
            Objects.requireNonNull(broker, "broker");
            Objects.requireNonNull(host, "host");
            if (host.isPresent() && host.get().isBlank()) {
                throw new IllegalArgumentException("an advertised host is not blank");
            }
        }

        @Override
        public String kind() {
            return "set-advertised-host";
        }
    }

    record MoveLeader(TopicPartition partition, BrokerId newLeader) implements ClusterMutation {
        public MoveLeader {
            Objects.requireNonNull(partition, "partition");
            Objects.requireNonNull(newLeader, "newLeader");
        }

        @Override
        public String kind() {
            return "move-leader";
        }
    }

    /**
     * Advances the log start offset of a partition to {@code offset}, as a DeleteRecords request would: the
     * records before it are gone for every reader, the high watermark and the committed offsets are not
     * touched, and a client that reads from an earlier position is told it is out of range. An offset below
     * the current log start or above the high watermark, and a partition that does not exist, are errors,
     * never no-ops (DEC-D01, D5b-08).
     */
    record AdvanceLogStart(TopicPartition partition, long offset) implements ClusterMutation {
        public AdvanceLogStart {
            Objects.requireNonNull(partition, "partition");
            if (offset < 0) {
                throw new IllegalArgumentException("a log start offset is not negative: " + offset);
            }
        }

        @Override
        public String kind() {
            return "advance-log-start";
        }
    }

    /**
     * Recomputes which broker coordinates every group and transactional id, <b>for all of them at once</b>
     * (DEC-D02, D1-07). It is the global redistribution and nothing narrower: a backend that can move the
     * coordinator of one named group or transactional id offers that as a different capability ({@link MoveGroupCoordinator},
     * {@link MoveTransactionCoordinator}), and this one is never substituted for it. The group state itself is not moved or lost; what changes is which
     * broker a client is told to ask, so a client must rediscover its coordinator.
     */
    record RehashCoordinators() implements ClusterMutation {
        @Override
        public String kind() {
            return "rehash-coordinators";
        }
    }

    /**
     * Makes another broker the coordinator of <b>one</b> consumer group, natively: what FindCoordinator names for the group and the broker
     * that serves its requests change together, and a request that reaches the old broker is answered {@code NOT_COORDINATOR}. The
     * coordinator of every other group and transactional id, and the group's own state, are untouched; it is the targeted move that
     * {@link RehashCoordinators} is not, and never the other's substitute. {@code destination} names the broker; empty chooses the next
     * broker, by id and wrapping, after the current coordinator, so the coordinator provably changes. A destination that is not a member
     * is an error, and so is one that already coordinates the group and a cluster of one broker: nothing would move, and that is never a
     * no-op. Groups and transactional ids share one key space natively, so a group and a transactional id that are named alike are not moved
     * independently.
     */
    record MoveGroupCoordinator(String group, java.util.Optional<BrokerId> destination) implements ClusterMutation {
        public MoveGroupCoordinator {
            Objects.requireNonNull(group, "group");
            Objects.requireNonNull(destination, "destination");
            if (group.isBlank()) {
                throw new IllegalArgumentException("a group coordinator move names its group");
            }
        }

        /** Moves the coordinator of {@code group} to the next broker. */
        public static MoveGroupCoordinator of(String group) {
            return new MoveGroupCoordinator(group, java.util.Optional.empty());
        }

        @Override
        public String kind() {
            return "move-group-coordinator";
        }
    }

    /** {@link MoveGroupCoordinator} for the coordinator of one transactional id (the transaction coordinator). */
    record MoveTransactionCoordinator(String transactionalId, java.util.Optional<BrokerId> destination) implements ClusterMutation {
        public MoveTransactionCoordinator {
            Objects.requireNonNull(transactionalId, "transactionalId");
            Objects.requireNonNull(destination, "destination");
            if (transactionalId.isBlank()) {
                throw new IllegalArgumentException("a transaction coordinator move names its transactional id");
            }
        }

        /** Moves the coordinator of {@code transactionalId} to the next broker. */
        public static MoveTransactionCoordinator of(String transactionalId) {
            return new MoveTransactionCoordinator(transactionalId, java.util.Optional.empty());
        }

        @Override
        public String kind() {
            return "move-transaction-coordinator";
        }
    }

    /**
     * Names the brokers, besides its leader, that can serve Fetch requests for a partition (follower fetch). A broker that
     * is neither the leader nor named answers a Fetch for the partition with {@code NOT_LEADER_OR_FOLLOWER}. An empty list
     * restores the default, the leader alone. Leadership, replication, the metadata a client reads and every other request
     * are untouched: this is the permission to be fetched from, not a change of who leads. A partition the cluster does not
     * have, or a broker it does not have, is an error, never a no-op.
     */
    record SetFollowers(TopicPartition partition, java.util.List<BrokerId> followers) implements ClusterMutation {
        public SetFollowers {
            Objects.requireNonNull(partition, "partition");
            followers = java.util.List.copyOf(followers);
            if (followers.stream().distinct().count() != followers.size()) {
                throw new IllegalArgumentException("a follower is named once: " + followers);
            }
        }

        @Override
        public String kind() {
            return "set-followers";
        }
    }

    /**
     * Chooses which broker is the controller, natively: what Metadata and DescribeCluster report, and the broker that serves
     * CreateTopics, DeleteTopics, CreatePartitions and the other controller-only requests, change together, and the others
     * answer NOT_CONTROLLER. It is selection, not an election: nothing else about the cluster changes, and a controller that
     * is chosen again is the same cluster. A broker the cluster does not have is an error, never a no-op.
     */
    record SetController(BrokerId broker) implements ClusterMutation {
        public SetController {
            Objects.requireNonNull(broker, "broker");
        }

        @Override
        public String kind() {
            return "set-controller";
        }
    }

    /**
     * Replaces the password of a SCRAM principal the cluster already authenticates, in the cluster's own credential store.
     * It is a rotation: a connection that is already authenticated stays so, the next authentication of the user needs the
     * new password, and the principals the cluster has are the same afterwards. A user the cluster does not have for the
     * mechanism is an error, never a created principal. The password is write-only: it is never part of {@link #toString()},
     * an event, an error or a capability id. PLAIN has no runtime change and is refused.
     */
    record ChangeScramCredential(SaslMechanism mechanism, String user, String password) implements ClusterMutation {
        public ChangeScramCredential {
            Objects.requireNonNull(mechanism, "mechanism");
            Objects.requireNonNull(user, "user");
            Objects.requireNonNull(password, "password");
            if (mechanism == SaslMechanism.PLAIN) {
                throw new IllegalArgumentException("a credential is changed at runtime for SCRAM-SHA-256 or SCRAM-SHA-512, not PLAIN");
            }
            if (user.isBlank() || password.isEmpty()) {
                throw new IllegalArgumentException("a credential change names a user and a password");
            }
        }

        @Override
        public String kind() {
            return "change-scram-credential";
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            Set<CapabilityId> required = new java.util.LinkedHashSet<>(ClusterMutation.super.requiredCapabilities());
            required.add(mechanism.capability());
            return Set.copyOf(required);
        }

        /** Names the user and the mechanism, never the password. */
        @Override
        public String toString() {
            return "ChangeScramCredential[" + mechanism + ", user=" + user + ", password=redacted]";
        }
    }

    /**
     * Turns on or off the delegation of controller requests (CreateTopics, DeleteTopics, CreatePartitions and the SCRAM credential
     * changes): with it on, a broker that is not the controller executes such a request by delegating it to the controller, as a
     * request of the backend's own, and answers the client with the controller's answer; each delegation is recorded as an event
     * ({@code observation.event.controller-request-delegated}). Off, the broker answers NOT_CONTROLLER. It is a backend-local
     * delegation and says nothing of Kafka's broker-to-broker forwarding protocol.
     */
    record SetControllerForwarding(boolean enabled) implements ClusterMutation {
        @Override
        public String kind() {
            return "set-controller-forwarding";
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            Set<CapabilityId> required = new java.util.LinkedHashSet<>(ClusterMutation.super.requiredCapabilities());
            required.add(new CapabilityId("observation.event.controller-request-delegated"));
            return Set.copyOf(required);
        }
    }

    /**
     * Keeps the cluster's answer to a Metadata or a FindCoordinator request, right now, under {@code snapshot}, so that a rule can
     * replay it later. The backend puts the request to its own cluster, so nothing a client sent is involved, and the acquisition is
     * recorded as an event of its own ({@code observation.event.response-snapshot-acquired}). It is the explicit form of a capture:
     * the caller chooses the moment, and arming a rule never issues a request.
     */
    record AcquireResponseSnapshot(String snapshot, Source source) implements ClusterMutation {
        /** What the snapshot is the answer to. */
        public sealed interface Source {
            /** The Metadata answer for one topic. */
            record MetadataOf(String topic) implements Source {
                public MetadataOf {
                    Objects.requireNonNull(topic, "topic");
                    if (topic.isBlank()) {
                        throw new IllegalArgumentException("a snapshot names its topic");
                    }
                }
            }

            /** The FindCoordinator answer for one group. */
            record CoordinatorOf(String group) implements Source {
                public CoordinatorOf {
                    Objects.requireNonNull(group, "group");
                    if (group.isBlank()) {
                        throw new IllegalArgumentException("a snapshot names its group");
                    }
                }
            }
        }

        public AcquireResponseSnapshot {
            Objects.requireNonNull(snapshot, "snapshot");
            Objects.requireNonNull(source, "source");
            if (snapshot.isBlank()) {
                throw new IllegalArgumentException("a snapshot has a name");
            }
        }

        @Override
        public String kind() {
            return "acquire-response-snapshot";
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            Set<CapabilityId> required = new java.util.LinkedHashSet<>(ClusterMutation.super.requiredCapabilities());
            required.add(new CapabilityId("observation.event.response-snapshot-acquired"));
            return Set.copyOf(required);
        }
    }

    /**
     * Makes the TLS endpoints of the cluster present another certificate to every connection accepted from then on. A connection
     * already accepted keeps the certificate it handshook with, and nothing else of the cluster changes. The cluster must terminate
     * TLS. The private key is write-only: it is never part of {@link #toString()}, an event, an error, a capability id or a witness.
     */
    record ReplaceTlsCertificate(String certificateChainPem, String privateKeyPem) implements ClusterMutation {
        public ReplaceTlsCertificate {
            Objects.requireNonNull(certificateChainPem, "certificateChainPem");
            Objects.requireNonNull(privateKeyPem, "privateKeyPem");
            if (certificateChainPem.isBlank() || privateKeyPem.isBlank()) {
                throw new IllegalArgumentException("a certificate replacement names a certificate chain and a private key");
            }
        }

        @Override
        public String kind() {
            return "replace-tls-certificate";
        }

        @Override
        public Set<CapabilityId> requiredCapabilities() {
            Set<CapabilityId> required = new java.util.LinkedHashSet<>(ClusterMutation.super.requiredCapabilities());
            required.add(CoreCapabilities.CLUSTER_TLS);
            return Set.copyOf(required);
        }

        /** Never the key, and not the certificate either: nothing to tell one from another but that it was replaced. */
        @Override
        public String toString() {
            return "ReplaceTlsCertificate[certificate=" + certificateChainPem.length() + " chars, privateKey=redacted]";
        }
    }

    /**
     * Compacts every topic whose {@code cleanup.policy} is {@code compact}, once, and applies retention (retention.ms and
     * retention.bytes) to every topic, now. Compaction keeps the latest record of each key and the last batch of a
     * partition (the active segment), so a partition of one batch is left as it is; offsets of the records that remain do not
     * change. It is global and nothing narrower: a backend that can compact one named topic offers that as another capability.
     */
    record CompactLogs() implements ClusterMutation {
        @Override
        public String kind() {
            return "compact-logs";
        }
    }
}
