// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The pieces of the canonical (semantic, versioned) identity forms that a scenario definition and the host's request
 * fingerprints share: length-framed text, sorted maps, the cluster specification, a fault selector and action, and a cluster
 * mutation. It is never a comparison of serialised bytes, which differ across languages and library versions.
 */
public final class CanonicalForm {
    private CanonicalForm() {}

    /**
     * The key of the digest a secret is reduced to in a request identity: random per process, so a fingerprint (which is
     * retained) cannot be used to guess a secret offline, and never leaves this class and is shared by every identity form of the process. Two requests of one host process
     * are compared with it; records are never durable, so it never has to outlive the process.
     */
    private static final byte[] SECRET_KEY = secretKey();

    private static byte[] secretKey() {
        byte[] key = new byte[32];
        new java.security.SecureRandom().nextBytes(key);
        return key;
    }

    /** A keyed digest (HMAC-SHA-256) of a secret, as a hex text: what the request identity keeps of a write-only value. */
    public static String secretDigest(String secret) {
        try {
            javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
            mac.init(new javax.crypto.spec.SecretKeySpec(SECRET_KEY, "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(secret.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 is a required JDK algorithm", e);
        }
    }


    /**
     * The canonical form of a cluster specification, shared by a session's creation and a scenario definition. The two hooks write
     * what only a session's creation states (the endpoints after the broker settings, the security after the topic auto-creation);
     * a portable definition passes none, because they belong to a run's target.
     */
    public static void clusterSpec(StringBuilder canonical, RemoteProto.ClusterSpec spec, Consumer<StringBuilder> afterSettings,
            Consumer<StringBuilder> afterAutoCreation) {
        field(canonical, "brokers", Integer.toString(spec.getBrokers()));
        List<String> topics = new ArrayList<>();
        for (RemoteProto.TopicSpec topic : spec.getTopicsList()) {
            topics.add(framed(topic.getName()) + topic.getPartitions() + sorted(topic.getConfigsMap()));
        }
        topics.sort(null);
        field(canonical, "topics", framedAll(topics));
        field(canonical, "release", spec.getKafkaRelease().getMajor() + "." + spec.getKafkaRelease().getMinor());
        field(canonical, "settings", sorted(spec.getBrokerSettingsMap()));
        afterSettings.accept(canonical);
        RemoteProto.TopicAutoCreation auto = spec.getTopicAutoCreation();
        field(canonical, "auto", auto.getEnabled() ? "on#" + auto.getPartitions() : "off");
        afterAutoCreation.accept(canonical);
    }

    /** The semantic identity of a cluster mutation: its kind and the values that decide what it does, never message bytes. */
    public static String ofMutation(String sessionId, studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation mutation) {
        StringBuilder canonical = new StringBuilder("execute-mutation/v1\n");
        field(canonical, "session", sessionId);
        field(canonical, "kind", mutation.kind());
        if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CreateTopic create) {
            field(canonical, "topic", create.topic().name());
            field(canonical, "partitions", Integer.toString(create.topic().partitions()));
            new java.util.TreeMap<>(create.topic().configs()).forEach((name, value) -> field(canonical, "config:" + name, value));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.DeleteTopic delete) {
            field(canonical, "topic", delete.topic());
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.ExpandPartitions expand) {
            field(canonical, "topic", expand.topic());
            field(canonical, "partitions", Integer.toString(expand.partitions()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AddBroker add) {
            field(canonical, "broker", add.brokerId().isPresent() ? Integer.toString(add.brokerId().getAsInt()) : "next");
            field(canonical, "new-endpoint", Boolean.toString(add.newEndpoint()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.RemoveBroker remove) {
            field(canonical, "broker", Integer.toString(remove.brokerId().value()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveLeader move) {
            field(canonical, "topic", move.partition().topic());
            field(canonical, "partition", Integer.toString(move.partition().partition()));
            field(canonical, "leader", Integer.toString(move.newLeader().value()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AdvanceLogStart advance) {
            field(canonical, "topic", advance.partition().topic());
            field(canonical, "partition", Integer.toString(advance.partition().partition()));
            field(canonical, "offset", Long.toString(advance.offset()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetApiVersionCeiling set) {
            field(canonical, "broker", set.broker().isPresent() ? Integer.toString(set.broker().get().value()) : "all");
            field(canonical, "api", Integer.toString(set.api().value()));
            field(canonical, "max", set.maxVersion().isPresent() ? Integer.toString(set.maxVersion().getAsInt()) : "restore");
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetFollowers set) {
            field(canonical, "topic", set.partition().topic());
            field(canonical, "partition", Integer.toString(set.partition().partition()));
            // A set of brokers: the order a caller named them in is not part of the request.
            field(canonical, "followers", set.followers().stream().map(f -> f.value()).sorted().map(String::valueOf)
                    .collect(java.util.stream.Collectors.joining(",")));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot acquire) {
            field(canonical, "snapshot", acquire.snapshot());
            if (acquire.source() instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot.Source.MetadataOf md) {
                field(canonical, "metadata", md.topic());
            } else if (acquire.source() instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.AcquireResponseSnapshot.Source.CoordinatorOf co) {
                field(canonical, "coordinator", co.group());
            }
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.ChangeScramCredential change) {
            // The password is write-only: only a keyed digest of it is part of the request identity.
            field(canonical, "mechanism", change.mechanism().name());
            field(canonical, "user", change.user());
            field(canonical, "password", secretDigest(change.password()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.ReplaceTlsCertificate swap) {
            field(canonical, "chain", swap.certificateChainPem());
            field(canonical, "key", secretDigest(swap.privateKeyPem()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetControllerForwarding forwarding) {
            field(canonical, "enabled", Boolean.toString(forwarding.enabled()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetController set) {
            field(canonical, "broker", Integer.toString(set.broker().value()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetAdvertisedHost set) {
            field(canonical, "broker", Integer.toString(set.broker().value()));
            field(canonical, "host", set.host().orElse("restore"));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.SetBrokerAvailability set) {
            field(canonical, "broker", Integer.toString(set.brokerId().value()));
            field(canonical, "availability", set.availability().name());
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.CloseBrokerConnections close) {
            field(canonical, "broker", Integer.toString(close.brokerId().value()));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveGroupCoordinator move) {
            field(canonical, "group", move.group());
            field(canonical, "destination", move.destination().map(b -> Integer.toString(b.value())).orElse("next"));
        } else if (mutation instanceof studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation.MoveTransactionCoordinator move) {
            field(canonical, "transactional-id", move.transactionalId());
            field(canonical, "destination", move.destination().map(b -> Integer.toString(b.value())).orElse("next"));
        }
        return sha256(canonical.toString());
    }

    public static String optionalUnsigned(boolean set, int value) {
        return set ? Integer.toUnsignedString(value) : "unset";
    }

    public static String optionalLong(boolean set, long value) {
        return set ? Long.toUnsignedString(value) : "unset";
    }

    public static void selector(StringBuilder canonical, RemoteProto.FaultSelector selector) {
        field(canonical, "api", selector.hasApiKey() ? Integer.toString(selector.getApiKey()) : "unset");
        field(canonical, "topic", selector.hasTopic() ? framed(selector.getTopic()) : "unset");
        field(canonical, "partition", selector.hasPartition() ? Integer.toString(selector.getPartition()) : "unset");
        field(canonical, "occurrence", Integer.toString(selector.getOccurrence()));
        if (selector.hasGroup()) {
            field(canonical, "group", framed(selector.getGroup())); // only when stated, so an arm without one keeps its identity
        }
        if (selector.hasBrokerId()) {
            field(canonical, "broker", Integer.toString(selector.getBrokerId()));
        }
        if (selector.hasIncludePending()) {
            field(canonical, "pending", Boolean.toString(selector.getIncludePending())); // only when stated, so an arm without one keeps its identity
        }
        field(canonical, "scope", Integer.toString(selector.getScopeValue()));
        field(canonical, "times", selector.hasOccurrenceTimes() ? Integer.toString(selector.getOccurrenceTimes()) : "once");
    }

    public static String actionKind(RemoteProto.FaultAction action) {
        switch (action.getKindCase()) {
            case RETURN_ERROR:
                return "return-error:" + (action.getReturnError().hasErrorCode() ? Integer.toString(action.getReturnError().getErrorCode()) : "unset");
            case PATCH_RESPONSE: {
                StringBuilder patches = new StringBuilder("patch-response");
                for (RemoteProto.ResponsePatchSpec p : action.getPatchResponse().getPatchesList()) {
                    patches.append('|').append(p.getPatchCase().name().toLowerCase(java.util.Locale.ROOT));
                    switch (p.getPatchCase()) {
                        case DROP_BROKER:
                            patches.append(':').append(p.getDropBroker().hasBrokerId() ? p.getDropBroker().getBrokerId() : "unset");
                            break;
                        case REWRITE_BROKER:
                            patches.append(':').append(p.getRewriteBroker().hasBrokerId() ? p.getRewriteBroker().getBrokerId() : "unset")
                                    .append(':').append(p.getRewriteBroker().hasHost() ? framed(p.getRewriteBroker().getHost()) : "unset")
                                    .append(':').append(p.getRewriteBroker().hasPort() ? p.getRewriteBroker().getPort() : "unset");
                            break;
                        case SET_PARTITION_LEADER:
                            patches.append(':').append(p.getSetPartitionLeader().hasTopic() ? framed(p.getSetPartitionLeader().getTopic()) : "unset")
                                    .append(':').append(p.getSetPartitionLeader().hasPartition() ? p.getSetPartitionLeader().getPartition() : "unset")
                                    .append(':').append(p.getSetPartitionLeader().hasLeader() ? p.getSetPartitionLeader().getLeader() : "unset");
                            break;
                        case SET_PARTITION_ERROR:
                            patches.append(':').append(p.getSetPartitionError().hasTopic() ? framed(p.getSetPartitionError().getTopic()) : "unset")
                                    .append(':').append(p.getSetPartitionError().hasPartition() ? p.getSetPartitionError().getPartition() : "unset")
                                    .append(':').append(p.getSetPartitionError().hasErrorCode() ? p.getSetPartitionError().getErrorCode() : "unset");
                            break;
                        case SET_COORDINATOR_ERROR:
                            patches.append(':').append(p.getSetCoordinatorError().hasKey() ? framed(p.getSetCoordinatorError().getKey()) : "unset")
                                    .append(':').append(p.getSetCoordinatorError().hasErrorCode() ? p.getSetCoordinatorError().getErrorCode() : "unset");
                            break;
                        case SET_HIGH_WATERMARK:
                            patches.append(':').append(p.getSetHighWatermark().hasTopic() ? framed(p.getSetHighWatermark().getTopic()) : "unset")
                                    .append(':').append(p.getSetHighWatermark().hasPartition() ? p.getSetHighWatermark().getPartition() : "unset")
                                    .append(':').append(p.getSetHighWatermark().hasOffset() ? p.getSetHighWatermark().getOffset() : "unset");
                            break;
                        case SET_LAST_STABLE_OFFSET:
                            patches.append(':').append(p.getSetLastStableOffset().hasTopic() ? framed(p.getSetLastStableOffset().getTopic()) : "unset")
                                    .append(':').append(p.getSetLastStableOffset().hasPartition() ? p.getSetLastStableOffset().getPartition() : "unset")
                                    .append(':').append(p.getSetLastStableOffset().hasOffset() ? p.getSetLastStableOffset().getOffset() : "unset");
                            break;
                        case SET_PARTITION_REPLICAS:
                            patches.append(':').append(p.getSetPartitionReplicas().hasTopic() ? framed(p.getSetPartitionReplicas().getTopic()) : "unset")
                                    .append(':').append(p.getSetPartitionReplicas().hasPartition() ? p.getSetPartitionReplicas().getPartition() : "unset")
                                    .append(':').append(p.getSetPartitionReplicas().getReplicasList())
                                    .append(':').append(p.getSetPartitionReplicas().getIsrList());
                            break;
                        case SET_PREFERRED_READ_REPLICA:
                            patches.append(':').append(p.getSetPreferredReadReplica().hasTopic() ? framed(p.getSetPreferredReadReplica().getTopic()) : "unset")
                                    .append(':').append(p.getSetPreferredReadReplica().hasPartition() ? p.getSetPreferredReadReplica().getPartition() : "unset")
                                    .append(':').append(p.getSetPreferredReadReplica().hasReplica() ? p.getSetPreferredReadReplica().getReplica() : "unset");
                            break;
                        case CAPTURE_RESPONSE:
                            patches.append(':').append(p.getCaptureResponse().hasSnapshot() ? framed(p.getCaptureResponse().getSnapshot()) : "unset");
                            break;
                        case REPLAY_RESPONSE:
                            patches.append(':').append(p.getReplayResponse().hasSnapshot() ? framed(p.getReplayResponse().getSnapshot()) : "unset");
                            break;
                        case SET_TOPIC_ERROR:
                            patches.append(':').append(p.getSetTopicError().hasTopic() ? framed(p.getSetTopicError().getTopic()) : "unset")
                                    .append(':').append(p.getSetTopicError().hasErrorCode() ? p.getSetTopicError().getErrorCode() : "unset");
                            break;
                        case SET_LEADER_EPOCH:
                            patches.append(':').append(p.getSetLeaderEpoch().hasTopic() ? framed(p.getSetLeaderEpoch().getTopic()) : "unset")
                                    .append(':').append(p.getSetLeaderEpoch().hasPartition() ? p.getSetLeaderEpoch().getPartition() : "unset")
                                    .append(':').append(p.getSetLeaderEpoch().hasEpoch() ? p.getSetLeaderEpoch().getEpoch() : "unset");
                            break;
                        case ADVANCE_LEADER_EPOCH:
                            patches.append(':').append(p.getAdvanceLeaderEpoch().hasTopic() ? framed(p.getAdvanceLeaderEpoch().getTopic()) : "unset")
                                    .append(':').append(p.getAdvanceLeaderEpoch().hasPartition() ? p.getAdvanceLeaderEpoch().getPartition() : "unset")
                                    .append(':').append(p.getAdvanceLeaderEpoch().hasDelta() ? p.getAdvanceLeaderEpoch().getDelta() : "unset");
                            break;
                        case APPEND_PARTITION_REPLICAS:
                            patches.append(':').append(p.getAppendPartitionReplicas().hasTopic() ? framed(p.getAppendPartitionReplicas().getTopic()) : "unset")
                                    .append(':').append(p.getAppendPartitionReplicas().hasPartition() ? p.getAppendPartitionReplicas().getPartition() : "unset")
                                    .append(':').append(p.getAppendPartitionReplicas().getReplicasList());
                            break;
                        case SET_OFFLINE_REPLICAS:
                            patches.append(':').append(p.getSetOfflineReplicas().hasTopic() ? framed(p.getSetOfflineReplicas().getTopic()) : "unset")
                                    .append(':').append(p.getSetOfflineReplicas().hasPartition() ? p.getSetOfflineReplicas().getPartition() : "unset")
                                    .append(':').append(p.getSetOfflineReplicas().getReplicasList());
                            break;
                        case SET_LOG_START_OFFSET:
                            patches.append(':').append(p.getSetLogStartOffset().hasTopic() ? framed(p.getSetLogStartOffset().getTopic()) : "unset")
                                    .append(':').append(p.getSetLogStartOffset().hasPartition() ? p.getSetLogStartOffset().getPartition() : "unset")
                                    .append(':').append(p.getSetLogStartOffset().hasOffset() ? p.getSetLogStartOffset().getOffset() : "unset");
                            break;
                        case STRIP_RECORDS:
                            patches.append(':').append(p.getStripRecords().hasTopic() ? framed(p.getStripRecords().getTopic()) : "unset")
                                    .append(':').append(p.getStripRecords().hasPartition() ? p.getStripRecords().getPartition() : "unset");
                            break;
                        case SET_THROTTLE:
                            patches.append(':').append(p.getSetThrottle().hasMillis() ? p.getSetThrottle().getMillis() : "unset");
                            break;
                        case CORRUPT_FRAME:
                            patches.append(':').append(p.getCorruptFrame().hasMode() ? p.getCorruptFrame().getMode().name() : "unset")
                                    .append(':').append(p.getCorruptFrame().hasKeepBytes() ? Integer.toUnsignedString(p.getCorruptFrame().getKeepBytes()) : "half");
                            break;
                        case SET_CONTROLLER_ID:
                            patches.append(':').append(p.getSetControllerId().hasBrokerId() ? p.getSetControllerId().getBrokerId() : "unset");
                            break;
                        default:
                            patches.append(":unset");
                    }
                }
                return patches.toString();
            }
            case RETURN_PARTITION_ERROR:
                return "return-partition-error:" + (action.getReturnPartitionError().hasErrorCode()
                        ? Integer.toString(action.getReturnPartitionError().getErrorCode()) : "unset");
            case APPLY_MUTATION:
                return "apply-mutation:" + (action.getApplyMutation().hasMutation()
                        ? mutation(action.getApplyMutation().getMutation()) : "unset");
            case DISCONNECT_CONNECTION:
                return "disconnect-connection";
            case OBSERVE:
                return "observe";
            case HOLD_REQUEST:
                return "hold-request:" + (action.getHoldRequest().hasReleaseAfterMillis()
                        ? Integer.toUnsignedString(action.getHoldRequest().getReleaseAfterMillis()) : "signal")
                        + (action.getHoldRequest().hasAnswerOnReleaseErrorCode()
                                ? ":answer:" + action.getHoldRequest().getAnswerOnReleaseErrorCode() : "");
            case WITHHOLD_RESPONSE:
                return "withhold-response:" + (action.getWithholdResponse().hasReleaseAfterMillis()
                        ? Integer.toUnsignedString(action.getWithholdResponse().getReleaseAfterMillis()) : "signal")
                        + (action.getWithholdResponse().hasReplaceWithSnapshot()
                                ? ":replace:" + framed(action.getWithholdResponse().getReplaceWithSnapshot()) : "")
                        + (action.getWithholdResponse().hasRetainOnPeerCloseMillis()
                                ? ":retain:" + Integer.toUnsignedString(action.getWithholdResponse().getRetainOnPeerCloseMillis()) : "");
            case RESET_CONNECTION:
                return "reset-connection";
            default:
                return "unset";
        }
    }

    /** Length-framed, so no choice of keys and values can read as another. Order independent: sorted by key. */
    public static String sorted(Map<String, String> map) {
        StringBuilder out = new StringBuilder("{");
        new TreeMap<>(map).forEach((k, v) -> out.append(framed(k)).append(framed(v)));
        return out.append('}').toString();
    }

    public static String framed(String value) {
        return value.length() + ":" + value + ";";
    }

    public static String framedAll(Iterable<String> values) {
        StringBuilder out = new StringBuilder("[");
        values.forEach(v -> out.append(framed(v)));
        return out.append(']').toString();
    }

    public static void field(StringBuilder out, String name, String value) {
        out.append(name).append(':').append(value.length()).append(':').append(value).append('\n');
    }

    public static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required of every JVM", e);
        }
    }

    /** The identity of the mutation a rule applies: what it means when it can be read, and its wire form when it cannot (it is refused later). */
    public static String mutation(RemoteProto.MutateStep step) {
        try {
            return ofMutation("", MutationCodec.decode("fingerprint", step, true));
        } catch (RuntimeException unreadable) {
            return "unreadable:" + sha256(CanonicalMessageText.of(step));
        }
    }
}
