// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * Request equality is semantic (ADR-0017 section 6): a canonical, versioned fingerprint computed from the decoded
 * request, with a fixed field order, normalised defaults and sorted maps and sets. It is never a comparison of serialised
 * bytes, which differ across languages and library versions. What is not part of a request's identity (the features it
 * states and the host instance it names) is left out, and the idempotency key is the key, not part of the comparison.
 */
final class Fingerprint {

    /** Bump when the canonical form changes, so two versions never compare equal by accident. */
    private static final String VERSION = "create/v3";

    /**
     * The key of the digest a secret is reduced to in a request identity: random per process, so a fingerprint (which is
     * retained) cannot be used to guess a secret offline, and never leaves this class. Two requests of one host process
     * are compared with it; records are never durable, so it never has to outlive the process.
     */
    private static final byte[] SECRET_KEY = secretKey();

    private static byte[] secretKey() {
        byte[] key = new byte[32];
        new java.security.SecureRandom().nextBytes(key);
        return key;
    }

    /** A keyed digest (HMAC-SHA-256) of a secret, as a hex text: what the request identity keeps of a write-only value. */
    private static String secretDigest(String secret) {
        try {
            javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
            mac.init(new javax.crypto.spec.SecretKeySpec(SECRET_KEY, "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(secret.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 is a required JDK algorithm", e);
        }
    }

    private Fingerprint() {}

    static String ofCreate(RemoteProto.CreateSessionRequest request) {
        StringBuilder canonical = new StringBuilder(VERSION).append('\n');
        field(canonical, "backend", request.getBackend());
        field(canonical, "options", sorted(request.getBackendOptionsMap()));
        clusterSpec(canonical, request.getSpecification());
        field(canonical, "capabilities", framedAll(new TreeSet<>(request.getDeclaredCapabilityIdsList())));
        field(canonical, "session-verifier", verifier(request.getSessionCredentialVerifier()));
        field(canonical, "recovery-verifier", request.hasRecoveryVerifier() ? verifier(request.getRecoveryVerifier()) : "none");
        return sha256(canonical.toString());
    }

    /** The canonical form of a cluster specification, shared by a session's creation and a scenario definition. */
    private static void clusterSpec(StringBuilder canonical, RemoteProto.ClusterSpec spec) {
        clusterSpec(canonical, spec, false);
    }

    /** {@code portable}: the logical cluster alone, with no endpoints and no security (they belong to a run's target). */
    private static void clusterSpec(StringBuilder canonical, RemoteProto.ClusterSpec spec, boolean portable) {
        field(canonical, "brokers", Integer.toString(spec.getBrokers()));
        List<String> topics = new ArrayList<>();
        for (RemoteProto.TopicSpec topic : spec.getTopicsList()) {
            topics.add(framed(topic.getName()) + topic.getPartitions() + sorted(topic.getConfigsMap()));
        }
        topics.sort(null);
        field(canonical, "topics", framedAll(topics));
        field(canonical, "release", spec.getKafkaRelease().getMajor() + "." + spec.getKafkaRelease().getMinor());
        field(canonical, "settings", sorted(spec.getBrokerSettingsMap()));
        if (!portable) {
            endpoints(canonical, spec.getEndpoints());
        }
        RemoteProto.TopicAutoCreation auto = spec.getTopicAutoCreation();
        field(canonical, "auto", auto.getEnabled() ? "on#" + auto.getPartitions() : "off");
        if (!portable) {
            field(canonical, "security", security(spec.getSecurity()));
        }
    }

    private static void endpoints(StringBuilder canonical, RemoteProto.EndpointSpec endpoints) {
        // The identity is of the EFFECTIVE configuration, with the defaulting of HostCore.endpoints (an absent message, an empty
        // one and the explicit defaults are one request). One that does not decode never opens anything, so it keeps its raw form.
        try {
            studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints effective = HostCore.endpoints(endpoints);
            field(canonical, "endpoints", framed(effective.bindHost()) + framed(effective.advertisedHost()) + effective.basePort().orElse(0));
        } catch (IllegalArgumentException invalid) {
            field(canonical, "endpoints", "raw:" + framed(endpoints.getBindHost()) + framed(endpoints.getAdvertisedHost())
                    + endpoints.getBasePort());
        }
    }

    /**
     * The identity of a security specification. Every public value is compared as it is, every WRITE-ONLY one (the private
     * key, a password) as a keyed digest, so a creation that differs only in a secret is a different request and a retained
     * fingerprint never holds a secret. Users are ordered by name: the set of principals is the meaning.
     */
    private static String security(RemoteProto.SecuritySpec security) {
        StringBuilder out = new StringBuilder();
        out.append(security.hasTls()
                ? "tls:" + framed(security.getTls().getCertificateChainPem()) + secretDigest(security.getTls().getPrivateKeyPem())
                : "tls:none");
        if (!security.hasSasl()) {
            return out.append("|sasl:none").toString();
        }
        List<String> users = new ArrayList<>();
        for (RemoteProto.SaslUserSpec user : security.getSasl().getUsersList()) {
            List<String> acls = new ArrayList<>();
            for (RemoteProto.AclEntrySpec acl : user.getAclsList()) {
                acls.add(acl.getResourceValue() + ":" + framed(acl.getName()) + acl.getPatternValue() + ":" + acl.getOperationValue() + ":" + acl.getAllow());
            }
            acls.sort(null);
            users.add(framed(user.getName()) + user.getMechanismValue() + ":" + secretDigest(user.getPassword()) + ":" + user.getSuperuser()
                    + framedAll(acls));
        }
        users.sort(null);
        return out.append("|sasl:").append(security.getSasl().getAuthorisation()).append(framedAll(users)).toString();
    }

    /** The identity of arming a connection rule: the session and the whole rule, compared by meaning. */
    static String ofArmConnection(String sessionId, RemoteProto.ConnectionRuleSpec rule) {
        StringBuilder canonical = new StringBuilder("arm-connection/v1\n");
        field(canonical, "session", sessionId);
        field(canonical, "rule", rule.getRuleId());
        RemoteProto.ConnectionSelectorSpec selector = rule.getSelector();
        field(canonical, "count", Integer.toUnsignedString(selector.getCount()));
        field(canonical, "broker", selector.hasBrokerId() ? Integer.toString(selector.getBrokerId()) : "any");
        field(canonical, "include-open", Boolean.toString(selector.getIncludeOpen()));
        RemoteProto.ConnectionActionSpec action = rule.getAction();
        switch (action.getKindCase()) {
            case REFUSE:
                field(canonical, "action", "refuse");
                break;
            case STOP_READING:
                field(canonical, "action", "stop-reading:" + optionalUnsigned(action.getStopReading().hasReleaseAfterMillis(), action.getStopReading().getReleaseAfterMillis()));
                break;
            case STALL_INPUT:
                field(canonical, "action", "stall-input:" + optionalLong(action.getStallInput().hasAfterBytes(), action.getStallInput().getAfterBytes())
                        + ":" + optionalUnsigned(action.getStallInput().hasReleaseAfterMillis(), action.getStallInput().getReleaseAfterMillis()));
                break;
            case STALL_OUTPUT:
                field(canonical, "action", "stall-output:" + optionalLong(action.getStallOutput().hasAfterBytes(), action.getStallOutput().getAfterBytes())
                        + ":" + optionalUnsigned(action.getStallOutput().hasReleaseAfterMillis(), action.getStallOutput().getReleaseAfterMillis()));
                break;
            case FRAGMENT_OUTPUT:
                RemoteProto.FragmentOutputAction fragment = action.getFragmentOutput();
                field(canonical, "action", "fragment-output:" + optionalUnsigned(fragment.hasChunkBytes(), fragment.getChunkBytes())
                        + ":" + optionalUnsigned(fragment.hasGapMillis(), fragment.getGapMillis())
                        + ":" + optionalUnsigned(fragment.hasReleaseAfterMillis(), fragment.getReleaseAfterMillis()));
                break;
            case THROTTLE_OUTPUT:
                RemoteProto.ThrottleOutputAction throttle = action.getThrottleOutput();
                field(canonical, "action", "throttle-output:" + optionalLong(throttle.hasBytesPerSecond(), throttle.getBytesPerSecond())
                        + ":" + optionalUnsigned(throttle.hasReleaseAfterMillis(), throttle.getReleaseAfterMillis()));
                break;
            case BLACKHOLE:
                RemoteProto.BlackholeAction hole = action.getBlackhole();
                field(canonical, "action", "blackhole:" + optionalLong(hole.hasInputAfterBytes(), hole.getInputAfterBytes())
                        + ":" + optionalLong(hole.hasOutputAfterBytes(), hole.getOutputAfterBytes())
                        + ":" + optionalUnsigned(hole.hasReleaseAfterMillis(), hole.getReleaseAfterMillis()));
                break;
            default:
                field(canonical, "action", "unset");
        }
        return sha256(canonical.toString());
    }

    /** The semantic identity of a cluster mutation: its kind and the values that decide what it does, never message bytes. */
    static String ofMutation(String sessionId, studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation mutation) {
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

    static String ofDisarmConnection(String sessionId, String ruleId) {
        return sha256("disarm-connection/v1\n" + framed(sessionId) + framed(ruleId));
    }

    /** The identity of the mutation a rule applies: what it means when it can be read, and its wire form when it cannot (it is refused later). */
    private static String mutation(RemoteProto.MutateStep step) {
        try {
            return ofMutation("", RemoteScenarios.mutation("fingerprint", step, true));
        } catch (RuntimeException unreadable) {
            return "unreadable:" + sha256(step.toString());
        }
    }

    private static String optionalUnsigned(boolean set, int value) {
        return set ? Integer.toUnsignedString(value) : "unset";
    }

    private static String optionalLong(boolean set, long value) {
        return set ? Long.toUnsignedString(value) : "unset";
    }

    /**
     * The identity of an arm: the session and the whole rule. A rule is compared by what it means (a selector that does not
     * name a topic is the same as an absent topic), never by bytes.
     */
    static String ofArm(String sessionId, RemoteProto.FaultRuleSpec rule) {
        StringBuilder canonical = new StringBuilder("arm/v1\n");
        field(canonical, "session", sessionId);
        field(canonical, "rule", rule.getRuleId());
        selector(canonical, rule.getSelector());
        field(canonical, "phase", Integer.toString(rule.getPhaseValue()));
        field(canonical, "action", actionKind(rule.getAction()));
        return sha256(canonical.toString());
    }

    private static void selector(StringBuilder canonical, RemoteProto.FaultSelector selector) {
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

    private static String actionKind(RemoteProto.FaultAction action) {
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

    /**
     * The identity of a scenario definition (D9): every field that decides what the run does, in a fixed order, with
     * maps sorted, the order of steps and assertions kept (it is meaning), a topic list sorted like a session's, and nothing
     * that is not part of the definition. Never the serialised bytes, which differ across languages and library versions
     * and carry unknown fields. Versioned, so two versions never compare equal by accident.
     */
    static String ofDefinition(RemoteProto.ScenarioDefinition definition) {
        return sha256("definition/v1\n" + definitionBody(definition));
    }

    /**
     * The identity of CREATING a run (#205): the portable definition and the execution target together, its own versioned domain
     * (never the old {@code run/v3}, which folded a backend into the definition). It is what an idempotency key is compared
     * with; the definition digest of the run's provenance is {@link #ofDefinition}, which no target influences. A write-only
     * value of the target (a private key, a password) is kept only as the keyed digest.
     */
    static String ofRunCreation(RemoteProto.ScenarioDefinition definition, RemoteProto.ExecutionTarget target) {
        StringBuilder canonical = new StringBuilder("run-creation/v1\n");
        field(canonical, "definition", framed(definitionBody(definition)));
        field(canonical, "backend", target.getBackend());
        field(canonical, "options", sorted(target.getBackendOptionsMap()));
        endpoints(canonical, target.getEndpoints());
        field(canonical, "security", security(target.getSecurity()));
        return sha256(canonical.toString());
    }

    static String ofRunCreation(RemoteProto.ScenarioDefinition definition, RemoteProto.ExecutionTarget target, boolean retainEvidence) {
        String base = ofRunCreation(definition, target);
        return retainEvidence ? sha256("run-creation-retain-terminal/v1\n" + base) : base;
    }

    static String ofActorBinding(RemoteProto.ActorBinding binding) {
        // No maps, secrets or unknown fields; order is validated against the definition.
        return sha256("actor-binding/v1\n" + java.util.Base64.getEncoder().encodeToString(binding.toByteArray()));
    }

    private static String definitionBody(RemoteProto.ScenarioDefinition definition) {
        StringBuilder canonical = new StringBuilder();
        field(canonical, "schema", Integer.toString(definition.getSchemaVersion()));
        field(canonical, "name", definition.getName());
        clusterSpec(canonical, definition.getCluster(), true);
        field(canonical, "deadline", Integer.toUnsignedString(definition.getDeadlineMillis()));
        field(canonical, "external", definition.getExternalWorkload() ? "yes" : "no");
        List<String> steps = new ArrayList<>();
        for (RemoteProto.ScenarioStep step : definition.getStepsList()) {
            steps.add(canonicalStep(step));
        }
        field(canonical, "steps", framedAll(steps));
        List<String> assertions = new ArrayList<>();
        for (RemoteProto.ScenarioAssertion assertion : definition.getAssertionsList()) {
            switch (assertion.getKindCase()) {
                case FAULT_APPLIED:
                    RemoteProto.FaultAppliedAssertion applied = assertion.getFaultApplied();
                    assertions.add("fault-applied:" + framed(applied.getRuleId())
                            + (applied.hasExactly() ? Integer.toUnsignedString(applied.getExactly()) : "unset"));
                    break;
                case FAULT_APPLICATION_WINDOW:
                    assertions.add("fault-application-window:"+framed(assertion.getFaultApplicationWindow().toString()));
                    break;
                case REQUEST_OBSERVED:
                    RemoteProto.RequestObservedAssertion observed = assertion.getRequestObserved();
                    assertions.add("request-observed:" + (observed.hasApiKey() ? Integer.toString(observed.getApiKey()) : "any") + ":"
                            + (observed.hasAtLeast() ? Integer.toUnsignedString(observed.getAtLeast()) : "unset"));
                    break;
                case COUNT:
                    assertions.add("count:" + framed(assertion.getCount().toString()));
                    break;
                case NEVER_OBSERVED:
                    assertions.add("never-observed:" + framed(assertion.getNeverObserved().toString()));
                    break;
                case OBSERVED_ORDER:
                    assertions.add("observed-order:" + framed(assertion.getObservedOrder().toString()));
                    break;
                case RECOVERY:
                    assertions.add("recovery:" + framed(assertion.getRecovery().toString()));
                    break;
                case STATE_INVARIANT:
                    assertions.add("state-invariant:" + framed(assertion.getStateInvariant().toString()));
                    break;
                case RETRY_IDENTITY:
                    assertions.add("retry-identity:" + framed(assertion.getRetryIdentity().toString()));
                    break;
                case EXACT_LOG:
                    var exact = assertion.getExactLog();
                    StringBuilder log = new StringBuilder("exact-log:");
                    field(log, "witness", exact.getWitness());
                    field(log, "topic", exact.getPartition().getTopic());
                    field(log, "partition", Integer.toString(exact.getPartition().getPartition()));
                    field(log, "start", exact.hasExpectedStart() ? Long.toString(exact.getExpectedStart()) : "unset");
                    field(log, "end", exact.hasExpectedEnd() ? Long.toString(exact.getExpectedEnd()) : "unset");
                    for (var record : exact.getRecordsList()) {
                        field(log, "offset", Long.toString(record.getOffset()));
                        field(log, "key", record.hasKey() ? java.util.Base64.getEncoder().encodeToString(record.getKey().toByteArray()) : "null");
                        field(log, "value", record.hasValue() ? java.util.Base64.getEncoder().encodeToString(record.getValue().toByteArray()) : "null");
                    }
                    assertions.add(log.toString());
                    break;
                case READBACK:
                    assertions.add("readback:" + framed(assertion.getReadback().toString()));
                    break;
                case ACTOR_READ:
                    assertions.add("actor-read:" + framed(assertion.getActorRead().toString()));
                    break;
                case ACTOR_WIRE:
                    assertions.add("actor-wire:" + framed(assertion.getActorWire().toString()));
                    break;
                case NO_LOSS:
                    assertions.add("no-loss:" + framed(assertion.getNoLoss().toString()));
                    break;
                case NO_UNJUSTIFIED_DUPLICATES:
                    assertions.add("no-unjustified-duplicates:" + framed(assertion.getNoUnjustifiedDuplicates().toString()));
                    break;
                case FAULT_EFFECTIVENESS:
                    assertions.add("fault-effectiveness:" + framed(assertion.getFaultEffectiveness().toString()));
                    break;
                case GROUP_CHURN:
                    assertions.add("group-churn:" + framed(assertion.getGroupChurn().toString()));
                    break;
                case TRANSACTION_PROTOCOL:
                    assertions.add("transaction-protocol:" + framed(assertion.getTransactionProtocol().toString()));
                    break;
                case GROUP_TRAFFIC:
                    assertions.add("group-traffic:" + framed(assertion.getGroupTraffic().toString()));
                    break;
                case GROUP_MEMBERSHIP:
                    assertions.add("group-membership:" + framed(assertion.getGroupMembership().toString()));
                    break;
                case REQUEST_API_ALLOWLIST:
                    assertions.add("request-api-allowlist:" + framed(assertion.getRequestApiAllowlist().toString()));
                    break;
                case METADATA_TOPOLOGY:
                    assertions.add("metadata-topology:" + framed(assertion.getMetadataTopology().toString()));
                    break;
                case LOG_VALUES:
                    assertions.add("log-values:" + framed(assertion.getLogValues().toString()));
                    break;
                case TOPOLOGY_RECOVERY:
                    assertions.add("topology-recovery:" + framed(assertion.getTopologyRecovery().toString()));
                    break;
                case TRANSACTION_REQUEST:
                    assertions.add("transaction-request:" + framed(assertion.getTransactionRequest().toString()));
                    break;
                case COMPRESSION_RETRY:
                    assertions.add("compression-retry:" + framed(assertion.getCompressionRetry().toString()));
                    break;
                case GROUP_PLACEMENT:
                    assertions.add("group-placement:"+framed(assertion.getGroupPlacement().toString()));break;
                case TRANSACTION_PLACEMENT:
                    assertions.add("transaction-placement:"+framed(assertion.getTransactionPlacement().toString()));break;
                case BATCH_OFFSET_FETCH:
                    assertions.add("batch-offset-fetch:"+framed(assertion.getBatchOffsetFetch().toString()));break;
                case GROUP_BINDING:
                    assertions.add("group-binding:"+framed(assertion.getGroupBinding().toString()));break;
                case COORDINATOR_LOOKUP:
                    assertions.add("coordinator-lookup:"+framed(assertion.getCoordinatorLookup().toString()));break;
                case COORDINATOR_INIT:
                    assertions.add("coordinator-init:"+framed(assertion.getCoordinatorInit().toString()));break;
                case COORDINATOR_MOVED:
                    assertions.add("coordinator-moved:"+framed(assertion.getCoordinatorMoved().toString()));break;
                case TRANSACTION_COORDINATOR_RECOVERY:
                    assertions.add("transaction-coordinator-recovery:" + framed(assertion.getTransactionCoordinatorRecovery().toString()));
                    break;
                case COORDINATOR_ROUTE:
                    assertions.add("coordinator-route:" + framed(assertion.getCoordinatorRoute().toString()));
                    break;
                case CONTROLLER_CREATE: assertions.add("controller-create:"+framed(assertion.getControllerCreate().toString()));break;
                case NEGOTIATED_VERSIONS: assertions.add("negotiated-versions:"+framed(assertion.getNegotiatedVersions().toString()));break;
                case METADATA_PIPELINE: assertions.add("metadata-pipeline:"+framed(assertion.getMetadataPipeline().toString()));break;
                case MEMBER_REQUEST: assertions.add("member-request:"+framed(assertion.getMemberRequest().toString()));break;
                case HELD_MEMBER_RESPONSE: assertions.add("held-member-response:"+framed(assertion.getHeldMemberResponse().toString()));break;
                case SHARE_COORDINATOR: assertions.add("share-coordinator:"+framed(assertion.getShareCoordinator().toString()));break;
                case OVERLAPPING_INIT: assertions.add("overlapping-init:"+framed(assertion.getOverlappingInit().toString()));break;
                case DEPARTED_COMMIT: assertions.add("departed-commit:"+framed(assertion.getDepartedCommit().toString()));break;
                case TOPIC_ID_FETCH: assertions.add("topic-id-fetch:"+framed(assertion.getTopicIdFetch().toString()));break;
                case RAW_DISCONNECT: assertions.add("raw-disconnect:"+framed(assertion.getRawDisconnect().toString()));break;
                case WIRE_ACKS: assertions.add("wire-acks:"+framed(assertion.getWireAcks().toString()));break;
                case TRANSACTION_RESOLUTION: assertions.add("transaction-resolution:"+framed(assertion.getTransactionResolution().toString()));break;
                case GROUP_MOVE_TRIGGER: assertions.add("group-move-trigger:"+framed(assertion.getGroupMoveTrigger().toString()));break;
                case TRANSACTION_CLOSED: assertions.add("transaction-closed:"+framed(assertion.getTransactionClosed().toString()));break;
                case APPLIED_RESPONSE: assertions.add("applied-response:"+framed(assertion.getAppliedResponse().toString()));break;
                case BATCH_PRODUCE: assertions.add("batch-produce:"+framed(assertion.getBatchProduce().toString()));break;
                case KEYED_LOG: assertions.add("keyed-log:"+framed(assertion.getKeyedLog().toString()));break;
                case BROKER_LIFECYCLE: assertions.add("broker-lifecycle:"+framed(assertion.getBrokerLifecycle().toString()));break;
                case CONNECTION_REJECTION: assertions.add("connection-rejection:"+framed(assertion.getConnectionRejection().toString()));break;
                case FAULT_RESULT: assertions.add("fault-result:"+framed(assertion.getFaultResult().toString()));break;
                case GROUP_RESPONSE: assertions.add("group-response:"+framed(assertion.getGroupResponse().toString()));break;
                case GROUP_OUTAGE: assertions.add("group-outage:"+framed(assertion.getGroupOutage().toString()));break;
                case LEADER_EPOCH_HISTORY:
                    assertions.add("leader-epoch-history:"+framed(assertion.getLeaderEpochHistory().toString()));break;
                case FETCH_FORGOTTEN:
                    assertions.add("fetch-forgotten:"+framed(assertion.getFetchForgotten().toString()));break;
                case FETCH_SESSION_MOVE:
                    assertions.add("fetch-session-move:"+framed(assertion.getFetchSessionMove().toString()));break;
                case FETCH_LEADER_TRANSITION:
                    assertions.add("fetch-leader-transition:" + framed(assertion.getFetchLeaderTransition().toString()));
                    break;
                case NATIVE_PRODUCER_IDENTITY:
                    assertions.add("native-producer-identity:" + framed(assertion.getNativeProducerIdentity().toString()));
                    break;
                case FETCH_SESSION_WINDOWS:
                    assertions.add("fetch-session-windows:" + framed(assertion.getFetchSessionWindows().toString()));
                    break;
                case FETCH_SESSION:
                    assertions.add("fetch-session:" + framed(assertion.getFetchSession().toString()));
                    break;
                case PARTITION_RESPONSE_WINDOW:
                    assertions.add("partition-response-window:" + framed(assertion.getPartitionResponseWindow().toString()));
                    break;
                case PARTITION_TRAFFIC:
                    assertions.add("partition-traffic:" + framed(assertion.getPartitionTraffic().toString()));
                    break;
                case PRODUCER_REINITIALIZATION:
                    assertions.add("producer-reinitialization:" + framed(assertion.getProducerReinitialization().toString()));
                    break;
                case PARTITION_REQUEST_WINDOW:
                    assertions.add("partition-request-window:" + framed(assertion.getPartitionRequestWindow().toString()));
                    break;
                case GROUP_RECOVERY:
                    assertions.add("group-recovery:" + framed(assertion.getGroupRecovery().toString()));
                    break;
                case TRANSACTION_VISIBILITY:
                    assertions.add("transaction-visibility:" + framed(assertion.getTransactionVisibility().toString()));
                    break;
                default:
                    assertions.add("unset");
                    break;
            }
        }
        field(canonical, "assertions", framedAll(assertions));
        // No maps or unknown fields in the actor-plan vocabulary; preserve action order and oneof presence.
        if (definition.hasActorWorkload()) field(canonical,"actor-workload/v1",RemoteActorWorkloads.encode(RemoteActorWorkloads.decode(definition.getActorWorkload())).toString());
        // A set: order and repetition are not meaning. Absent when empty, so a definition that states none keeps its digest.
        if (definition.getStatedCapabilityIdsCount() > 0)
            field(canonical, "stated-capabilities/v1", framedAll(new java.util.TreeSet<>(definition.getStatedCapabilityIdsList()).stream().toList()));
        List<String> parameters = new ArrayList<>();
        for (RemoteProto.ParameterDecl parameter : definition.getParametersList()) {
            parameters.add(canonicalParameter(parameter));
        }
        field(canonical, "parameters", framedAll(parameters));
        field(canonical, "arguments", sorted(definition.getArgumentsMap()));
        // Fragments are a set by name: the order they are declared in is not part of the meaning.
        java.util.TreeMap<String, String> fragments = new java.util.TreeMap<>();
        for (RemoteProto.FragmentDecl fragment : definition.getFragmentsList()) {
            StringBuilder one = new StringBuilder();
            List<String> declared = new ArrayList<>();
            fragment.getParametersList().forEach(parameter -> declared.add(canonicalParameter(parameter)));
            field(one, "parameters", framedAll(declared));
            List<String> body = new ArrayList<>();
            fragment.getStepsList().forEach(step -> body.add(canonicalStep(step)));
            field(one, "steps", framedAll(body));
            fragments.merge(fragment.getName(), one.toString(), (a, b) -> a + "|duplicate|" + b);
        }
        field(canonical, "fragments", sorted(fragments));
        field(canonical, "revision", definition.getRevision());
        // Variants are a set by name (a selection never depends on their order); a requirement or a premise is a set as well.
        java.util.TreeMap<String, String> variants = new java.util.TreeMap<>();
        for (RemoteProto.VariantSpec variant : definition.getVariantsList()) {
            StringBuilder one = new StringBuilder();
            field(one, "applicability", framedAll(sortedRequirements(variant.getApplicabilityList())));
            field(one, "steps", canonicalSteps(variant.getStepsList()));
            java.util.TreeSet<String> premises = new java.util.TreeSet<>();
            variant.getPremisesList().forEach(premise -> premises.add(canonicalPremise(premise)));
            field(one, "premises", framedAll(premises));
            variants.merge(variant.getName(), one.toString(), (a, b) -> a + "|duplicate|" + b);
        }
        field(canonical, "variants", sorted(variants));
        field(canonical, "requirements", framedAll(sortedRequirements(definition.getRequirementsList())));
        if (definition.hasClient()) {
            java.util.TreeSet<String> modes = new java.util.TreeSet<>(definition.getClient().getModesList());
            field(canonical, "client", framed(definition.getClient().getLibrary()) + framedAll(modes));
        } else {
            field(canonical, "client", "undeclared");
        }
        return canonical.toString();
    }

    private static java.util.TreeSet<String> sortedRequirements(List<RemoteProto.CompatibilityRequirementSpec> requirements) {
        java.util.TreeSet<String> all = new java.util.TreeSet<>();
        requirements.forEach(requirement -> all.add(canonicalRequirement(requirement)));
        return all;
    }

    private static String range(boolean hasApi, int api, boolean hasMin, int min, boolean hasMax, int max) {
        return (hasApi ? Integer.toString(api) : "unset") + ":" + (hasMin ? Integer.toUnsignedString(min) : "unset") + ":"
                + (hasMax ? Integer.toUnsignedString(max) : "unset");
    }

    private static String canonicalRequirement(RemoteProto.CompatibilityRequirementSpec requirement) {
        switch (requirement.getKindCase()) {
            case API_VERSIONS:
                RemoteProto.ApiVersionsRequirement api = requirement.getApiVersions();
                return "api-versions:" + range(api.hasApiKey(), api.getApiKey(), api.hasMin(), api.getMin(), api.hasMax(), api.getMax());
            case FEATURE:
                RemoteProto.FeatureRequirement feature = requirement.getFeature();
                return "feature:" + framed(feature.getFeature()) + feature.getStateValue() + ":"
                        + (feature.hasMinLevel() ? Integer.toUnsignedString(feature.getMinLevel()) : "-");
            case CLIENT_MODE:
                return "client-mode:" + framed(requirement.getClientMode().getMode());
            default:
                return "unset";
        }
    }

    private static String canonicalPremise(RemoteProto.PremiseSpec premise) {
        if (premise.getKindCase() == RemoteProto.PremiseSpec.KindCase.API_VERSION_OBSERVED) {
            RemoteProto.ApiVersionObservedPremise observed = premise.getApiVersionObserved();
            return "api-version-observed:" + range(observed.hasApiKey(), observed.getApiKey(), observed.hasMin(), observed.getMin(),
                    observed.hasMax(), observed.getMax());
        }
        return "unset";
    }

    private static String canonicalParameter(RemoteProto.ParameterDecl parameter) {
        return framed(parameter.getName()) + parameter.getTypeValue() + ":"
                + (parameter.hasPattern() ? framed(parameter.getPattern()) : "-")
                + (parameter.hasMin() ? Long.toString(parameter.getMin()) : "-") + ":"
                + (parameter.hasMax() ? Long.toString(parameter.getMax()) : "-") + ":"
                + (parameter.hasDefaultValue() ? framed(parameter.getDefaultValue()) : "-");
    }

    private static String canonicalSteps(List<RemoteProto.ScenarioStep> steps) {
        List<String> all = new ArrayList<>();
        steps.forEach(step -> all.add(canonicalStep(step)));
        return framedAll(all);
    }

    private static String canonicalCondition(RemoteProto.ScenarioCondition condition) {
        switch (condition.getKindCase()) {
            case WITNESS_ANSWERED:
                return "answered:" + framed(condition.getWitnessAnswered().getWitness());
            case PARTITION_END_AT_LEAST:
                RemoteProto.PartitionEndAtLeastCondition at = condition.getPartitionEndAtLeast();
                return "end-at-least:" + framed(at.getWitness()) + framed(at.getPartition().getTopic()) + at.getPartition().getPartition() + ":"
                        + (at.hasOffset() ? Long.toUnsignedString(at.getOffset()) : "unset");
            default:
                return "unset";
        }
    }

    /** One step, canonically; a composite includes its parts, so two definitions are equal only if every part is. */
    private static String canonicalStep(RemoteProto.ScenarioStep step) {
        StringBuilder one = new StringBuilder();
        switch (step.getKindCase()) {
            case START_WORKLOAD:
                one.append("start-workload\n");
                break;
            case AWAIT_WORKLOAD:
                one.append("await-workload\n");
                break;
            case AWAIT_WORKLOAD_CHECKPOINT:
                one.append("await-workload-checkpoint\n");
                field(one, "name", step.getAwaitWorkloadCheckpoint().getName());
                if(step.getAwaitWorkloadCheckpoint().getLiveControlLane()) field(one,"live-control-lane","true");
                break;
            case RESUME_WORKLOAD:
                one.append("resume-workload\n");
                field(one, "name", step.getResumeWorkload().getName());
                break;
            case PREPARE_OBSERVATION:
                one.append("prepare-observation\n");
                field(one, "rule", step.getPrepareObservation().getRuleId());
                selector(one, step.getPrepareObservation().getSelector());
                break;
            case AWAIT_OBSERVATION:
                one.append("await-observation\n");
                field(one, "rule", step.getAwaitObservation().getRuleId());
                if(step.getAwaitObservation().hasTimeoutMillis()) field(one,"timeout",Integer.toString(step.getAwaitObservation().getTimeoutMillis()));
                break;
            case ARM:
                RemoteProto.FaultRuleSpec rule = step.getArm().getRule();
                one.append("arm\n");
                field(one, "rule", rule.getRuleId());
                selector(one, rule.getSelector());
                field(one, "phase", Integer.toString(rule.getPhaseValue()));
                field(one, "action", actionKind(rule.getAction()));
                break;
            case PLACE_GROUP_AWAY_FROM_SHARE: one.append("place-group-away-from-share\n");field(one,"key",step.getPlaceGroupAwayFromShare().toString());break;
            case PLACE_TRANSACTION_COORDINATOR:
                one.append("place-transaction-coordinator\n");field(one,"transactional-id",step.getPlaceTransactionCoordinator().getTransactionalId());field(one,"broker",step.getPlaceTransactionCoordinator().hasBroker()?Integer.toString(step.getPlaceTransactionCoordinator().getBroker()):"unset");break;
            case PLACE_GROUP_COORDINATOR:
                one.append("place-group-coordinator\n");field(one,"group",step.getPlaceGroupCoordinator().getGroup());field(one,"broker",step.getPlaceGroupCoordinator().hasBroker()?Integer.toString(step.getPlaceGroupCoordinator().getBroker()):"unset");break;
            case AWAIT_PARTITION_PROGRESS: one.append("await-partition-progress\n");field(one,"parameters",step.getAwaitPartitionProgress().toString());break;
            case AWAIT_CONNECTION_REJECTION: one.append("await-connection-rejection\n");field(one,"parameters",step.getAwaitConnectionRejection().toString());break;
            case AWAIT_GROUP_EMPTY:
                one.append("await-group-empty\n");field(one,"name",step.getAwaitGroupEmpty().getName());field(one,"prior",step.getAwaitGroupEmpty().getPriorWitness());field(one,"group",step.getAwaitGroupEmpty().getGroup());field(one,"timeout",Integer.toString(step.getAwaitGroupEmpty().getTimeoutMillis()));break;
            case AWAIT_TRANSACTION_EXPIRY:
                one.append("await-transaction-expiry\n");
                field(one,"name",step.getAwaitTransactionExpiry().getName());
                field(one,"prior",step.getAwaitTransactionExpiry().getPriorWitness());
                field(one,"transactional-id",step.getAwaitTransactionExpiry().getTransactionalId());
                field(one,"expected-timeout",Integer.toString(step.getAwaitTransactionExpiry().getExpectedTimeoutMillis()));
                field(one,"timeout",Integer.toString(step.getAwaitTransactionExpiry().getTimeoutMillis()));
                break;
            case AWAIT_INCREMENTAL_FETCH:
                one.append("await-incremental-fetch\n");
                field(one,"broker",Integer.toString(step.getAwaitIncrementalFetch().getBroker()));
                field(one,"timeout-millis",Integer.toString(step.getAwaitIncrementalFetch().getTimeoutMillis()));
                if(step.getAwaitIncrementalFetch().hasMinimumConnections())field(one,"minimum-connections",Integer.toString(step.getAwaitIncrementalFetch().getMinimumConnections()));
                if(step.getAwaitIncrementalFetch().getMinimumForgotten()!=0)field(one,"minimum-forgotten",Integer.toString(step.getAwaitIncrementalFetch().getMinimumForgotten()));
                if(step.getAwaitIncrementalFetch().hasAfterWitness())field(one,"after-witness",step.getAwaitIncrementalFetch().getAfterWitness());
                break;
            case AWAIT_FAULT_MATCHED:
                one.append("await-fault-matched\n");field(one,"rule",step.getAwaitFaultMatched().getRuleId());field(one,"timeout-millis",Integer.toString(step.getAwaitFaultMatched().getTimeoutMillis()));break;
            case AWAIT_FAULT_APPLIED:
                one.append("await-fault-applied\n");
                field(one,"rule",step.getAwaitFaultApplied().getRuleId());
                field(one,"timeout-millis",Integer.toString(step.getAwaitFaultApplied().getTimeoutMillis()));
                break;
            case AWAIT_HOLD:
                one.append("await-hold\n");
                field(one,"rule",step.getAwaitHold().getRuleId());
                if(step.getAwaitHold().hasResponseWithheldTimeoutMillis()) field(one,"response-withheld-timeout-millis",Long.toString(step.getAwaitHold().getResponseWithheldTimeoutMillis()));
                break;
            case DISARM_FAULT:
                one.append("disarm-fault\n");
                field(one,"rule",step.getDisarmFault().getRuleId());
                break;
            case RELEASE_HOLD:
                one.append("release-hold\n");
                field(one, "rule", step.getReleaseHold().getRuleId());
                if(step.getReleaseHold().hasSeverCoordinatorWitness()) field(one,"sever-coordinator-witness",step.getReleaseHold().getSeverCoordinatorWitness());
                if(step.getReleaseHold().hasPeerCloseTimeoutMillis())field(one,"peer-close-timeout",Integer.toUnsignedString(step.getReleaseHold().getPeerCloseTimeoutMillis()));
                break;
            case PARALLEL:
                one.append("parallel\n");
                field(one, "name", step.getParallel().getName());
                field(one, "join", Integer.toString(step.getParallel().getJoinValue()));
                List<String> branches = new ArrayList<>();
                for (RemoteProto.BranchSpec branch : step.getParallel().getBranchesList()) {
                    branches.add(framed(branch.getName()) + canonicalSteps(branch.getStepsList()));
                }
                field(one, "branches", framedAll(branches));
                break;
            case CONDITIONAL:
                one.append("conditional\n");
                field(one, "name", step.getConditional().getName());
                field(one, "condition", canonicalCondition(step.getConditional().getCondition()));
                field(one, "then", canonicalSteps(step.getConditional().getThenList()));
                field(one, "otherwise", canonicalSteps(step.getConditional().getOtherwiseList()));
                break;
            case REPEAT:
                one.append("repeat\n");
                field(one, "name", step.getRepeat().getName());
                field(one, "max", Integer.toUnsignedString(step.getRepeat().getMaxIterations()));
                field(one, "until", step.getRepeat().hasUntil() ? canonicalCondition(step.getRepeat().getUntil()) : "none");
                field(one, "body", canonicalSteps(step.getRepeat().getBodyList()));
                break;
            case BARRIER:
                one.append("barrier\n");
                field(one, "name", step.getBarrier().getName());
                break;
            case AWAIT_SIGNAL:
                one.append("await-signal\n");
                field(one, "name", step.getAwaitSignal().getName());
                break;
            case INVOKE:
                one.append("invoke\n");
                field(one, "fragment", step.getInvoke().getFragment());
                field(one, "arguments", sorted(step.getInvoke().getArgumentsMap()));
                break;
            case WITNESS:
                one.append("witness\n");
                field(one, "name", step.getWitness().getName());
                field(one, "timing", Integer.toString(step.getWitness().getTimingValue()));
                List<String> partitions = new ArrayList<>();
                step.getWitness().getPartitionsList().forEach(partition -> partitions.add(framed(partition.getTopic()) + partition.getPartition()));
                java.util.Collections.sort(partitions);
                field(one, "partitions", framedAll(partitions));
                // The text form of a message is deterministic (fields in number order, maps by key, presence kept).
                field(one, "query", step.getWitness().hasQuery() ? step.getWitness().getQuery().toString() : "-");
                field(one, "minimum", Integer.toString(step.getWitness().getMinimumValue()));
                break;
            case MUTATE:
                one.append("mutate\n");
                field(one, "mutation", step.getMutate().toString());
                break;
            case MUTATE_DURING_WORKLOAD:
                one.append("mutate-during-workload\n");
                field(one, "mutation", step.getMutateDuringWorkload().toString());
                break;
            default:
                one.append("unset\n");
                break;
        }
        return one.toString();
    }

    static String ofDisarm(String sessionId, String ruleId) {
        return sha256("disarm/v1\n" + framed(sessionId) + framed(ruleId));
    }

    static String ofRelease(String sessionId, String ruleId) {
        return sha256("release-hold/v1\n" + framed(sessionId) + framed(ruleId));
    }

    static String ofDisarmAll(String sessionId) {
        return sha256("disarm-all/v1\n" + framed(sessionId));
    }

    private static String verifier(RemoteProto.CredentialVerifier verifier) {
        return verifier.getAlgorithm() + ":" + HexFormat.of().formatHex(verifier.getDigest().toByteArray());
    }

    /** Length-framed, so no choice of keys and values can read as another. Order independent: sorted by key. */
    private static String sorted(Map<String, String> map) {
        StringBuilder out = new StringBuilder("{");
        new TreeMap<>(map).forEach((k, v) -> out.append(framed(k)).append(framed(v)));
        return out.append('}').toString();
    }

    private static String framed(String value) {
        return value.length() + ":" + value + ";";
    }

    private static String framedAll(Iterable<String> values) {
        StringBuilder out = new StringBuilder("[");
        values.forEach(v -> out.append(framed(v)));
        return out.append(']').toString();
    }

    private static void field(StringBuilder out, String name, String value) {
        out.append(name).append(':').append(value.length()).append(':').append(value).append('\n');
    }

    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required of every JVM", e);
        }
    }
}
