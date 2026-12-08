// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import studio.goodlabs.kafka.kestrel.adapters.grpc.wire.ControlProto;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.BrokerEndpoints;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity;
import studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslSettings;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslUser;
import studio.goodlabs.kafka.kestrel.domain.cluster.TlsSettings;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicAutoCreation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClusterCompatibility;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureState;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureStatus;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionCloseReason;
import studio.goodlabs.kafka.kestrel.domain.event.ConnectionId;
import studio.goodlabs.kafka.kestrel.domain.event.EventId;
import studio.goodlabs.kafka.kestrel.domain.event.CoordinatorKeys;
import studio.goodlabs.kafka.kestrel.domain.event.FetchSession;
import studio.goodlabs.kafka.kestrel.domain.event.GroupMember;
import studio.goodlabs.kafka.kestrel.domain.event.HoldCause;
import studio.goodlabs.kafka.kestrel.domain.event.HoldId;
import studio.goodlabs.kafka.kestrel.domain.event.HoldOutcome;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseDelivery;
import studio.goodlabs.kafka.kestrel.domain.event.HoldState;
import studio.goodlabs.kafka.kestrel.domain.event.PartitionReference;
import studio.goodlabs.kafka.kestrel.domain.event.ProduceCompression;
import studio.goodlabs.kafka.kestrel.domain.event.ProducerIdentity;
import studio.goodlabs.kafka.kestrel.domain.event.RequestDetails;
import studio.goodlabs.kafka.kestrel.domain.event.RequestGroups;
import studio.goodlabs.kafka.kestrel.domain.event.RequestTopics;
import studio.goodlabs.kafka.kestrel.domain.event.RequestId;
import studio.goodlabs.kafka.kestrel.domain.event.ResponseErrors;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.event.TopicReference;
import studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionAction;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.ResponsePatch;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaRelease;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.state.ConsistencyGuarantee;
import studio.goodlabs.kafka.kestrel.domain.state.ReadIsolation;
import studio.goodlabs.kafka.kestrel.domain.state.StateAnswer;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.state.StateSnapshot;
import studio.goodlabs.kafka.kestrel.domain.state.StateValue;

/**
 * The one place domain types are mapped to and from the generated wire types (ADR-0010).
 *
 * <p>Both directions live here: the client direction is what the adapter uses, and the server
 * direction is its mirror, used by a Java host of the protocol (the in-process test server) and
 * by the round-trip tests that prove the two agree. Anything on the wire that is not a legal
 * value, such as an unset oneof, an unspecified enum or a number the domain refuses, is a
 * protocol violation and surfaces as {@link BackendError.TransportFailure}: it is never defaulted.
 */
public final class WireMapper {

    private WireMapper() {}

    // --- failures ---

    static BackendError.TransportFailure violation(String what) {
        return new BackendError.TransportFailure("control protocol violation: " + what, null);
    }

    /** Runs a mapping, turning a domain refusal of a wire value into a protocol violation. */
    public static <T> T checked(String what, java.util.function.Supplier<T> mapping) {
        try {
            return mapping.get();
        } catch (BackendError e) {
            throw e;
        } catch (RuntimeException e) {
            throw new BackendError.TransportFailure("control protocol violation: " + what + ": " + e.getMessage(), e);
        }
    }

    // --- capabilities ---

    public static Set<CapabilityId> capabilities(List<String> ids) {
        Set<CapabilityId> result = new LinkedHashSet<>();
        for (String id : ids) {
            result.add(checked("capability id", () -> new CapabilityId(id)));
        }
        return result;
    }

    public static List<String> capabilityIds(Set<CapabilityId> capabilities) {
        List<String> ids = new ArrayList<>();
        capabilities.forEach(c -> ids.add(c.value()));
        return ids;
    }

    public static List<String> requirementIds(Set<CapabilityRequirement> required) {
        List<String> ids = new ArrayList<>();
        required.forEach(r -> ids.add(r.id().value()));
        return ids;
    }

    public static Set<CapabilityRequirement> requirements(List<String> ids) {
        Set<CapabilityRequirement> result = new LinkedHashSet<>();
        for (String id : ids) {
            result.add(checked("capability requirement", () -> CapabilityRequirement.of(id)));
        }
        return result;
    }

    // --- cluster specification ---

    public static ControlProto.ClusterSpec toWire(ClusterSpecification spec) {
        ControlProto.ClusterSpec.Builder builder = ControlProto.ClusterSpec.newBuilder()
                .setBrokers(spec.brokers())
                .setKafkaRelease(toWire(spec.target().release()))
                .putAllBrokerSettings(spec.target().brokerSettings());
        for (TopicSpec topic : spec.topics()) {
            builder.addTopics(toWire(topic));
        }
        TopicAutoCreation autoCreation = spec.autoCreation();
        if (autoCreation.enabled()) {
            builder.setTopicAutoCreation(ControlProto.TopicAutoCreation.newBuilder()
                    .setEnabled(true)
                    .setPartitions(autoCreation.partitions()));
        }
        BrokerEndpoints endpoints = spec.endpoints();
        ControlProto.EndpointSpec.Builder wire = ControlProto.EndpointSpec.newBuilder()
                .setBindHost(endpoints.bindHost())
                .setAdvertisedHost(endpoints.advertisedHost());
        endpoints.basePort().ifPresent(wire::setBasePort);
        builder.setEndpoints(wire);
        if (!spec.security().isNone()) {
            ControlProto.SecuritySpec.Builder security = ControlProto.SecuritySpec.newBuilder();
            spec.security().tls().ifPresent(tls -> security.setTls(ControlProto.TlsSpec.newBuilder()
                    .setCertificateChainPem(tls.certificateChainPem())
                    .setPrivateKeyPem(tls.privateKeyPem())));
            spec.security().sasl().ifPresent(sasl -> {
                ControlProto.SaslSpec.Builder wireSasl = ControlProto.SaslSpec.newBuilder().setAuthorisation(sasl.authorisation());
                for (SaslUser user : sasl.users()) {
                    ControlProto.SaslUser.Builder wireUser = ControlProto.SaslUser.newBuilder()
                            .setMechanism(toWire(user.mechanism()))
                            .setName(user.name())
                            .setPassword(user.password())
                            .setSuperuser(user.superuser());
                    for (AclEntry entry : user.acls()) {
                        wireUser.addAcls(ControlProto.AclEntry.newBuilder()
                                .setResource(toWire(entry.resource()))
                                .setName(entry.name())
                                .setPattern(toWire(entry.pattern()))
                                .setOperation(toWire(entry.operation()))
                                .setAllow(entry.allow()));
                    }
                    wireSasl.addUsers(wireUser);
                }
                security.setSasl(wireSasl);
            });
            builder.setSecurity(security);
        }
        return builder.build();
    }

    public static ClusterSpecification fromWire(ControlProto.ClusterSpec spec) {
        return checked("cluster specification", () -> {
            List<TopicSpec> topics = new ArrayList<>();
            for (ControlProto.TopicSpec topic : spec.getTopicsList()) {
                topics.add(fromWire(topic));
            }
            if (!spec.hasKafkaRelease()) {
                throw new IllegalArgumentException("the cluster specification names no Kafka release");
            }
            KafkaTarget target = new KafkaTarget(fromWire(spec.getKafkaRelease()), spec.getBrokerSettingsMap());
            // Absent means the default, which a backend that predates the field also assumes.
            BrokerEndpoints endpoints = BrokerEndpoints.LOOPBACK;
            if (spec.hasEndpoints()) {
                ControlProto.EndpointSpec wire = spec.getEndpoints();
                String bind = wire.getBindHost().isEmpty() ? BrokerEndpoints.LOOPBACK.bindHost() : wire.getBindHost();
                String advertised = wire.getAdvertisedHost().isEmpty() ? bind : wire.getAdvertisedHost();
                endpoints = new BrokerEndpoints(
                        bind, advertised, wire.getBasePort() == 0 ? OptionalInt.empty() : OptionalInt.of(wire.getBasePort()));
            }
            // Absent means a topic is created only by being asked for.
            TopicAutoCreation autoCreation = TopicAutoCreation.DISABLED;
            if (spec.hasTopicAutoCreation() && spec.getTopicAutoCreation().getEnabled()) {
                autoCreation = TopicAutoCreation.enabled(spec.getTopicAutoCreation().getPartitions());
            }
            // Absent means plaintext.
            ClusterSecurity security = ClusterSecurity.NONE;
            if (spec.hasSecurity() && spec.getSecurity().hasTls()) {
                ControlProto.TlsSpec tls = spec.getSecurity().getTls();
                security = ClusterSecurity.withTls(new TlsSettings(tls.getCertificateChainPem(), tls.getPrivateKeyPem()));
            }
            if (spec.hasSecurity() && spec.getSecurity().hasSasl()) {
                ControlProto.SaslSpec wire = spec.getSecurity().getSasl();
                List<SaslUser> users = new ArrayList<>();
                for (ControlProto.SaslUser user : wire.getUsersList()) {
                    List<AclEntry> acls = new ArrayList<>();
                    for (ControlProto.AclEntry entry : user.getAclsList()) {
                        acls.add(new AclEntry(
                                fromWire(entry.getResource()),
                                entry.getName(),
                                fromWire(entry.getPattern()),
                                fromWire(entry.getOperation()),
                                entry.getAllow()));
                    }
                    users.add(new SaslUser(fromWire(user.getMechanism()), user.getName(), user.getPassword(), user.getSuperuser(), acls));
                }
                security = security.andSasl(new SaslSettings(users, wire.getAuthorisation()));
            }
            return new ClusterSpecification(spec.getBrokers(), topics, target, endpoints, autoCreation, security);
        });
    }

    // --- security enums: every value is explicit, and an unspecified or unknown one is a protocol violation ---

    static ControlProto.SaslMechanism toWire(SaslMechanism mechanism) {
        switch (mechanism) {
            case PLAIN:
                return ControlProto.SaslMechanism.SASL_MECHANISM_PLAIN;
            case SCRAM_SHA_256:
                return ControlProto.SaslMechanism.SASL_MECHANISM_SCRAM_SHA_256;
            case SCRAM_SHA_512:
                return ControlProto.SaslMechanism.SASL_MECHANISM_SCRAM_SHA_512;
            default:
                throw new IllegalArgumentException("unmapped SASL mechanism " + mechanism);
        }
    }

    static SaslMechanism fromWire(ControlProto.SaslMechanism mechanism) {
        switch (mechanism) {
            case SASL_MECHANISM_PLAIN:
                return SaslMechanism.PLAIN;
            case SASL_MECHANISM_SCRAM_SHA_256:
                return SaslMechanism.SCRAM_SHA_256;
            case SASL_MECHANISM_SCRAM_SHA_512:
                return SaslMechanism.SCRAM_SHA_512;
            default:
                throw new IllegalArgumentException("unknown SASL mechanism " + mechanism);
        }
    }

    static ControlProto.AclResource toWire(AclEntry.Resource resource) {
        switch (resource) {
            case TOPIC:
                return ControlProto.AclResource.ACL_RESOURCE_TOPIC;
            case GROUP:
                return ControlProto.AclResource.ACL_RESOURCE_GROUP;
            case CLUSTER:
                return ControlProto.AclResource.ACL_RESOURCE_CLUSTER;
            case TRANSACTIONAL_ID:
                return ControlProto.AclResource.ACL_RESOURCE_TRANSACTIONAL_ID;
            default:
                throw new IllegalArgumentException("unmapped ACL resource " + resource);
        }
    }

    static AclEntry.Resource fromWire(ControlProto.AclResource resource) {
        switch (resource) {
            case ACL_RESOURCE_TOPIC:
                return AclEntry.Resource.TOPIC;
            case ACL_RESOURCE_GROUP:
                return AclEntry.Resource.GROUP;
            case ACL_RESOURCE_CLUSTER:
                return AclEntry.Resource.CLUSTER;
            case ACL_RESOURCE_TRANSACTIONAL_ID:
                return AclEntry.Resource.TRANSACTIONAL_ID;
            default:
                throw new IllegalArgumentException("unknown ACL resource " + resource);
        }
    }

    static ControlProto.AclPattern toWire(AclEntry.Pattern pattern) {
        switch (pattern) {
            case LITERAL:
                return ControlProto.AclPattern.ACL_PATTERN_LITERAL;
            case PREFIXED:
                return ControlProto.AclPattern.ACL_PATTERN_PREFIXED;
            default:
                throw new IllegalArgumentException("unmapped ACL pattern " + pattern);
        }
    }

    static AclEntry.Pattern fromWire(ControlProto.AclPattern pattern) {
        switch (pattern) {
            case ACL_PATTERN_LITERAL:
                return AclEntry.Pattern.LITERAL;
            case ACL_PATTERN_PREFIXED:
                return AclEntry.Pattern.PREFIXED;
            default:
                throw new IllegalArgumentException("unknown ACL pattern " + pattern);
        }
    }

    static ControlProto.AclOperation toWire(AclEntry.Operation operation) {
        switch (operation) {
            case ALL:
                return ControlProto.AclOperation.ACL_OPERATION_ALL;
            case READ:
                return ControlProto.AclOperation.ACL_OPERATION_READ;
            case WRITE:
                return ControlProto.AclOperation.ACL_OPERATION_WRITE;
            case CREATE:
                return ControlProto.AclOperation.ACL_OPERATION_CREATE;
            case DELETE:
                return ControlProto.AclOperation.ACL_OPERATION_DELETE;
            case ALTER:
                return ControlProto.AclOperation.ACL_OPERATION_ALTER;
            case DESCRIBE:
                return ControlProto.AclOperation.ACL_OPERATION_DESCRIBE;
            case CLUSTER_ACTION:
                return ControlProto.AclOperation.ACL_OPERATION_CLUSTER_ACTION;
            case DESCRIBE_CONFIGS:
                return ControlProto.AclOperation.ACL_OPERATION_DESCRIBE_CONFIGS;
            case ALTER_CONFIGS:
                return ControlProto.AclOperation.ACL_OPERATION_ALTER_CONFIGS;
            case IDEMPOTENT_WRITE:
                return ControlProto.AclOperation.ACL_OPERATION_IDEMPOTENT_WRITE;
            default:
                throw new IllegalArgumentException("unmapped ACL operation " + operation);
        }
    }

    static AclEntry.Operation fromWire(ControlProto.AclOperation operation) {
        switch (operation) {
            case ACL_OPERATION_ALL:
                return AclEntry.Operation.ALL;
            case ACL_OPERATION_READ:
                return AclEntry.Operation.READ;
            case ACL_OPERATION_WRITE:
                return AclEntry.Operation.WRITE;
            case ACL_OPERATION_CREATE:
                return AclEntry.Operation.CREATE;
            case ACL_OPERATION_DELETE:
                return AclEntry.Operation.DELETE;
            case ACL_OPERATION_ALTER:
                return AclEntry.Operation.ALTER;
            case ACL_OPERATION_DESCRIBE:
                return AclEntry.Operation.DESCRIBE;
            case ACL_OPERATION_CLUSTER_ACTION:
                return AclEntry.Operation.CLUSTER_ACTION;
            case ACL_OPERATION_DESCRIBE_CONFIGS:
                return AclEntry.Operation.DESCRIBE_CONFIGS;
            case ACL_OPERATION_ALTER_CONFIGS:
                return AclEntry.Operation.ALTER_CONFIGS;
            case ACL_OPERATION_IDEMPOTENT_WRITE:
                return AclEntry.Operation.IDEMPOTENT_WRITE;
            default:
                throw new IllegalArgumentException("unknown ACL operation " + operation);
        }
    }

    static ControlProto.TopicSpec toWire(TopicSpec topic) {
        return ControlProto.TopicSpec.newBuilder()
                .setName(topic.name())
                .setPartitions(topic.partitions())
                .putAllConfigs(topic.configs())
                .build();
    }

    static TopicSpec fromWire(ControlProto.TopicSpec topic) {
        return new TopicSpec(topic.getName(), topic.getPartitions(), topic.getConfigsMap());
    }

    static ControlProto.KafkaRelease toWire(KafkaRelease release) {
        return ControlProto.KafkaRelease.newBuilder().setMajor(release.major()).setMinor(release.minor()).build();
    }

    static KafkaRelease fromWire(ControlProto.KafkaRelease release) {
        return new KafkaRelease(release.getMajor(), release.getMinor());
    }

    // --- compatibility ---

    private static ControlProto.ApiVersionRange toWire(ApiVersionRange range) {
        return ControlProto.ApiVersionRange.newBuilder().setMin(range.min()).setMax(range.max()).build();
    }

    private static ApiVersionRange fromWire(ControlProto.ApiVersionRange range) {
        return ApiVersionRange.of(range.getMin(), range.getMax());
    }

    private static ControlProto.FeatureState toWire(FeatureState state) {
        switch (state) {
            case ABSENT:
                return ControlProto.FeatureState.FEATURE_STATE_ABSENT;
            case DISABLED:
                return ControlProto.FeatureState.FEATURE_STATE_DISABLED;
            case ENABLED:
                return ControlProto.FeatureState.FEATURE_STATE_ENABLED;
            case UNKNOWN:
                return ControlProto.FeatureState.FEATURE_STATE_UNKNOWN;
            default:
                throw new IllegalStateException("unmapped feature state " + state);
        }
    }

    private static FeatureState fromWire(ControlProto.FeatureState state) {
        switch (state) {
            case FEATURE_STATE_ABSENT:
                return FeatureState.ABSENT;
            case FEATURE_STATE_DISABLED:
                return FeatureState.DISABLED;
            case FEATURE_STATE_ENABLED:
                return FeatureState.ENABLED;
            case FEATURE_STATE_UNKNOWN:
                return FeatureState.UNKNOWN;
            default:
                throw new IllegalArgumentException("feature state is not a known value: " + state);
        }
    }

    /**
     * A broker-side requirement. Client-side requirements are settled in the core and never sent: a
     * caller that passes one has a defect.
     */
    public static ControlProto.BrokerRequirement toWire(CompatibilityRequirement requirement) {
        ControlProto.BrokerRequirement.Builder builder = ControlProto.BrokerRequirement.newBuilder();
        if (requirement instanceof CompatibilityRequirement.ApiVersions api) {
            builder.setApiVersions(ControlProto.BrokerRequirement.ApiVersions.newBuilder()
                    .setApiKey(api.api().value())
                    .setAccepted(toWire(api.accepted())));
        } else if (requirement instanceof CompatibilityRequirement.Feature feature) {
            ControlProto.BrokerRequirement.Feature.Builder wire = ControlProto.BrokerRequirement.Feature.newBuilder()
                    .setFeatureId(feature.feature().value())
                    .setRequired(toWire(feature.required()));
            if (feature.minLevel().isPresent()) {
                wire.setMinLevel(feature.minLevel().getAsInt());
            }
            builder.setFeature(wire);
        } else {
            throw new IllegalArgumentException(
                    "only broker-side requirements are sent to a backend, not: " + requirement);
        }
        return builder.build();
    }

    public static CompatibilityRequirement fromWire(ControlProto.BrokerRequirement requirement) {
        return checked("broker requirement", () -> {
            switch (requirement.getRequirementCase()) {
                case API_VERSIONS: {
                    ControlProto.BrokerRequirement.ApiVersions api = requirement.getApiVersions();
                    if (!api.hasAccepted()) {
                        throw new IllegalArgumentException("the API requirement names no accepted versions");
                    }
                    return new CompatibilityRequirement.ApiVersions(
                            KafkaApiKey.of(api.getApiKey()), fromWire(api.getAccepted()));
                }
                case FEATURE: {
                    ControlProto.BrokerRequirement.Feature feature = requirement.getFeature();
                    return new CompatibilityRequirement.Feature(
                            new FeatureId(feature.getFeatureId()),
                            fromWire(feature.getRequired()),
                            feature.hasMinLevel() ? OptionalInt.of(feature.getMinLevel()) : OptionalInt.empty());
                }
                default:
                    throw new IllegalArgumentException("no requirement is set");
            }
        });
    }

    public static ControlProto.ClusterCompatibility toWire(ClusterCompatibility compatibility) {
        ControlProto.ClusterCompatibility.Builder builder = ControlProto.ClusterCompatibility.newBuilder();
        compatibility.brokers().entrySet().stream()
                .sorted(Map.Entry.comparingByKey((a, b) -> Integer.compare(a.value(), b.value())))
                .forEach(entry -> builder.addBrokers(ControlProto.ClusterCompatibility.Broker.newBuilder()
                        .setBrokerId(entry.getKey().value())
                        .setProfile(toWire(entry.getValue()))));
        return builder.build();
    }

    private static ControlProto.CompatibilityProfile toWire(CompatibilityProfile profile) {
        ControlProto.CompatibilityProfile.Builder builder =
                ControlProto.CompatibilityProfile.newBuilder().setRelease(toWire(profile.release()));
        profile.apis().entrySet().stream()
                .sorted(Map.Entry.comparingByKey((a, b) -> Short.compare(a.value(), b.value())))
                .forEach(entry -> builder.addApis(ControlProto.CompatibilityProfile.Api.newBuilder()
                        .setApiKey(entry.getKey().value())
                        .setVersions(toWire(entry.getValue()))));
        profile.features().entrySet().stream()
                .sorted(Map.Entry.comparingByKey((a, b) -> a.value().compareTo(b.value())))
                .forEach(entry -> {
                    FeatureStatus status = entry.getValue();
                    ControlProto.CompatibilityProfile.Feature.Builder feature =
                            ControlProto.CompatibilityProfile.Feature.newBuilder()
                                    .setFeatureId(entry.getKey().value())
                                    .setState(toWire(status.state()))
                                    .setBasis(status.basis());
                    if (status.level().isPresent()) {
                        feature.setLevel(status.level().getAsInt());
                    }
                    builder.addFeatures(feature);
                });
        return builder.build();
    }

    public static ClusterCompatibility fromWire(ControlProto.ClusterCompatibility compatibility) {
        return checked("cluster compatibility", () -> {
            Map<BrokerId, CompatibilityProfile> brokers = new LinkedHashMap<>();
            for (ControlProto.ClusterCompatibility.Broker broker : compatibility.getBrokersList()) {
                BrokerId id = new BrokerId(broker.getBrokerId());
                if (!broker.hasProfile()) {
                    throw new IllegalArgumentException("broker " + id + " is reported with no profile");
                }
                if (brokers.put(id, fromWire(broker.getProfile())) != null) {
                    throw new IllegalArgumentException("broker " + id + " is reported twice");
                }
            }
            return new ClusterCompatibility(brokers);
        });
    }

    private static CompatibilityProfile fromWire(ControlProto.CompatibilityProfile profile) {
        Map<KafkaApiKey, ApiVersionRange> apis = new LinkedHashMap<>();
        if (!profile.hasRelease()) {
            throw new IllegalArgumentException("a compatibility profile names no release");
        }
        for (ControlProto.CompatibilityProfile.Api api : profile.getApisList()) {
            if (!api.hasVersions()) {
                throw new IllegalArgumentException("API key " + api.getApiKey() + " is reported with no versions");
            }
            if (apis.put(KafkaApiKey.of(api.getApiKey()), fromWire(api.getVersions())) != null) {
                throw new IllegalArgumentException("API key " + api.getApiKey() + " is reported twice");
            }
        }
        Map<FeatureId, FeatureStatus> features = new LinkedHashMap<>();
        for (ControlProto.CompatibilityProfile.Feature feature : profile.getFeaturesList()) {
            FeatureStatus status = new FeatureStatus(
                    fromWire(feature.getState()),
                    feature.hasLevel() ? OptionalInt.of(feature.getLevel()) : OptionalInt.empty(),
                    feature.getBasis());
            if (features.put(new FeatureId(feature.getFeatureId()), status) != null) {
                throw new IllegalArgumentException("feature " + feature.getFeatureId() + " is reported twice");
            }
        }
        return new CompatibilityProfile(fromWire(profile.getRelease()), apis, features);
    }

    // --- fault rules and mutations ---

    private static ControlProto.RequestPhase toWire(RequestPhase phase) {
        switch (phase) {
            case BEFORE_APPLY:
                return ControlProto.RequestPhase.REQUEST_PHASE_BEFORE_APPLY;
            case AFTER_APPLY_BEFORE_RESPONSE:
                return ControlProto.RequestPhase.REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE;
            case BEFORE_SEND:
                return ControlProto.RequestPhase.REQUEST_PHASE_BEFORE_SEND;
            default:
                throw new IllegalStateException("unmapped request phase " + phase);
        }
    }

    private static RequestPhase fromWire(ControlProto.RequestPhase phase) {
        switch (phase) {
            case REQUEST_PHASE_BEFORE_APPLY:
                return RequestPhase.BEFORE_APPLY;
            case REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE:
                return RequestPhase.AFTER_APPLY_BEFORE_RESPONSE;
            case REQUEST_PHASE_BEFORE_SEND:
                return RequestPhase.BEFORE_SEND;
            default:
                throw new IllegalArgumentException("request phase is not a known value: " + phase);
        }
    }

    private static ControlProto.OccurrenceScope toWire(OccurrenceScope scope) {
        switch (scope) {
            case CLUSTER:
                return ControlProto.OccurrenceScope.OCCURRENCE_SCOPE_CLUSTER;
            case BROKER:
                return ControlProto.OccurrenceScope.OCCURRENCE_SCOPE_BROKER;
            case TOPIC_PARTITION:
                return ControlProto.OccurrenceScope.OCCURRENCE_SCOPE_TOPIC_PARTITION;
            default:
                throw new IllegalStateException("unmapped occurrence scope " + scope);
        }
    }

    private static OccurrenceScope fromWire(ControlProto.OccurrenceScope scope) {
        switch (scope) {
            case OCCURRENCE_SCOPE_CLUSTER:
                return OccurrenceScope.CLUSTER;
            case OCCURRENCE_SCOPE_BROKER:
                return OccurrenceScope.BROKER;
            case OCCURRENCE_SCOPE_TOPIC_PARTITION:
                return OccurrenceScope.TOPIC_PARTITION;
            default:
                throw new IllegalArgumentException("occurrence scope is not a known value: " + scope);
        }
    }

    private static ControlProto.BrokerAvailability toWire(studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability a) {
        switch (a) {
            case AVAILABLE:
                return ControlProto.BrokerAvailability.BROKER_AVAILABILITY_AVAILABLE;
            case UNAVAILABLE:
                return ControlProto.BrokerAvailability.BROKER_AVAILABILITY_UNAVAILABLE;
            case CRASHED:
                return ControlProto.BrokerAvailability.BROKER_AVAILABILITY_CRASHED;
            default:
                throw new IllegalStateException("unmapped broker availability " + a);
        }
    }

    private static studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability fromWire(ControlProto.BrokerAvailability a) {
        switch (a) {
            case BROKER_AVAILABILITY_AVAILABLE:
                return studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.AVAILABLE;
            case BROKER_AVAILABILITY_UNAVAILABLE:
                return studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.UNAVAILABLE;
            case BROKER_AVAILABILITY_CRASHED:
                return studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.CRASHED;
            default:
                throw new IllegalArgumentException("broker availability is not a known value: " + a);
        }
    }

    public static ControlProto.ClusterMutation toWire(ClusterMutation mutation) {
        if (mutation instanceof ClusterMutation.MoveLeader move) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setMoveLeader(ControlProto.ClusterMutation.MoveLeader.newBuilder()
                            .setPartition(ControlProto.TopicPartition.newBuilder()
                                    .setTopic(move.partition().topic())
                                    .setPartition(move.partition().partition()))
                            .setNewLeader(move.newLeader().value()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.CreateTopic create) {
            return ControlProto.ClusterMutation.newBuilder().setCreateTopic(toWire(create.topic())).build();
        }
        if (mutation instanceof ClusterMutation.DeleteTopic delete) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setDeleteTopic(ControlProto.ClusterMutation.DeleteTopic.newBuilder().setTopic(delete.topic()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.ExpandPartitions expand) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setExpandPartitions(ControlProto.ClusterMutation.ExpandPartitions.newBuilder()
                            .setTopic(expand.topic())
                            .setPartitions(expand.partitions()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.AddBroker add) {
            ControlProto.ClusterMutation.AddBroker.Builder builder = ControlProto.ClusterMutation.AddBroker.newBuilder();
            add.brokerId().ifPresent(builder::setBrokerId);
            builder.setNewEndpoint(add.newEndpoint());
            return ControlProto.ClusterMutation.newBuilder().setAddBroker(builder).build();
        }
        if (mutation instanceof ClusterMutation.RemoveBroker remove) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setRemoveBroker(ControlProto.ClusterMutation.RemoveBroker.newBuilder()
                            .setBrokerId(remove.brokerId().value()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.AdvanceLogStart advance) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setAdvanceLogStart(ControlProto.ClusterMutation.AdvanceLogStart.newBuilder()
                            .setPartition(ControlProto.TopicPartition.newBuilder()
                                    .setTopic(advance.partition().topic())
                                    .setPartition(advance.partition().partition()))
                            .setOffset(advance.offset()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.SetFollowers set) {
            ControlProto.ClusterMutation.SetFollowers.Builder builder = ControlProto.ClusterMutation.SetFollowers.newBuilder()
                    .setPartition(ControlProto.TopicPartition.newBuilder()
                            .setTopic(set.partition().topic())
                            .setPartition(set.partition().partition()));
            set.followers().forEach(follower -> builder.addFollowerIds(follower.value()));
            return ControlProto.ClusterMutation.newBuilder().setSetFollowers(builder).build();
        }
        if (mutation instanceof ClusterMutation.CompactLogs) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setCompactLogs(ControlProto.ClusterMutation.CompactLogs.getDefaultInstance())
                    .build();
        }
        if (mutation instanceof ClusterMutation.SetAdvertisedHost set) {
            ControlProto.ClusterMutation.SetAdvertisedHost.Builder builder =
                    ControlProto.ClusterMutation.SetAdvertisedHost.newBuilder().setBrokerId(set.broker().value());
            set.host().ifPresent(builder::setHost);
            return ControlProto.ClusterMutation.newBuilder().setSetAdvertisedHost(builder).build();
        }
        if (mutation instanceof ClusterMutation.SetController set) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setSetController(ControlProto.ClusterMutation.SetController.newBuilder().setBrokerId(set.broker().value()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.SetControllerForwarding forwarding) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setSetControllerForwarding(ControlProto.ClusterMutation.SetControllerForwarding.newBuilder().setEnabled(forwarding.enabled()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.AcquireResponseSnapshot acquire) {
            ControlProto.ClusterMutation.AcquireResponseSnapshot.Builder out =
                    ControlProto.ClusterMutation.AcquireResponseSnapshot.newBuilder().setSnapshot(acquire.snapshot());
            if (acquire.source() instanceof ClusterMutation.AcquireResponseSnapshot.Source.MetadataOf md) {
                out.setMetadata(ControlProto.ClusterMutation.AcquireResponseSnapshot.MetadataOf.newBuilder().setTopic(md.topic()));
            } else if (acquire.source() instanceof ClusterMutation.AcquireResponseSnapshot.Source.CoordinatorOf co) {
                out.setCoordinator(ControlProto.ClusterMutation.AcquireResponseSnapshot.CoordinatorOf.newBuilder().setGroup(co.group()));
            }
            return ControlProto.ClusterMutation.newBuilder().setAcquireResponseSnapshot(out).build();
        }
        if (mutation instanceof ClusterMutation.ReplaceTlsCertificate swap) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setReplaceTlsCertificate(ControlProto.ClusterMutation.ReplaceTlsCertificate.newBuilder()
                            .setCertificateChainPem(swap.certificateChainPem())
                            .setPrivateKeyPem(swap.privateKeyPem()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.ChangeScramCredential change) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setChangeScramCredential(ControlProto.ClusterMutation.ChangeScramCredential.newBuilder()
                            .setMechanism(toWire(change.mechanism()))
                            .setUser(change.user())
                            .setPassword(change.password()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.SetApiVersionCeiling set) {
            ControlProto.ClusterMutation.SetApiVersionCeiling.Builder builder =
                    ControlProto.ClusterMutation.SetApiVersionCeiling.newBuilder().setApiKey(set.api().value());
            set.broker().ifPresent(b -> builder.setBrokerId(b.value()));
            set.maxVersion().ifPresent(builder::setMaxVersion);
            return ControlProto.ClusterMutation.newBuilder().setSetApiVersionCeiling(builder).build();
        }
        if (mutation instanceof ClusterMutation.SetBrokerAvailability set) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setSetBrokerAvailability(ControlProto.ClusterMutation.SetBrokerAvailability.newBuilder()
                            .setBrokerId(set.brokerId().value())
                            .setAvailability(toWire(set.availability())))
                    .build();
        }
        if (mutation instanceof ClusterMutation.CloseBrokerConnections close) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setCloseBrokerConnections(ControlProto.ClusterMutation.CloseBrokerConnections.newBuilder()
                            .setBrokerId(close.brokerId().value()))
                    .build();
        }
        if (mutation instanceof ClusterMutation.MoveGroupCoordinator move) {
            ControlProto.ClusterMutation.MoveGroupCoordinator.Builder builder =
                    ControlProto.ClusterMutation.MoveGroupCoordinator.newBuilder().setGroup(move.group());
            move.destination().ifPresent(b -> builder.setBrokerId(b.value()));
            return ControlProto.ClusterMutation.newBuilder().setMoveGroupCoordinator(builder).build();
        }
        if (mutation instanceof ClusterMutation.MoveTransactionCoordinator move) {
            ControlProto.ClusterMutation.MoveTransactionCoordinator.Builder builder =
                    ControlProto.ClusterMutation.MoveTransactionCoordinator.newBuilder().setTransactionalId(move.transactionalId());
            move.destination().ifPresent(b -> builder.setBrokerId(b.value()));
            return ControlProto.ClusterMutation.newBuilder().setMoveTransactionCoordinator(builder).build();
        }
        if (mutation instanceof ClusterMutation.RehashCoordinators) {
            return ControlProto.ClusterMutation.newBuilder()
                    .setRehashCoordinators(ControlProto.ClusterMutation.RehashCoordinators.getDefaultInstance())
                    .build();
        }
        throw new IllegalStateException("no wire mapping for cluster mutation " + mutation.getClass().getName()
                + ": add it to the control protocol and to WireMapper");
    }

    public static ClusterMutation fromWire(ControlProto.ClusterMutation mutation) {
        return checked("cluster mutation", () -> {
            if (mutation.getMutationCase() == ControlProto.ClusterMutation.MutationCase.MOVE_LEADER) {
                ControlProto.ClusterMutation.MoveLeader move = mutation.getMoveLeader();
                if (!move.hasPartition()) {
                    throw new IllegalArgumentException("a leader move names no partition");
                }
                return new ClusterMutation.MoveLeader(
                        new TopicPartition(move.getPartition().getTopic(), move.getPartition().getPartition()),
                        new BrokerId(move.getNewLeader()));
            }
            switch (mutation.getMutationCase()) {
                case CREATE_TOPIC:
                    return new ClusterMutation.CreateTopic(fromWire(mutation.getCreateTopic()));
                case ADD_BROKER:
                    return new ClusterMutation.AddBroker(
                            mutation.getAddBroker().hasBrokerId()
                                    ? java.util.OptionalInt.of(mutation.getAddBroker().getBrokerId())
                                    : java.util.OptionalInt.empty(),
                            mutation.getAddBroker().getNewEndpoint());
                case REMOVE_BROKER:
                    return new ClusterMutation.RemoveBroker(new BrokerId(mutation.getRemoveBroker().getBrokerId()));
                case ADVANCE_LOG_START:
                    if (!mutation.getAdvanceLogStart().hasPartition()) {
                        throw new IllegalArgumentException("a log start advance names no partition");
                    }
                    return new ClusterMutation.AdvanceLogStart(
                            new TopicPartition(
                                    mutation.getAdvanceLogStart().getPartition().getTopic(),
                                    mutation.getAdvanceLogStart().getPartition().getPartition()),
                            mutation.getAdvanceLogStart().getOffset());
                case REHASH_COORDINATORS:
                    return new ClusterMutation.RehashCoordinators();
                case MOVE_GROUP_COORDINATOR: {
                    ControlProto.ClusterMutation.MoveGroupCoordinator move = mutation.getMoveGroupCoordinator();
                    return new ClusterMutation.MoveGroupCoordinator(move.getGroup(),
                            move.hasBrokerId() ? Optional.of(new BrokerId(move.getBrokerId())) : Optional.empty());
                }
                case MOVE_TRANSACTION_COORDINATOR: {
                    ControlProto.ClusterMutation.MoveTransactionCoordinator move = mutation.getMoveTransactionCoordinator();
                    return new ClusterMutation.MoveTransactionCoordinator(move.getTransactionalId(),
                            move.hasBrokerId() ? Optional.of(new BrokerId(move.getBrokerId())) : Optional.empty());
                }
                case SET_FOLLOWERS: {
                    ControlProto.ClusterMutation.SetFollowers set = mutation.getSetFollowers();
                    if (!set.hasPartition()) {
                        throw new IllegalArgumentException("a follower change names no partition");
                    }
                    return new ClusterMutation.SetFollowers(
                            new TopicPartition(set.getPartition().getTopic(), set.getPartition().getPartition()),
                            set.getFollowerIdsList().stream().map(BrokerId::new).toList());
                }
                case COMPACT_LOGS:
                    return new ClusterMutation.CompactLogs();
                case SET_ADVERTISED_HOST: {
                    ControlProto.ClusterMutation.SetAdvertisedHost set = mutation.getSetAdvertisedHost();
                    return new ClusterMutation.SetAdvertisedHost(
                            new BrokerId(set.getBrokerId()), set.hasHost() ? Optional.of(set.getHost()) : Optional.empty());
                }
                case SET_CONTROLLER:
                    return new ClusterMutation.SetController(new BrokerId(mutation.getSetController().getBrokerId()));
                case SET_CONTROLLER_FORWARDING:
                    return new ClusterMutation.SetControllerForwarding(mutation.getSetControllerForwarding().getEnabled());
                case ACQUIRE_RESPONSE_SNAPSHOT: {
                    ControlProto.ClusterMutation.AcquireResponseSnapshot acquire = mutation.getAcquireResponseSnapshot();
                    switch (acquire.getSourceCase()) {
                        case METADATA:
                            return new ClusterMutation.AcquireResponseSnapshot(acquire.getSnapshot(),
                                    new ClusterMutation.AcquireResponseSnapshot.Source.MetadataOf(acquire.getMetadata().getTopic()));
                        case COORDINATOR:
                            return new ClusterMutation.AcquireResponseSnapshot(acquire.getSnapshot(),
                                    new ClusterMutation.AcquireResponseSnapshot.Source.CoordinatorOf(acquire.getCoordinator().getGroup()));
                        default:
                            throw new IllegalArgumentException("an acquisition names no source, or one not known to this version");
                    }
                }
                case REPLACE_TLS_CERTIFICATE: {
                    ControlProto.ClusterMutation.ReplaceTlsCertificate swap = mutation.getReplaceTlsCertificate();
                    return new ClusterMutation.ReplaceTlsCertificate(swap.getCertificateChainPem(), swap.getPrivateKeyPem());
                }
                case CHANGE_SCRAM_CREDENTIAL: {
                    ControlProto.ClusterMutation.ChangeScramCredential change = mutation.getChangeScramCredential();
                    return new ClusterMutation.ChangeScramCredential(fromWire(change.getMechanism()), change.getUser(), change.getPassword());
                }
                case SET_API_VERSION_CEILING: {
                    ControlProto.ClusterMutation.SetApiVersionCeiling set = mutation.getSetApiVersionCeiling();
                    return new ClusterMutation.SetApiVersionCeiling(
                            set.hasBrokerId() ? Optional.of(new BrokerId(set.getBrokerId())) : Optional.empty(),
                            KafkaApiKey.of(set.getApiKey()),
                            set.hasMaxVersion() ? java.util.OptionalInt.of(set.getMaxVersion()) : java.util.OptionalInt.empty());
                }
                case SET_BROKER_AVAILABILITY:
                    return new ClusterMutation.SetBrokerAvailability(
                            new BrokerId(mutation.getSetBrokerAvailability().getBrokerId()),
                            fromWire(mutation.getSetBrokerAvailability().getAvailability()));
                case CLOSE_BROKER_CONNECTIONS:
                    return new ClusterMutation.CloseBrokerConnections(
                            new BrokerId(mutation.getCloseBrokerConnections().getBrokerId()));
                case DELETE_TOPIC:
                    return new ClusterMutation.DeleteTopic(mutation.getDeleteTopic().getTopic());
                case EXPAND_PARTITIONS:
                    return new ClusterMutation.ExpandPartitions(
                            mutation.getExpandPartitions().getTopic(), mutation.getExpandPartitions().getPartitions());
                default:
                    throw new IllegalArgumentException("no mutation is set or it is not known to this version");
            }
        });
    }

    public static ControlProto.ConnectionRule toWire(studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule rule) {
        ControlProto.ConnectionRule.Builder builder = ControlProto.ConnectionRule.newBuilder()
                .setRuleId(rule.id().value())
                .setCount(rule.selector().count());
        rule.selector().broker().ifPresent(b -> builder.setBrokerId(b.value()));
        builder.setIncludeOpen(rule.selector().includeOpen());
        if (rule.action() instanceof ConnectionAction.Refuse) {
            builder.setRefuse(ControlProto.ConnectionRule.Refuse.getDefaultInstance());
        } else if (rule.action() instanceof ConnectionAction.StopReading a) {
            builder.setStall(stall(0L, null, a.releaseAfter()));
        } else if (rule.action() instanceof ConnectionAction.StallInput a) {
            builder.setStall(stall(a.afterBytes(), null, a.releaseAfter()));
        } else if (rule.action() instanceof ConnectionAction.StallOutput a) {
            builder.setStall(stall(null, a.afterBytes(), a.releaseAfter()));
        } else if (rule.action() instanceof ConnectionAction.FragmentOutput a) {
            builder.setPace(ControlProto.ConnectionRule.Pace.newBuilder()
                    .setChunkBytes(a.chunkBytes())
                    .setGapMillis((int) a.gap().toMillis())
                    .setReleaseAfterMillis((int) a.releaseAfter().toMillis()));
        } else if (rule.action() instanceof ConnectionAction.ThrottleOutput a) {
            builder.setPace(ControlProto.ConnectionRule.Pace.newBuilder()
                    .setBytesPerSecond(a.bytesPerSecond())
                    .setReleaseAfterMillis((int) a.releaseAfter().toMillis()));
        } else if (rule.action() instanceof ConnectionAction.Blackhole a) {
            builder.setStall(stall(a.inputAfterBytes(), a.outputAfterBytes(), a.releaseAfter()));
        } else {
            throw new IllegalStateException("unmapped connection action " + rule.action());
        }
        return builder.build();
    }

    private static ControlProto.ConnectionRule.Stall stall(Long input, Long output, java.time.Duration releaseAfter) {
        ControlProto.ConnectionRule.Stall.Builder stall = ControlProto.ConnectionRule.Stall.newBuilder()
                .setReleaseAfterMillis((int) releaseAfter.toMillis());
        if (input != null) {
            stall.setInputAfterBytes(input);
        }
        if (output != null) {
            stall.setOutputAfterBytes(output);
        }
        return stall.build();
    }

    private static ConnectionAction stallFromWire(ControlProto.ConnectionRule.Stall stall) {
        java.time.Duration bound = java.time.Duration.ofMillis(Integer.toUnsignedLong(stall.getReleaseAfterMillis()));
        boolean in = stall.hasInputAfterBytes();
        boolean out = stall.hasOutputAfterBytes();
        if (in && out) {
            return new ConnectionAction.Blackhole(stall.getInputAfterBytes(), stall.getOutputAfterBytes(), bound);
        } else if (in) {
            return stall.getInputAfterBytes() == 0
                    ? new ConnectionAction.StopReading(bound)
                    : new ConnectionAction.StallInput(stall.getInputAfterBytes(), bound);
        } else if (out) {
            return new ConnectionAction.StallOutput(stall.getOutputAfterBytes(), bound);
        }
        throw new IllegalArgumentException("a stall names no boundary");
    }

    public static studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule fromWire(ControlProto.ConnectionRule rule) {
        return checked("connection rule", () -> {
            ConnectionAction action;
            switch (rule.getActionCase()) {
                case REFUSE:
                    action = new ConnectionAction.Refuse();
                    break;
                case STALL:
                    action = stallFromWire(rule.getStall());
                    break;
                case PACE: {
                    ControlProto.ConnectionRule.Pace pace = rule.getPace();
                    java.time.Duration bound = java.time.Duration.ofMillis(Integer.toUnsignedLong(pace.getReleaseAfterMillis()));
                    if (pace.hasBytesPerSecond() == (pace.hasChunkBytes() || pace.hasGapMillis())) {
                        throw new IllegalArgumentException("a pace is either fragments (chunk and gap) or a throttle (bytes per second)");
                    }
                    if (pace.hasBytesPerSecond()) {
                        action = new ConnectionAction.ThrottleOutput(pace.getBytesPerSecond(), bound);
                    } else {
                        if (!pace.hasChunkBytes() || !pace.hasGapMillis()) {
                            throw new IllegalArgumentException("fragments state both the chunk and the gap");
                        }
                        action = new ConnectionAction.FragmentOutput(pace.getChunkBytes(),
                                java.time.Duration.ofMillis(Integer.toUnsignedLong(pace.getGapMillis())), bound);
                    }
                    break;
                }
                default:
                    throw new IllegalArgumentException("the connection rule names no action known to this version");
            }
            studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector selector = new studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule.ConnectionSelector(
                    rule.hasBrokerId()
                            ? java.util.Optional.of(new studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId(rule.getBrokerId()))
                            : java.util.Optional.empty(),
                    rule.getCount(), rule.getIncludeOpen());
            return new studio.goodlabs.kafka.kestrel.domain.fault.ConnectionRule(new RuleId(rule.getRuleId()), selector, action);
        });
    }

    public static ControlProto.FaultRule toWire(FaultRule rule) {
        RequestSelector selector = rule.selector();
        ControlProto.RequestSelector.Builder wireSelector = ControlProto.RequestSelector.newBuilder()
                .setApiKey(selector.api().value())
                .setOccurrenceNth(selector.occurrence().nth())
                .setOccurrenceScope(toWire(selector.occurrence().scope()));
        selector.topic().ifPresent(wireSelector::setTopic);
        selector.partition().ifPresent(wireSelector::setPartition);
        selector.group().ifPresent(wireSelector::setGroup);
        selector.broker().ifPresent(wireSelector::setBrokerId);
        if (selector.includePending()) {
            wireSelector.setIncludePending(true);
        }
        if (selector.occurrence().times() != 1) {
            wireSelector.setOccurrenceTimes(selector.occurrence().times());
        }
        return ControlProto.FaultRule.newBuilder()
                .setRuleId(rule.id().value())
                .setSelector(wireSelector)
                .setPhase(toWire(rule.phase()))
                .setAction(toWire(rule.action()))
                .build();
    }

    private static ControlProto.RuleAction toWire(RuleAction action) {
        ControlProto.RuleAction.Builder builder = ControlProto.RuleAction.newBuilder();
        if (action instanceof RuleAction.ReturnError e) {
            builder.setReturnError(ControlProto.RuleAction.ReturnError.newBuilder().setErrorCode(e.error().value()));
        } else if (action instanceof RuleAction.PatchResponse patch) {
            ControlProto.RuleAction.PatchResponse.Builder out = ControlProto.RuleAction.PatchResponse.newBuilder();
            for (ResponsePatch p : patch.patches()) {
                out.addPatches(toWire(p));
            }
            builder.setPatchResponse(out);
        } else if (action instanceof RuleAction.ReturnPartitionError e) {
            builder.setReturnPartitionError(
                    ControlProto.RuleAction.ReturnPartitionError.newBuilder().setErrorCode(e.error().value()));
        } else if (action instanceof RuleAction.DisconnectConnection) {
            builder.setDisconnect(ControlProto.RuleAction.Disconnect.getDefaultInstance());
        } else if (action instanceof RuleAction.ResetConnection) {
            builder.setReset(ControlProto.RuleAction.Reset.getDefaultInstance());
        } else if (action instanceof RuleAction.Observe) {
            builder.setObserve(ControlProto.RuleAction.Observe.getDefaultInstance());
        } else if (action instanceof RuleAction.ApplyMutation m) {
            builder.setApplyMutation(ControlProto.RuleAction.ApplyMutation.newBuilder().setMutation(toWire(m.mutation())));
        } else if (action instanceof RuleAction.HoldRequest) {
            ControlProto.RuleAction.HoldRequest.Builder hold = ControlProto.RuleAction.HoldRequest.newBuilder();
            ((RuleAction.HoldRequest) action).releaseAfter().ifPresent(d -> hold.setReleaseAfterMillis((int) d.toMillis()));
            ((RuleAction.HoldRequest) action).answerOnRelease().ifPresent(e -> hold.setAnswerOnReleaseErrorCode(e.value()));
            builder.setHoldRequest(hold);
        } else if (action instanceof RuleAction.WithholdResponse) {
            ControlProto.RuleAction.WithholdResponse.Builder withhold = ControlProto.RuleAction.WithholdResponse.newBuilder();
            ((RuleAction.WithholdResponse) action).releaseAfter().ifPresent(d -> withhold.setReleaseAfterMillis((int) d.toMillis()));
            ((RuleAction.WithholdResponse) action).replaceWithSnapshot().ifPresent(withhold::setReplaceWithSnapshot);
            ((RuleAction.WithholdResponse) action).retainOnPeerClose().ifPresent(d -> withhold.setRetainOnPeerCloseMillis((int) d.toMillis()));
            builder.setWithholdResponse(withhold);
        } else {
            throw new IllegalStateException("no wire mapping for rule action " + action.getClass().getName()
                    + ": add it to the control protocol and to WireMapper");
        }
        return builder.build();
    }

    private static ControlProto.RuleAction.PatchResponse.Patch toWire(ResponsePatch patch) {
        ControlProto.RuleAction.PatchResponse.Patch.Builder out = ControlProto.RuleAction.PatchResponse.Patch.newBuilder();
        if (patch instanceof ResponsePatch.DropBroker p) {
            out.setDropBroker(ControlProto.RuleAction.PatchResponse.DropBroker.newBuilder().setBrokerId(p.broker()));
        } else if (patch instanceof ResponsePatch.RewriteBroker p) {
            out.setRewriteBroker(ControlProto.RuleAction.PatchResponse.RewriteBroker.newBuilder()
                    .setBrokerId(p.broker()).setHost(p.host()).setPort(p.port()));
        } else if (patch instanceof ResponsePatch.SetPartitionLeader p) {
            out.setSetPartitionLeader(ControlProto.RuleAction.PatchResponse.SetPartitionLeader.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).setLeader(p.leader()));
        } else if (patch instanceof ResponsePatch.SetPartitionError p) {
            out.setSetPartitionError(ControlProto.RuleAction.PatchResponse.SetPartitionError.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).setErrorCode(p.error().value()));
        } else if (patch instanceof ResponsePatch.SetCoordinatorError p) {
            out.setSetCoordinatorError(ControlProto.RuleAction.PatchResponse.SetCoordinatorError.newBuilder()
                    .setKey(p.key()).setErrorCode(p.error().value()));
        } else if (patch instanceof ResponsePatch.SetHighWatermark p) {
            out.setSetHighWatermark(ControlProto.RuleAction.PatchResponse.SetHighWatermark.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).setOffset(p.offset()));
        } else if (patch instanceof ResponsePatch.SetLastStableOffset p) {
            out.setSetLastStableOffset(ControlProto.RuleAction.PatchResponse.SetLastStableOffset.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).setOffset(p.offset()));
        } else if (patch instanceof ResponsePatch.SetPartitionReplicas p) {
            out.setSetPartitionReplicas(ControlProto.RuleAction.PatchResponse.SetPartitionReplicas.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).addAllReplicas(p.replicas()).addAllIsr(p.isr()));
        } else if (patch instanceof ResponsePatch.SetPreferredReadReplica p) {
            out.setSetPreferredReadReplica(ControlProto.RuleAction.PatchResponse.SetPreferredReadReplica.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).setReplica(p.replica()));
        } else if (patch instanceof ResponsePatch.SetTopicError p) {
            out.setSetTopicError(ControlProto.RuleAction.PatchResponse.SetTopicError.newBuilder()
                    .setTopic(p.topic()).setErrorCode(p.error().value()));
        } else if (patch instanceof ResponsePatch.SetLeaderEpoch p) {
            out.setSetLeaderEpoch(ControlProto.RuleAction.PatchResponse.SetLeaderEpoch.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).setEpoch(p.epoch()));
        } else if (patch instanceof ResponsePatch.AdvanceLeaderEpoch p) {
            out.setAdvanceLeaderEpoch(ControlProto.RuleAction.PatchResponse.AdvanceLeaderEpoch.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).setDelta(p.delta()));
        } else if (patch instanceof ResponsePatch.AppendPartitionReplicas p) {
            out.setAppendPartitionReplicas(ControlProto.RuleAction.PatchResponse.AppendPartitionReplicas.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).addAllReplicas(p.replicas()));
        } else if (patch instanceof ResponsePatch.SetOfflineReplicas p) {
            out.setSetOfflineReplicas(ControlProto.RuleAction.PatchResponse.SetOfflineReplicas.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).addAllReplicas(p.replicas()));
        } else if (patch instanceof ResponsePatch.SetLogStartOffset p) {
            out.setSetLogStartOffset(ControlProto.RuleAction.PatchResponse.SetLogStartOffset.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()).setOffset(p.offset()));
        } else if (patch instanceof ResponsePatch.StripRecords p) {
            out.setStripRecords(ControlProto.RuleAction.PatchResponse.StripRecords.newBuilder()
                    .setTopic(p.topic()).setPartition(p.partition()));
        } else if (patch instanceof ResponsePatch.SetThrottle p) {
            out.setSetThrottle(ControlProto.RuleAction.PatchResponse.SetThrottle.newBuilder().setMillis(p.millis()));
        } else if (patch instanceof ResponsePatch.CaptureResponse p) {
            out.setCaptureResponse(ControlProto.RuleAction.PatchResponse.CaptureResponse.newBuilder().setSnapshot(p.snapshot()));
        } else if (patch instanceof ResponsePatch.ReplayResponse p) {
            out.setReplayResponse(ControlProto.RuleAction.PatchResponse.ReplayResponse.newBuilder().setSnapshot(p.snapshot()));
        } else if (patch instanceof ResponsePatch.CorruptFrame p) {
            ControlProto.RuleAction.PatchResponse.CorruptFrame.Builder corrupt =
                    ControlProto.RuleAction.PatchResponse.CorruptFrame.newBuilder().setMode(toWire(p.mode()));
            p.keepBytes().ifPresent(corrupt::setKeepBytes);
            out.setCorruptFrame(corrupt);
        } else if (patch instanceof ResponsePatch.SetControllerId p) {
            out.setSetControllerId(ControlProto.RuleAction.PatchResponse.SetControllerId.newBuilder().setBrokerId(p.broker()));
        } else {
            throw new IllegalStateException("no wire mapping for response patch " + patch.getClass().getName()
                    + ": add it to the control protocol and to WireMapper");
        }
        return out.build();
    }

    private static ControlProto.RuleAction.PatchResponse.FrameCorruption toWire(ResponsePatch.CorruptFrame.Mode mode) {
        switch (mode) {
            case WRONG_CORRELATION_ID:
                return ControlProto.RuleAction.PatchResponse.FrameCorruption.FRAME_CORRUPTION_WRONG_CORRELATION_ID;
            case GARBAGE_BODY:
                return ControlProto.RuleAction.PatchResponse.FrameCorruption.FRAME_CORRUPTION_GARBAGE_BODY;
            case TRUNCATE:
                return ControlProto.RuleAction.PatchResponse.FrameCorruption.FRAME_CORRUPTION_TRUNCATE;
            default:
                throw new IllegalStateException("no wire mapping for frame corruption " + mode);
        }
    }

    private static ResponsePatch.CorruptFrame.Mode fromWire(ControlProto.RuleAction.PatchResponse.FrameCorruption mode) {
        switch (mode) {
            case FRAME_CORRUPTION_WRONG_CORRELATION_ID:
                return ResponsePatch.CorruptFrame.Mode.WRONG_CORRELATION_ID;
            case FRAME_CORRUPTION_GARBAGE_BODY:
                return ResponsePatch.CorruptFrame.Mode.GARBAGE_BODY;
            case FRAME_CORRUPTION_TRUNCATE:
                return ResponsePatch.CorruptFrame.Mode.TRUNCATE;
            default:
                throw new IllegalArgumentException("a frame corruption names no mode, or one not known to this version");
        }
    }

    private static ResponsePatch fromWire(ControlProto.RuleAction.PatchResponse.Patch patch) {
        switch (patch.getPatchCase()) {
            case DROP_BROKER:
                return new ResponsePatch.DropBroker(patch.getDropBroker().getBrokerId());
            case REWRITE_BROKER:
                return new ResponsePatch.RewriteBroker(patch.getRewriteBroker().getBrokerId(),
                        patch.getRewriteBroker().getHost(), patch.getRewriteBroker().getPort());
            case SET_PARTITION_LEADER:
                return new ResponsePatch.SetPartitionLeader(patch.getSetPartitionLeader().getTopic(),
                        patch.getSetPartitionLeader().getPartition(), patch.getSetPartitionLeader().getLeader());
            case SET_PARTITION_ERROR:
                return new ResponsePatch.SetPartitionError(patch.getSetPartitionError().getTopic(),
                        patch.getSetPartitionError().getPartition(), KafkaErrorCode.of(patch.getSetPartitionError().getErrorCode()));
            case SET_COORDINATOR_ERROR:
                return new ResponsePatch.SetCoordinatorError(patch.getSetCoordinatorError().getKey(),
                        KafkaErrorCode.of(patch.getSetCoordinatorError().getErrorCode()));
            case SET_HIGH_WATERMARK:
                return new ResponsePatch.SetHighWatermark(patch.getSetHighWatermark().getTopic(),
                        patch.getSetHighWatermark().getPartition(), patch.getSetHighWatermark().getOffset());
            case SET_LAST_STABLE_OFFSET:
                return new ResponsePatch.SetLastStableOffset(patch.getSetLastStableOffset().getTopic(),
                        patch.getSetLastStableOffset().getPartition(), patch.getSetLastStableOffset().getOffset());
            case SET_PARTITION_REPLICAS:
                return new ResponsePatch.SetPartitionReplicas(patch.getSetPartitionReplicas().getTopic(),
                        patch.getSetPartitionReplicas().getPartition(), patch.getSetPartitionReplicas().getReplicasList(),
                        patch.getSetPartitionReplicas().getIsrList());
            case SET_PREFERRED_READ_REPLICA:
                return new ResponsePatch.SetPreferredReadReplica(patch.getSetPreferredReadReplica().getTopic(),
                        patch.getSetPreferredReadReplica().getPartition(), patch.getSetPreferredReadReplica().getReplica());
            case SET_TOPIC_ERROR:
                return new ResponsePatch.SetTopicError(patch.getSetTopicError().getTopic(),
                        KafkaErrorCode.of(patch.getSetTopicError().getErrorCode()));
            case SET_LEADER_EPOCH:
                return new ResponsePatch.SetLeaderEpoch(patch.getSetLeaderEpoch().getTopic(),
                        patch.getSetLeaderEpoch().getPartition(), patch.getSetLeaderEpoch().getEpoch());
            case ADVANCE_LEADER_EPOCH:
                return new ResponsePatch.AdvanceLeaderEpoch(patch.getAdvanceLeaderEpoch().getTopic(),
                        patch.getAdvanceLeaderEpoch().getPartition(), patch.getAdvanceLeaderEpoch().getDelta());
            case APPEND_PARTITION_REPLICAS:
                return new ResponsePatch.AppendPartitionReplicas(patch.getAppendPartitionReplicas().getTopic(),
                        patch.getAppendPartitionReplicas().getPartition(), patch.getAppendPartitionReplicas().getReplicasList());
            case SET_OFFLINE_REPLICAS:
                return new ResponsePatch.SetOfflineReplicas(patch.getSetOfflineReplicas().getTopic(),
                        patch.getSetOfflineReplicas().getPartition(), patch.getSetOfflineReplicas().getReplicasList());
            case SET_LOG_START_OFFSET:
                return new ResponsePatch.SetLogStartOffset(patch.getSetLogStartOffset().getTopic(),
                        patch.getSetLogStartOffset().getPartition(), patch.getSetLogStartOffset().getOffset());
            case STRIP_RECORDS:
                return new ResponsePatch.StripRecords(patch.getStripRecords().getTopic(), patch.getStripRecords().getPartition());
            case SET_THROTTLE:
                return new ResponsePatch.SetThrottle(patch.getSetThrottle().getMillis());
            case CAPTURE_RESPONSE:
                return new ResponsePatch.CaptureResponse(patch.getCaptureResponse().getSnapshot());
            case REPLAY_RESPONSE:
                return new ResponsePatch.ReplayResponse(patch.getReplayResponse().getSnapshot());
            case CORRUPT_FRAME:
                return new ResponsePatch.CorruptFrame(fromWire(patch.getCorruptFrame().getMode()),
                        patch.getCorruptFrame().hasKeepBytes()
                                ? java.util.OptionalInt.of(bytesFromWire(patch.getCorruptFrame().getKeepBytes()))
                                : java.util.OptionalInt.empty());
            case SET_CONTROLLER_ID:
                return new ResponsePatch.SetControllerId(patch.getSetControllerId().getBrokerId());
            default:
                throw new IllegalArgumentException("a patch names no operation, or one not known to this version");
        }
    }

    public static FaultRule fromWire(ControlProto.FaultRule rule) {
        return checked("fault rule", () -> {
            if (!rule.hasSelector() || !rule.hasAction()) {
                throw new IllegalArgumentException("a rule needs a selector and an action");
            }
            ControlProto.RequestSelector selector = rule.getSelector();
            RequestSelector domainSelector = new RequestSelector(
                    KafkaApiKey.of(selector.getApiKey()),
                    selector.hasTopic() ? Optional.of(selector.getTopic()) : Optional.empty(),
                    selector.hasPartition() ? Optional.of(selector.getPartition()) : Optional.empty(),
                    selector.hasGroup() ? Optional.of(selector.getGroup()) : Optional.empty(),
                    new Occurrence(selector.getOccurrenceNth(), fromWire(selector.getOccurrenceScope()),
                            selector.hasOccurrenceTimes() ? selector.getOccurrenceTimes() : 1),
                    selector.hasBrokerId() ? Optional.of(selector.getBrokerId()) : Optional.empty(),
                    selector.getIncludePending());
            return new FaultRule(
                    new RuleId(rule.getRuleId()), domainSelector, fromWire(rule.getPhase()), fromWire(rule.getAction()));
        });
    }

    private static java.time.Duration bound(int millis) {
        return java.time.Duration.ofMillis(Integer.toUnsignedLong(millis));
    }

    private static RuleAction fromWire(ControlProto.RuleAction action) {
        switch (action.getActionCase()) {
            case RETURN_ERROR:
                return new RuleAction.ReturnError(KafkaErrorCode.of(action.getReturnError().getErrorCode()));
            case PATCH_RESPONSE: {
                java.util.List<ResponsePatch> patches = new java.util.ArrayList<>();
                for (ControlProto.RuleAction.PatchResponse.Patch patch : action.getPatchResponse().getPatchesList()) {
                    patches.add(fromWire(patch));
                }
                return new RuleAction.PatchResponse(patches);
            }
            case RETURN_PARTITION_ERROR:
                return new RuleAction.ReturnPartitionError(KafkaErrorCode.of(action.getReturnPartitionError().getErrorCode()));
            case DISCONNECT:
                return new RuleAction.DisconnectConnection();
            case RESET:
                return new RuleAction.ResetConnection();
            case OBSERVE:
                return new RuleAction.Observe();
            case APPLY_MUTATION:
                return new RuleAction.ApplyMutation(fromWire(action.getApplyMutation().getMutation()));
            case HOLD_REQUEST:
                return new RuleAction.HoldRequest(
                        action.getHoldRequest().hasReleaseAfterMillis()
                                ? Optional.of(bound(action.getHoldRequest().getReleaseAfterMillis())) : Optional.empty(),
                        action.getHoldRequest().hasAnswerOnReleaseErrorCode()
                                ? Optional.of(KafkaErrorCode.of(action.getHoldRequest().getAnswerOnReleaseErrorCode())) : Optional.empty());
            case WITHHOLD_RESPONSE:
                return new RuleAction.WithholdResponse(
                        action.getWithholdResponse().hasReleaseAfterMillis()
                                ? Optional.of(bound(action.getWithholdResponse().getReleaseAfterMillis())) : Optional.empty(),
                        action.getWithholdResponse().hasReplaceWithSnapshot()
                                ? Optional.of(action.getWithholdResponse().getReplaceWithSnapshot()) : Optional.empty(),
                        action.getWithholdResponse().hasRetainOnPeerCloseMillis()
                                ? Optional.of(bound(action.getWithholdResponse().getRetainOnPeerCloseMillis())) : Optional.empty());
            default:
                throw new IllegalArgumentException("no rule action is set or it is not known to this version");
        }
    }

    // --- events ---

    private static Timestamp toWire(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }

    private static ControlProto.ConnectionCloseReason toWire(ConnectionCloseReason reason) {
        switch (reason) {
            case FAULT:
                return ControlProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_FAULT;
            case PEER:
                return ControlProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_PEER;
            case SHUTDOWN:
                return ControlProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_SHUTDOWN;
            case BROKER_REMOVED:
                return ControlProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_BROKER_REMOVED;
            case REFUSED:
                return ControlProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_REFUSED;
            case BROKER_UNAVAILABLE:
                return ControlProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE;
            case BROKER_CRASHED:
                return ControlProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_BROKER_CRASHED;
            case CONNECTIONS_CLOSED:
                return ControlProto.ConnectionCloseReason.CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED;
            default:
                throw new IllegalStateException("unmapped connection close reason " + reason);
        }
    }

    private static ConnectionCloseReason fromWire(ControlProto.ConnectionCloseReason reason) {
        switch (reason) {
            case CONNECTION_CLOSE_REASON_FAULT:
                return ConnectionCloseReason.FAULT;
            case CONNECTION_CLOSE_REASON_PEER:
                return ConnectionCloseReason.PEER;
            case CONNECTION_CLOSE_REASON_SHUTDOWN:
                return ConnectionCloseReason.SHUTDOWN;
            case CONNECTION_CLOSE_REASON_BROKER_REMOVED:
                return ConnectionCloseReason.BROKER_REMOVED;
            case CONNECTION_CLOSE_REASON_REFUSED:
                return ConnectionCloseReason.REFUSED;
            case CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE:
                return ConnectionCloseReason.BROKER_UNAVAILABLE;
            case CONNECTION_CLOSE_REASON_BROKER_CRASHED:
                return ConnectionCloseReason.BROKER_CRASHED;
            case CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED:
                return ConnectionCloseReason.CONNECTIONS_CLOSED;
            default:
                throw new IllegalArgumentException("connection close reason is not a known value: " + reason);
        }
    }

    public static ControlProto.ScenarioEvent toWire(ScenarioEvent event) {
        ControlProto.ScenarioEvent.Builder builder = ControlProto.ScenarioEvent.newBuilder()
                .setEventId(event.eventId().value())
                .setSequence(event.sequence())
                .setTimestamp(toWire(event.timestamp()));
        event.causedBy().ifPresent(cause -> builder.setCausedBy(cause.value()));
        if (event instanceof ScenarioEvent.RuleArmed e) {
            ControlProto.ScenarioEvent.RuleArmed.Builder armed =
                    ControlProto.ScenarioEvent.RuleArmed.newBuilder().setRuleId(e.ruleId().value());
            e.arming().ifPresent(armed::setArming);
            builder.setRuleArmed(armed);
        } else if (event instanceof ScenarioEvent.RequestObserved e) {
            ControlProto.ScenarioEvent.RequestObserved.Builder observed =
                    ControlProto.ScenarioEvent.RequestObserved.newBuilder()
                            .setRequestId(e.requestId().value())
                            .setApiKey(e.api().value())
                            .setApiVersion(e.version())
                            .setBroker(e.broker())
                            .setPartitionsTruncated(e.partitionsTruncated());
            for (PartitionReference partition : e.partitions()) {
                observed.addPartitions(toWire(partition));
            }
            e.producer().ifPresent(producer -> observed.setProducer(toWire(producer)));
            e.fetchSession().ifPresent(session -> observed.setFetchSession(ControlProto.FetchSession.newBuilder()
                    .setSessionId(session.sessionId())
                    .setSessionEpoch(session.sessionEpoch())
                    .setForgottenPartitions(session.forgottenPartitions())));
            e.groupMember().ifPresent(group -> observed.setGroupMember(toWire(group)));
            e.requestBytes().ifPresent(observed::setRequestBytes);
            observed.setResponseAttributionUnknown(e.responseAttributionUnknown());
            e.connection().ifPresent(connection -> observed.setConnectionId(connection.value()));
            e.produceAcks().ifPresent(observed::setProduceAcks);
            if (!e.details().isEmpty()) {
                observed.setDetails(toWire(e.details()));
            }
            builder.setRequestObserved(observed);
        } else if (event instanceof ScenarioEvent.RuleMatched e) {
            ControlProto.ScenarioEvent.RuleMatched.Builder matched = ControlProto.ScenarioEvent.RuleMatched.newBuilder()
                    .setRuleId(e.ruleId().value())
                    .setRequestId(e.requestId().value())
                    .setScopeKey(e.scopeKey());
            e.arming().ifPresent(matched::setArming);
            builder.setRuleMatched(matched);
        } else if (event instanceof ScenarioEvent.FaultApplied e) {
            ControlProto.ScenarioEvent.FaultApplied.Builder applied = ControlProto.ScenarioEvent.FaultApplied.newBuilder()
                    .setRuleId(e.ruleId().value())
                    .setRequestId(e.requestId().value())
                    .setPhase(toWire(e.phase()))
                    .setActionKind(e.actionKind());
            e.arming().ifPresent(applied::setArming);
            e.mechanism().ifPresent(m -> applied.setMechanism(ControlProto.FaultMechanism.valueOf("FAULT_MECHANISM_" + m.name())));
            e.errorOrigin().ifPresent(o -> applied.setErrorOrigin(ControlProto.FaultErrorOrigin.valueOf("FAULT_ERROR_ORIGIN_" + o.name())));
            builder.setFaultApplied(applied);
        } else if (event instanceof ScenarioEvent.ResponseWritten e) {
            ControlProto.ScenarioEvent.ResponseWritten.Builder written =
                    ControlProto.ScenarioEvent.ResponseWritten.newBuilder().setRequestId(e.requestId().value());
            e.error().ifPresent(error -> written.setErrorCode(error.value()));
            e.errors().ifPresent(errors -> written.setErrors(toWire(errors)));
            e.bytes().ifPresent(written::setResponseBytes);
            e.connection().ifPresent(connection -> written.setConnectionId(connection.value()));
            builder.setResponseWritten(written);
        } else if (event instanceof ScenarioEvent.ControllerRequestDelegated e) {
            builder.setControllerRequestDelegated(ControlProto.ScenarioEvent.ControllerRequestDelegated.newBuilder()
                    .setRequestId(e.requestId().value()).setApiKey(e.apiKey()).setFromBroker(e.fromBroker()).setToBroker(e.toBroker()));
        } else if (event instanceof ScenarioEvent.ControllerMoved e) {
            builder.setControllerMoved(ControlProto.ScenarioEvent.ControllerMoved.newBuilder()
                    .setFromBroker(e.fromBroker()).setToBroker(e.toBroker()));
        } else if (event instanceof ScenarioEvent.ResponseSnapshotAcquired e) {
            builder.setResponseSnapshotAcquired(ControlProto.ScenarioEvent.ResponseSnapshotAcquired.newBuilder()
                    .setSnapshot(e.snapshot()).setApiKey(e.apiKey()).setApiVersion(e.apiVersion()));
        } else if (event instanceof ScenarioEvent.ConnectionStalled e) {
            ControlProto.ScenarioEvent.ConnectionStalled.Builder stalled =
                    ControlProto.ScenarioEvent.ConnectionStalled.newBuilder().setRuleId(e.ruleId().value());
            e.connection().ifPresent(connection -> stalled.setConnectionId(connection.value()));
            builder.setConnectionStalled(stalled);
        } else if (event instanceof ScenarioEvent.ConnectionClosed e) {
            ControlProto.ScenarioEvent.ConnectionClosed.Builder closed =
                    ControlProto.ScenarioEvent.ConnectionClosed.newBuilder().setReason(toWire(e.reason()));
            e.requestId().ifPresent(request -> closed.setRequestId(request.value()));
            e.connection().ifPresent(connection -> closed.setConnectionId(connection.value()));
            builder.setConnectionClosed(closed);
        } else if (event instanceof ScenarioEvent.RequestHoldResolved e) {
            ControlProto.ScenarioEvent.RequestHoldResolved.Builder resolved =
                    ControlProto.ScenarioEvent.RequestHoldResolved.newBuilder()
                            .setHoldId(e.holdId().value())
                            .setRuleId(e.ruleId().value())
                            .setRequestId(e.requestId().value())
                            .setConnectionId(e.connection().value())
                            .setState(toWire(e.state()))
                            .setCause(toWire(e.cause()));
            e.arming().ifPresent(resolved::setArming);
            builder.setRequestHoldResolved(resolved);
        } else if (event instanceof ScenarioEvent.ResponseWithheld e) {
            ControlProto.ScenarioEvent.ResponseWithheld.Builder withheld = ControlProto.ScenarioEvent.ResponseWithheld.newBuilder()
                    .setHoldId(e.holdId().value())
                    .setRuleId(e.ruleId().value())
                    .setRequestId(e.requestId().value());
            e.arming().ifPresent(withheld::setArming);
            builder.setResponseWithheld(withheld);
        } else if (event instanceof ScenarioEvent.ResponseReleased e) {
            ControlProto.ScenarioEvent.ResponseReleased.Builder released = ControlProto.ScenarioEvent.ResponseReleased.newBuilder()
                    .setHoldId(e.holdId().value())
                    .setRequestId(e.requestId().value())
                    .setState(toWire(e.state()))
                    .setCause(toWire(e.cause()));
            e.delivery().ifPresent(d -> released.setDelivery(toWire(d)));
            builder.setResponseReleased(released);
        } else {
            throw new IllegalStateException("no wire mapping for event " + event.getClass().getName()
                    + ": add it to the control protocol and to WireMapper");
        }
        return builder.build();
    }

    private static ControlProto.PartitionReference toWire(PartitionReference partition) {
        ControlProto.PartitionReference.Builder wire =
                ControlProto.PartitionReference.newBuilder().setPartition(partition.partition());
        if (partition.topic() instanceof TopicReference.Resolved resolved) {
            wire.setTopicName(resolved.name());
        } else if (partition.topic() instanceof TopicReference.Unresolved unresolved) {
            wire.setTopicId(unresolved.id());
        } else {
            throw new IllegalStateException("unmapped topic reference " + partition.topic());
        }
        return wire.build();
    }

    private static ControlProto.ProducerIdentity toWire(ProducerIdentity producer) {
        ControlProto.ProducerIdentity.Builder wire = ControlProto.ProducerIdentity.newBuilder()
                .setProducerId(producer.producerId())
                .setProducerEpoch(producer.producerEpoch())
                .setBatchesTruncated(producer.batchesTruncated());
        producer.transactionalId().ifPresent(wire::setTransactionalId);
        for (ProducerIdentity.ProducedBatch batch : producer.batches()) {
            wire.addBatches(ControlProto.ProducerIdentity.ProducedBatch.newBuilder()
                    .setPartition(toWire(batch.partition()))
                    .setBaseSequence(batch.baseSequence()));
        }
        return wire.build();
    }

    /** The wire form of the details of a request: a member is set exactly when the domain reports it. */
    private static ControlProto.RequestDetails toWire(RequestDetails details) {
        ControlProto.RequestDetails.Builder wire = ControlProto.RequestDetails.newBuilder();
        details.coordinatorKeys().ifPresent(keys -> {
            ControlProto.CoordinatorKeys.Builder out =
                    ControlProto.CoordinatorKeys.newBuilder().addAllKeys(keys.keys()).setTruncated(keys.truncated());
            keys.keyType().ifPresent(out::setKeyType);
            wire.setCoordinatorKeys(out);
        });
        details.groups().ifPresent(groups -> wire.setGroups(
                ControlProto.RequestGroups.newBuilder().addAllGroups(groups.groups()).setTruncated(groups.truncated())));
        details.topics().ifPresent(topics -> {
            ControlProto.RequestTopics.Builder out =
                    ControlProto.RequestTopics.newBuilder().setAllTopics(topics.allTopics()).setTruncated(topics.truncated());
            for (RequestTopics.Target target : topics.targets()) {
                ControlProto.RequestTopics.Target.Builder t = ControlProto.RequestTopics.Target.newBuilder();
                if (target.topic() instanceof TopicReference.Resolved resolved) {
                    t.setTopicName(resolved.name());
                } else if (target.topic() instanceof TopicReference.Unresolved unresolved) {
                    t.setTopicId(unresolved.id());
                } else {
                    throw new IllegalStateException("unmapped topic reference " + target.topic());
                }
                target.partition().ifPresent(t::setPartition);
                out.addTargets(t);
            }
            wire.setTopics(out);
        });
        details.produceCompression().ifPresent(compression -> {
            ControlProto.ProduceCompression.Builder out =
                    ControlProto.ProduceCompression.newBuilder().setTruncated(compression.truncated());
            for (ProduceCompression.BatchCodec batch : compression.batches()) {
                out.addBatches(ControlProto.ProduceCompression.BatchCodec.newBuilder()
                        .setPartition(toWire(batch.partition()))
                        .setCodec(batch.codec()));
            }
            wire.setProduceCompression(out);
        });
        details.endTxnCommit().ifPresent(wire::setEndTxnCommit);
        return wire.build();
    }

    /** The domain form of the details of a request; a malformed member is a protocol violation, never a default. */
    private static RequestDetails detailsFromWire(ControlProto.RequestDetails details) {
        Optional<CoordinatorKeys> keys = Optional.empty();
        if (details.hasCoordinatorKeys()) {
            ControlProto.CoordinatorKeys wire = details.getCoordinatorKeys();
            if (wire.hasKeyType() && (wire.getKeyType() < Byte.MIN_VALUE || wire.getKeyType() > Byte.MAX_VALUE)) {
                throw new IllegalArgumentException("coordinator key type out of range: " + wire.getKeyType());
            }
            keys = Optional.of(new CoordinatorKeys(
                    wire.hasKeyType() ? java.util.OptionalInt.of(wire.getKeyType()) : java.util.OptionalInt.empty(),
                    wire.getKeysList(),
                    wire.getTruncated()));
        }
        Optional<RequestGroups> groups = details.hasGroups()
                ? Optional.of(new RequestGroups(details.getGroups().getGroupsList(), details.getGroups().getTruncated()))
                : Optional.empty();
        Optional<RequestTopics> topics = Optional.empty();
        if (details.hasTopics()) {
            List<RequestTopics.Target> targets = new ArrayList<>();
            for (ControlProto.RequestTopics.Target target : details.getTopics().getTargetsList()) {
                TopicReference topic;
                if (target.getTopicCase() == ControlProto.RequestTopics.Target.TopicCase.TOPIC_NAME) {
                    topic = new TopicReference.Resolved(target.getTopicName());
                } else if (target.getTopicCase() == ControlProto.RequestTopics.Target.TopicCase.TOPIC_ID) {
                    topic = new TopicReference.Unresolved(target.getTopicId());
                } else {
                    throw new IllegalArgumentException("a topic target names no topic");
                }
                targets.add(new RequestTopics.Target(
                        topic, target.hasPartition() ? java.util.OptionalInt.of(target.getPartition()) : java.util.OptionalInt.empty()));
            }
            topics = Optional.of(new RequestTopics(details.getTopics().getAllTopics(), targets, details.getTopics().getTruncated()));
        }
        Optional<ProduceCompression> compression = Optional.empty();
        if (details.hasProduceCompression()) {
            List<ProduceCompression.BatchCodec> batches = new ArrayList<>();
            for (ControlProto.ProduceCompression.BatchCodec batch : details.getProduceCompression().getBatchesList()) {
                if (!batch.hasPartition()) {
                    throw new IllegalArgumentException("a batch codec names no partition");
                }
                batches.add(new ProduceCompression.BatchCodec(partitionFromWire(batch.getPartition()), batch.getCodec()));
            }
            compression = Optional.of(new ProduceCompression(batches, details.getProduceCompression().getTruncated()));
        }
        return new RequestDetails(
                keys,
                groups,
                topics,
                compression,
                details.hasEndTxnCommit() ? Optional.of(details.getEndTxnCommit()) : Optional.empty());
    }

    private static ControlProto.GroupMember toWire(GroupMember group) {
        ControlProto.GroupMember.Builder wire = ControlProto.GroupMember.newBuilder().setGroupId(group.groupId());
        group.memberId().ifPresent(wire::setMemberId);
        group.instanceId().ifPresent(wire::setInstanceId);
        group.generation().ifPresent(wire::setGeneration);
        group.memberEpoch().ifPresent(wire::setMemberEpoch);
        group.generationOrMemberEpoch().ifPresent(wire::setGenerationOrMemberEpoch);
        return wire.build();
    }

    private static GroupMember groupFromWire(ControlProto.GroupMember group) {
        return new GroupMember(
                group.getGroupId(),
                group.hasMemberId() ? Optional.of(group.getMemberId()) : Optional.empty(),
                group.hasInstanceId() ? Optional.of(group.getInstanceId()) : Optional.empty(),
                group.hasGeneration() ? java.util.OptionalInt.of(group.getGeneration()) : java.util.OptionalInt.empty(),
                group.hasMemberEpoch() ? java.util.OptionalInt.of(group.getMemberEpoch()) : java.util.OptionalInt.empty(),
                group.hasGenerationOrMemberEpoch()
                        ? java.util.OptionalInt.of(group.getGenerationOrMemberEpoch())
                        : java.util.OptionalInt.empty());
    }

    private static int bytesFromWire(int unsigned) {
        if (unsigned < 0) {
            throw new IllegalArgumentException("frame size out of range: " + Integer.toUnsignedString(unsigned));
        }
        return unsigned;
    }

    private static FetchSession fetchSessionFromWire(ControlProto.FetchSession session) {
        if (session.getForgottenPartitions() < 0) {
            throw new IllegalArgumentException("forgotten partitions out of range: " + session.getForgottenPartitions());
        }
        return new FetchSession(session.getSessionId(), session.getSessionEpoch(), session.getForgottenPartitions());
    }

    private static ControlProto.ResponseErrors toWire(ResponseErrors errors) {
        ControlProto.ResponseErrors.Builder wire =
                ControlProto.ResponseErrors.newBuilder().setEntitiesTruncated(errors.entitiesTruncated());
        errors.topLevel().ifPresent(code -> wire.setTopLevelErrorCode(code.value()));
        for (ResponseErrors.EntityError entity : errors.entities()) {
            ControlProto.ResponseErrors.EntityError.Builder out =
                    ControlProto.ResponseErrors.EntityError.newBuilder().setErrorCode(entity.error().value());
            entity.group().ifPresent(out::setGroupScope);
            if (entity.entity() instanceof ResponseErrors.Entity.Partition p) {
                out.setPartition(toWire(p.partition()));
            } else if (entity.entity() instanceof ResponseErrors.Entity.Topic t) {
                ControlProto.ResponseErrors.TopicEntity.Builder topic = ControlProto.ResponseErrors.TopicEntity.newBuilder();
                if (t.topic() instanceof TopicReference.Resolved resolved) {
                    topic.setTopicName(resolved.name());
                } else if (t.topic() instanceof TopicReference.Unresolved unresolved) {
                    topic.setTopicId(unresolved.id());
                } else {
                    throw new IllegalStateException("unmapped topic reference " + t.topic());
                }
                out.setTopic(topic);
            } else if (entity.entity() instanceof ResponseErrors.Entity.Group g) {
                out.setGroupId(g.groupId());
            } else if (entity.entity() instanceof ResponseErrors.Entity.CoordinatorKey k) {
                out.setCoordinatorKey(k.key());
            } else if (entity.entity() instanceof ResponseErrors.Entity.ConfigResource r) {
                out.setConfigResource(ControlProto.ResponseErrors.ConfigResource.newBuilder()
                        .setResourceType(r.resourceType()).setName(r.name()));
            } else {
                throw new IllegalStateException("unmapped response entity " + entity.entity());
            }
            wire.addEntities(out);
        }
        return wire.build();
    }

    private static ResponseErrors responseErrorsFromWire(ControlProto.ResponseErrors errors) {
        List<ResponseErrors.EntityError> entities = new ArrayList<>();
        for (ControlProto.ResponseErrors.EntityError entity : errors.getEntitiesList()) {
            ResponseErrors.Entity mapped;
            switch (entity.getEntityCase()) {
                case PARTITION:
                    mapped = new ResponseErrors.Entity.Partition(partitionFromWire(entity.getPartition()));
                    break;
                case TOPIC: {
                    ControlProto.ResponseErrors.TopicEntity topic = entity.getTopic();
                    if (topic.getTopicCase() == ControlProto.ResponseErrors.TopicEntity.TopicCase.TOPIC_NAME) {
                        mapped = new ResponseErrors.Entity.Topic(new TopicReference.Resolved(topic.getTopicName()));
                    } else if (topic.getTopicCase() == ControlProto.ResponseErrors.TopicEntity.TopicCase.TOPIC_ID) {
                        mapped = new ResponseErrors.Entity.Topic(new TopicReference.Unresolved(topic.getTopicId()));
                    } else {
                        throw new IllegalArgumentException("a topic entity names no topic");
                    }
                    break;
                }
                case GROUP_ID:
                    mapped = new ResponseErrors.Entity.Group(entity.getGroupId());
                    break;
                case COORDINATOR_KEY:
                    mapped = new ResponseErrors.Entity.CoordinatorKey(entity.getCoordinatorKey());
                    break;
                case CONFIG_RESOURCE:
                    mapped = new ResponseErrors.Entity.ConfigResource(
                            entity.getConfigResource().getResourceType(), entity.getConfigResource().getName());
                    break;
                default:
                    throw new IllegalArgumentException("a response error names no entity");
            }
            entities.add(new ResponseErrors.EntityError(
                    mapped,
                    KafkaErrorCode.of(entity.getErrorCode()),
                    entity.hasGroupScope() ? Optional.of(entity.getGroupScope()) : Optional.empty()));
        }
        return new ResponseErrors(
                errors.hasTopLevelErrorCode()
                        ? Optional.of(KafkaErrorCode.of(errors.getTopLevelErrorCode()))
                        : Optional.empty(),
                entities,
                errors.getEntitiesTruncated());
    }

    private static PartitionReference partitionFromWire(ControlProto.PartitionReference partition) {
        TopicReference topic;
        if (partition.getTopicCase() == ControlProto.PartitionReference.TopicCase.TOPIC_NAME) {
            topic = new TopicReference.Resolved(partition.getTopicName());
        } else if (partition.getTopicCase() == ControlProto.PartitionReference.TopicCase.TOPIC_ID) {
            topic = new TopicReference.Unresolved(partition.getTopicId());
        } else {
            throw new IllegalArgumentException("a partition reference names no topic");
        }
        return new PartitionReference(topic, partition.getPartition());
    }

    private static ProducerIdentity producerFromWire(ControlProto.ProducerIdentity producer) {
        if (producer.getProducerEpoch() < Short.MIN_VALUE || producer.getProducerEpoch() > Short.MAX_VALUE) {
            throw new IllegalArgumentException("producer epoch out of range: " + producer.getProducerEpoch());
        }
        List<ProducerIdentity.ProducedBatch> batches = new ArrayList<>();
        for (ControlProto.ProducerIdentity.ProducedBatch batch : producer.getBatchesList()) {
            if (!batch.hasPartition()) {
                throw new IllegalArgumentException("a produced batch names no partition");
            }
            batches.add(new ProducerIdentity.ProducedBatch(partitionFromWire(batch.getPartition()), batch.getBaseSequence()));
        }
        return new ProducerIdentity(
                producer.getProducerId(),
                (short) producer.getProducerEpoch(),
                producer.hasTransactionalId() ? Optional.of(producer.getTransactionalId()) : Optional.empty(),
                batches,
                producer.getBatchesTruncated());
    }

    public static ScenarioEvent fromWire(ControlProto.ScenarioEvent event) {
        return checked("event " + event.getSequence(), () -> {
            EventId id = new EventId(event.getEventId());
            long sequence = event.getSequence();
            if (!event.hasTimestamp()) {
                throw new IllegalArgumentException("the event has no timestamp");
            }
            Instant timestamp = Instant.ofEpochSecond(event.getTimestamp().getSeconds(), event.getTimestamp().getNanos());
            Optional<EventId> causedBy = event.hasCausedBy() ? Optional.of(new EventId(event.getCausedBy())) : Optional.empty();
            switch (event.getBodyCase()) {
                case RULE_ARMED:
                    return new ScenarioEvent.RuleArmed(
                            id, sequence, timestamp, new RuleId(event.getRuleArmed().getRuleId()), causedBy,
                            arming(event.getRuleArmed().hasArming(), event.getRuleArmed().getArming()));
                case REQUEST_OBSERVED: {
                    ControlProto.ScenarioEvent.RequestObserved e = event.getRequestObserved();
                    List<PartitionReference> partitions = new ArrayList<>();
                    for (ControlProto.PartitionReference partition : e.getPartitionsList()) {
                        partitions.add(partitionFromWire(partition));
                    }
                    if (e.getApiVersion() < Short.MIN_VALUE || e.getApiVersion() > Short.MAX_VALUE) {
                        throw new IllegalArgumentException("API version out of range: " + e.getApiVersion());
                    }
                    return new ScenarioEvent.RequestObserved(
                            id,
                            sequence,
                            timestamp,
                            new RequestId(e.getRequestId()),
                            KafkaApiKey.of(e.getApiKey()),
                            (short) e.getApiVersion(),
                            e.getBroker(),
                            partitions,
                            e.getPartitionsTruncated(),
                            e.hasProducer() ? Optional.of(producerFromWire(e.getProducer())) : Optional.empty(),
                            e.hasFetchSession() ? Optional.of(fetchSessionFromWire(e.getFetchSession())) : Optional.empty(),
                            e.hasGroupMember() ? Optional.of(groupFromWire(e.getGroupMember())) : Optional.empty(),
                            e.hasRequestBytes() ? java.util.OptionalInt.of(bytesFromWire(e.getRequestBytes())) : java.util.OptionalInt.empty(),
                            e.getResponseAttributionUnknown(),
                            e.hasConnectionId() ? Optional.of(new ConnectionId(e.getConnectionId())) : Optional.empty(),
                            e.hasProduceAcks() ? java.util.OptionalInt.of(e.getProduceAcks()) : java.util.OptionalInt.empty(),
                            e.hasDetails() ? detailsFromWire(e.getDetails()) : RequestDetails.NONE,
                            causedBy);
                }
                case RULE_MATCHED: {
                    ControlProto.ScenarioEvent.RuleMatched e = event.getRuleMatched();
                    return new ScenarioEvent.RuleMatched(
                            id,
                            sequence,
                            timestamp,
                            new RuleId(e.getRuleId()),
                            new RequestId(e.getRequestId()),
                            e.getScopeKey(),
                            causedBy,
                            arming(e.hasArming(), e.getArming()));
                }
                case FAULT_APPLIED: {
                    ControlProto.ScenarioEvent.FaultApplied e = event.getFaultApplied();
                    return new ScenarioEvent.FaultApplied(
                            id,
                            sequence,
                            timestamp,
                            new RuleId(e.getRuleId()),
                            new RequestId(e.getRequestId()),
                            fromWire(e.getPhase()),
                            e.getActionKind(),
                            causedBy,
                            arming(e.hasArming(), e.getArming()),
                            faultMechanism(e),
                            faultErrorOrigin(e));
                }
                case RESPONSE_WRITTEN: {
                    ControlProto.ScenarioEvent.ResponseWritten e = event.getResponseWritten();
                    return new ScenarioEvent.ResponseWritten(
                            id,
                            sequence,
                            timestamp,
                            new RequestId(e.getRequestId()),
                            e.hasErrorCode() ? Optional.of(KafkaErrorCode.of(e.getErrorCode())) : Optional.empty(),
                            e.hasErrors() ? Optional.of(responseErrorsFromWire(e.getErrors())) : Optional.empty(),
                            e.hasResponseBytes() ? java.util.OptionalInt.of(bytesFromWire(e.getResponseBytes())) : java.util.OptionalInt.empty(),
                            e.hasConnectionId() ? Optional.of(new ConnectionId(e.getConnectionId())) : Optional.empty(),
                            causedBy);
                }
                case CONTROLLER_REQUEST_DELEGATED: {
                    ControlProto.ScenarioEvent.ControllerRequestDelegated e = event.getControllerRequestDelegated();
                    return new ScenarioEvent.ControllerRequestDelegated(
                            id, sequence, timestamp, new RequestId(e.getRequestId()), e.getApiKey(), e.getFromBroker(), e.getToBroker(), causedBy);
                }
                case CONTROLLER_MOVED: {
                    ControlProto.ScenarioEvent.ControllerMoved e = event.getControllerMoved();
                    return new ScenarioEvent.ControllerMoved(id, sequence, timestamp, e.getFromBroker(), e.getToBroker(), causedBy);
                }
                case RESPONSE_SNAPSHOT_ACQUIRED: {
                    ControlProto.ScenarioEvent.ResponseSnapshotAcquired e = event.getResponseSnapshotAcquired();
                    return new ScenarioEvent.ResponseSnapshotAcquired(
                            id, sequence, timestamp, e.getSnapshot(), e.getApiKey(), e.getApiVersion(), causedBy);
                }
                case CONNECTION_STALLED: {
                    ControlProto.ScenarioEvent.ConnectionStalled e = event.getConnectionStalled();
                    return new ScenarioEvent.ConnectionStalled(
                            id,
                            sequence,
                            timestamp,
                            new RuleId(e.getRuleId()),
                            e.hasConnectionId() ? Optional.of(new ConnectionId(e.getConnectionId())) : Optional.empty(),
                            causedBy);
                }
                case CONNECTION_CLOSED: {
                    ControlProto.ScenarioEvent.ConnectionClosed e = event.getConnectionClosed();
                    return new ScenarioEvent.ConnectionClosed(
                            id,
                            sequence,
                            timestamp,
                            fromWire(e.getReason()),
                            e.hasRequestId() ? Optional.of(new RequestId(e.getRequestId())) : Optional.empty(),
                            e.hasConnectionId() ? Optional.of(new ConnectionId(e.getConnectionId())) : Optional.empty(),
                            causedBy);
                }
                case REQUEST_HOLD_RESOLVED: {
                    ControlProto.ScenarioEvent.RequestHoldResolved e = event.getRequestHoldResolved();
                    // A hold exists only for a request bound to a connection, so a resolution without one is not a
                    // resolution: absent is never read as a default.
                    return new ScenarioEvent.RequestHoldResolved(
                            id,
                            sequence,
                            timestamp,
                            new HoldId(e.getHoldId()),
                            new RuleId(e.getRuleId()),
                            new RequestId(e.getRequestId()),
                            new ConnectionId(e.getConnectionId()),
                            fromWire(e.getState()),
                            fromWire(e.getCause()),
                            causedBy,
                            arming(e.hasArming(), e.getArming()));
                }
                case RESPONSE_WITHHELD: {
                    ControlProto.ScenarioEvent.ResponseWithheld e = event.getResponseWithheld();
                    return new ScenarioEvent.ResponseWithheld(
                            id,
                            sequence,
                            timestamp,
                            new HoldId(e.getHoldId()),
                            new RuleId(e.getRuleId()),
                            new RequestId(e.getRequestId()),
                            causedBy,
                            arming(e.hasArming(), e.getArming()));
                }
                case RESPONSE_RELEASED: {
                    ControlProto.ScenarioEvent.ResponseReleased e = event.getResponseReleased();
                    return new ScenarioEvent.ResponseReleased(
                            id,
                            sequence,
                            timestamp,
                            new HoldId(e.getHoldId()),
                            new RequestId(e.getRequestId()),
                            fromWire(e.getState()),
                            fromWire(e.getCause()),
                            causedBy,
                            e.hasDelivery() ? Optional.of(fromWire(e.getDelivery())) : Optional.empty());
                }
                default:
                    throw new IllegalArgumentException("the event has no body or one this version does not know");
            }
        });
    }

    // --- holds (#125, #58) ---

    private static ControlProto.HoldState toWire(HoldState state) {
        switch (state) {
            case RELEASED:
                return ControlProto.HoldState.HOLD_STATE_RELEASED;
            case DISCARDED:
                return ControlProto.HoldState.HOLD_STATE_DISCARDED;
            default:
                throw new IllegalStateException("unmapped hold state " + state);
        }
    }

    private static HoldState fromWire(ControlProto.HoldState state) {
        switch (state) {
            case HOLD_STATE_RELEASED:
                return HoldState.RELEASED;
            case HOLD_STATE_DISCARDED:
                return HoldState.DISCARDED;
            default:
                throw new IllegalArgumentException("the hold state is not a known value: " + state);
        }
    }

    private static ControlProto.HoldCause toWire(HoldCause cause) {
        switch (cause) {
            case RELEASE_REQUESTED:
                return ControlProto.HoldCause.HOLD_CAUSE_RELEASE_REQUESTED;
            case CONNECTION_LOST:
                return ControlProto.HoldCause.HOLD_CAUSE_CONNECTION_LOST;
            case SESSION_CLOSED:
                return ControlProto.HoldCause.HOLD_CAUSE_SESSION_CLOSED;
            case BOUND_EXPIRED:
                return ControlProto.HoldCause.HOLD_CAUSE_BOUND_EXPIRED;
            case RETENTION_EXPIRED:
                return ControlProto.HoldCause.HOLD_CAUSE_RETENTION_EXPIRED;
            default:
                throw new IllegalStateException("unmapped hold cause " + cause);
        }
    }

    private static HoldCause fromWire(ControlProto.HoldCause cause) {
        switch (cause) {
            case HOLD_CAUSE_RELEASE_REQUESTED:
                return HoldCause.RELEASE_REQUESTED;
            case HOLD_CAUSE_CONNECTION_LOST:
                return HoldCause.CONNECTION_LOST;
            case HOLD_CAUSE_SESSION_CLOSED:
                return HoldCause.SESSION_CLOSED;
            case HOLD_CAUSE_BOUND_EXPIRED:
                return HoldCause.BOUND_EXPIRED;
            case HOLD_CAUSE_RETENTION_EXPIRED:
                return HoldCause.RETENTION_EXPIRED;
            default:
                throw new IllegalArgumentException("the hold cause is not a known value: " + cause);
        }
    }

    public static ControlProto.HoldResolution toWire(HoldOutcome outcome) {
        ControlProto.HoldResolution.Builder out = ControlProto.HoldResolution.newBuilder()
                .setHoldId(outcome.hold().value())
                .setRequestId(outcome.request().value())
                .setState(toWire(outcome.state()))
                .setCause(toWire(outcome.cause()));
        outcome.delivery().ifPresent(d -> out.setDelivery(toWire(d)));
        return out.build();
    }

    public static HoldOutcome fromWire(ControlProto.HoldResolution resolution) {
        return checked("hold resolution", () -> new HoldOutcome(
                new HoldId(resolution.getHoldId()),
                new RequestId(resolution.getRequestId()),
                fromWire(resolution.getState()),
                fromWire(resolution.getCause()),
                resolution.hasDelivery() ? Optional.of(fromWire(resolution.getDelivery())) : Optional.empty()));
    }

    private static ControlProto.ResponseDelivery toWire(ResponseDelivery delivery) {
        ControlProto.ResponseDelivery.Builder out = ControlProto.ResponseDelivery.newBuilder()
                .setOutcome(switch (delivery.outcome()) {
                    case WRITTEN -> ControlProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_WRITTEN;
                    case WRITE_FAILED -> ControlProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED;
                    case PEER_CLOSED -> ControlProto.ResponseDeliveryOutcome.RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED;
                })
                .setAttempt(switch (delivery.attempt()) {
                    case NOT_ATTEMPTED -> ControlProto.WriteAttempt.WRITE_ATTEMPT_NOT_ATTEMPTED;
                    case ACCEPTED -> ControlProto.WriteAttempt.WRITE_ATTEMPT_ACCEPTED;
                    case FAILED -> ControlProto.WriteAttempt.WRITE_ATTEMPT_FAILED;
                });
        delivery.peerClose().ifPresent(p -> out.setPeerClose(switch (p) {
            case FIN -> ControlProto.PeerCloseKind.PEER_CLOSE_KIND_FIN;
            case RST -> ControlProto.PeerCloseKind.PEER_CLOSE_KIND_RST;
            case READ_ERROR -> ControlProto.PeerCloseKind.PEER_CLOSE_KIND_READ_ERROR;
        }));
        delivery.errorClass().ifPresent(out::setErrorClass);
        return out.build();
    }

    private static ResponseDelivery fromWire(ControlProto.ResponseDelivery delivery) {
        ResponseDelivery.Outcome outcome;
        switch (delivery.getOutcome()) {
            case RESPONSE_DELIVERY_OUTCOME_WRITTEN:
                outcome = ResponseDelivery.Outcome.WRITTEN;
                break;
            case RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED:
                outcome = ResponseDelivery.Outcome.WRITE_FAILED;
                break;
            case RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED:
                outcome = ResponseDelivery.Outcome.PEER_CLOSED;
                break;
            default:
                throw new IllegalArgumentException("the delivery outcome is not a known value: " + delivery.getOutcome());
        }
        ResponseDelivery.Attempt attempt;
        switch (delivery.getAttempt()) {
            case WRITE_ATTEMPT_NOT_ATTEMPTED:
                attempt = ResponseDelivery.Attempt.NOT_ATTEMPTED;
                break;
            case WRITE_ATTEMPT_ACCEPTED:
                attempt = ResponseDelivery.Attempt.ACCEPTED;
                break;
            case WRITE_ATTEMPT_FAILED:
                attempt = ResponseDelivery.Attempt.FAILED;
                break;
            default:
                throw new IllegalArgumentException("the write attempt is not a known value: " + delivery.getAttempt());
        }
        Optional<ResponseDelivery.PeerClose> peerClose = Optional.empty();
        if (delivery.hasPeerClose()) {
            switch (delivery.getPeerClose()) {
                case PEER_CLOSE_KIND_FIN:
                    peerClose = Optional.of(ResponseDelivery.PeerClose.FIN);
                    break;
                case PEER_CLOSE_KIND_RST:
                    peerClose = Optional.of(ResponseDelivery.PeerClose.RST);
                    break;
                case PEER_CLOSE_KIND_READ_ERROR:
                    peerClose = Optional.of(ResponseDelivery.PeerClose.READ_ERROR);
                    break;
                default:
                    throw new IllegalArgumentException("the peer close is not a known value: " + delivery.getPeerClose());
            }
        }
        return new ResponseDelivery(
                outcome, peerClose, attempt, delivery.hasErrorClass() ? Optional.of(delivery.getErrorClass()) : Optional.empty());
    }

    // --- state witnesses (protocol version 2, #62) ---

    public static ControlProto.ConsistencyGuarantee toWire(ConsistencyGuarantee guarantee) {
        switch (guarantee) {
            case UNORDERED:
                return ControlProto.ConsistencyGuarantee.CONSISTENCY_GUARANTEE_UNORDERED;
            case AT_LEAST_FRONTIER:
                return ControlProto.ConsistencyGuarantee.CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER;
            case ATOMIC_AT_FRONTIER:
                return ControlProto.ConsistencyGuarantee.CONSISTENCY_GUARANTEE_ATOMIC_AT_FRONTIER;
            default:
                throw new IllegalStateException("unmapped consistency guarantee " + guarantee);
        }
    }

    private static ConsistencyGuarantee fromWire(ControlProto.ConsistencyGuarantee guarantee) {
        switch (guarantee) {
            case CONSISTENCY_GUARANTEE_UNORDERED:
                return ConsistencyGuarantee.UNORDERED;
            case CONSISTENCY_GUARANTEE_AT_LEAST_FRONTIER:
                return ConsistencyGuarantee.AT_LEAST_FRONTIER;
            case CONSISTENCY_GUARANTEE_ATOMIC_AT_FRONTIER:
                return ConsistencyGuarantee.ATOMIC_AT_FRONTIER;
            default:
                throw new IllegalArgumentException("the consistency guarantee is not a known value: " + guarantee);
        }
    }

    private static ControlProto.PartitionRef toWire(TopicPartition partition) {
        return ControlProto.PartitionRef.newBuilder()
                .setTopic(partition.topic())
                .setPartition(partition.partition())
                .build();
    }

    private static TopicPartition fromWire(ControlProto.PartitionRef partition) {
        return new TopicPartition(partition.getTopic(), partition.getPartition());
    }

    private static Set<TopicPartition> partitionsFromWire(List<ControlProto.PartitionRef> partitions) {
        Set<TopicPartition> result = new LinkedHashSet<>();
        for (ControlProto.PartitionRef partition : partitions) {
            result.add(fromWire(partition));
        }
        return result;
    }

    public static ControlProto.StateQuery toWire(StateQuery query) {
        ControlProto.StateQuery.Builder wire = ControlProto.StateQuery.newBuilder();
        if (query instanceof StateQuery.CommittedOffsets committed) {
            ControlProto.CommittedOffsetsQuery.Builder body =
                    ControlProto.CommittedOffsetsQuery.newBuilder().setGroup(committed.group());
            committed.partitions().forEach(partition -> body.addPartitions(toWire(partition)));
            return wire.setCommittedOffsets(body).build();
        }
        if (query instanceof StateQuery.PartitionOffsets offsets) {
            ControlProto.PartitionOffsetsQuery.Builder body = ControlProto.PartitionOffsetsQuery.newBuilder();
            offsets.partitions().forEach(partition -> body.addPartitions(toWire(partition)));
            return wire.setPartitionOffsets(body).build();
        }
        if (query instanceof StateQuery.LogRead read) {
            return wire.setLogRead(ControlProto.LogReadQuery.newBuilder()
                            .setPartition(toWire(read.partition()))
                            .setMaxRecords(read.maxRecords())
                            .setIsolation(read.isolation() == ReadIsolation.READ_COMMITTED
                                    ? ControlProto.ReadIsolation.READ_ISOLATION_COMMITTED
                                    : ControlProto.ReadIsolation.READ_ISOLATION_UNCOMMITTED))
                    .build();
        }
        if (query instanceof StateQuery.GroupState group) {
            return wire.setGroupState(ControlProto.GroupStateQuery.newBuilder().setGroup(group.group())).build();
        }
        if (query instanceof StateQuery.TransactionState transaction) {
            return wire.setTransactionState(ControlProto.TransactionStateQuery.newBuilder()
                            .setTransactionalId(transaction.transactionalId()))
                    .build();
        }
        if (query instanceof StateQuery.Topology topology) {
            return wire.setTopology(ControlProto.TopologyQuery.newBuilder()
                            .addAllTopics(new java.util.TreeSet<>(topology.topics()))
                            .addAllGroups(new java.util.TreeSet<>(topology.groups())).addAllTransactionalIds(new java.util.TreeSet<>(topology.transactionalIds())).addAllShareKeys(topology.shareKeys().stream().sorted().map(WireMapper::shareKey).toList()))
                    .build();
        }
        if (query instanceof StateQuery.ConnectionStats stats) {
            return wire.setConnectionStats(ControlProto.ConnectionStatsQuery.newBuilder()
                            .addAllBrokers(new java.util.TreeSet<>(stats.brokers())))
                    .build();
        }
        throw new IllegalStateException("no wire mapping for state query " + query.getClass().getName()
                + ": add it to the control protocol and to WireMapper");
    }

    public static StateQuery fromWire(ControlProto.StateQuery query) {
        return checked("state query", () -> {
            switch (query.getQueryCase()) {
                case GROUP_STATE:
                    return new StateQuery.GroupState(query.getGroupState().getGroup());
                case TOPOLOGY: {
                    java.util.Set<String> topics = new java.util.HashSet<>(query.getTopology().getTopicsList());
                    java.util.Set<String> groups = new java.util.HashSet<>(query.getTopology().getGroupsList());
                    var txns = new java.util.HashSet<>(query.getTopology().getTransactionalIdsList());
                    if (topics.size() != query.getTopology().getTopicsCount() || groups.size() != query.getTopology().getGroupsCount() || txns.size()!=query.getTopology().getTransactionalIdsCount()) {
                        throw new IllegalArgumentException("a topology query names a topic or group twice");
                    }
                    var shares=query.getTopology().getShareKeysList().stream().map(WireMapper::shareKey).collect(java.util.stream.Collectors.toSet());
                    if(shares.size()!=query.getTopology().getShareKeysCount())throw new IllegalArgumentException("duplicate share partition");
                    return new StateQuery.Topology(topics, groups, txns,shares);
                }
                case TRANSACTION_STATE:
                    return new StateQuery.TransactionState(query.getTransactionState().getTransactionalId());
                case CONNECTION_STATS: {
                    java.util.Set<Integer> brokers = new java.util.HashSet<>(query.getConnectionStats().getBrokersList());
                    if (brokers.size() != query.getConnectionStats().getBrokersCount()) {
                        throw new IllegalArgumentException("a connection stats query names a broker twice");
                    }
                    return new StateQuery.ConnectionStats(brokers);
                }
                case COMMITTED_OFFSETS:
                    return new StateQuery.CommittedOffsets(
                            query.getCommittedOffsets().getGroup(),
                            partitionsFromWire(query.getCommittedOffsets().getPartitionsList()));
                case PARTITION_OFFSETS:
                    return new StateQuery.PartitionOffsets(
                            partitionsFromWire(query.getPartitionOffsets().getPartitionsList()));
                case LOG_READ: {
                    ControlProto.LogReadQuery read = query.getLogRead();
                    if (!read.hasPartition()) {
                        throw new IllegalArgumentException("a log read names its partition");
                    }
                    ReadIsolation isolation;
                    switch (read.getIsolation()) {
                        case READ_ISOLATION_UNCOMMITTED:
                            isolation = ReadIsolation.READ_UNCOMMITTED;
                            break;
                        case READ_ISOLATION_COMMITTED:
                            isolation = ReadIsolation.READ_COMMITTED;
                            break;
                        default:
                            throw new IllegalArgumentException("the read isolation is not a known value");
                    }
                    return new StateQuery.LogRead(fromWire(read.getPartition()), read.getMaxRecords(), isolation);
                }
                default:
                    throw new IllegalArgumentException("the state query has no body or one this version does not know");
            }
        });
    }

    /** The request a host receives: the query and the weakest guarantee the asker accepts, both required. */
    public static StateRequest fromWire(ControlProto.ReadStateRequest request) {
        return checked("state request", () -> {
            if (!request.hasQuery()) {
                throw new IllegalArgumentException("a state read names its query");
            }
            return new StateRequest(fromWire(request.getQuery()), fromWire(request.getMinimum()));
        });
    }

    public static ControlProto.StateSnapshot toWire(StateSnapshot snapshot) {
        ControlProto.StateSnapshot.Builder wire = ControlProto.StateSnapshot.newBuilder()
                .setQuery(toWire(snapshot.query()))
                .setGuarantee(toWire(snapshot.guarantee()))
                .setProvenance(snapshot.provenance());
        snapshot.frontier().ifPresent(wire::setFrontier);
        StateAnswer answer = snapshot.answer();
        if (answer instanceof StateAnswer.Present present) {
            wire.setPresent(toWire(present.value()));
        } else if (answer instanceof StateAnswer.Unsupported unsupported) {
            wire.setUnsupported(ControlProto.StateRefusal.newBuilder().setReason(unsupported.reason()));
        } else if (answer instanceof StateAnswer.Unavailable unavailable) {
            wire.setUnavailable(ControlProto.StateRefusal.newBuilder().setReason(unavailable.reason()));
        } else {
            throw new IllegalStateException("no wire mapping for state answer " + answer.getClass().getName());
        }
        return wire.build();
    }

    private static ControlProto.StateValue toWire(StateValue value) {
        ControlProto.StateValue.Builder wire = ControlProto.StateValue.newBuilder();
        if (value instanceof StateValue.CommittedOffsetsValue committed) {
            ControlProto.CommittedOffsetsValue.Builder body = ControlProto.CommittedOffsetsValue.newBuilder();
            committed.offsets().forEach((partition, offset) -> body.addOffsets(ControlProto.CommittedOffset.newBuilder()
                    .setPartition(toWire(partition))
                    .setOffset(offset)));
            return wire.setCommittedOffsets(body).build();
        }
        if (value instanceof StateValue.PartitionOffsetsValue offsets) {
            ControlProto.PartitionOffsetsValue.Builder body = ControlProto.PartitionOffsetsValue.newBuilder();
            offsets.offsets().forEach((partition, offset) -> {
                ControlProto.PartitionOffsetEntry.Builder entry = ControlProto.PartitionOffsetEntry.newBuilder()
                        .setPartition(toWire(partition))
                        .setLogStart(offset.logStart())
                        .setHighWatermark(offset.highWatermark());
                offset.lastStableOffset().ifPresent(entry::setLastStableOffset);
                body.addOffsets(entry);
            });
            return wire.setPartitionOffsets(body).build();
        }
        if (value instanceof StateValue.ConnectionStatsValue stats) {
            ControlProto.ConnectionStatsValue.Builder body = ControlProto.ConnectionStatsValue.newBuilder();
            new java.util.TreeMap<>(stats.brokers()).forEach((broker, counts) -> body.addBrokers(
                    ControlProto.ConnectionStatsValue.Broker.newBuilder()
                            .setBrokerId(broker)
                            .setAccepted(counts.accepted())
                            .setRejected(counts.rejected())
                            .setOpen(counts.open())));
            return wire.setConnectionStats(body).build();
        }
        if (value instanceof StateValue.TransactionStateValue transaction) {
            ControlProto.TransactionStateValue.Builder body = ControlProto.TransactionStateValue.newBuilder()
                    .setTransactionalId(transaction.transactionalId())
                    .setExists(transaction.exists())
                    .setState(transaction.state())
                    .setProducerId(transaction.producerId())
                    .setProducerEpoch(transaction.producerEpoch())
                    .setTimeoutMs(transaction.timeoutMs());
            transaction.startMs().ifPresent(body::setStartMs);
            transaction.partitions().forEach(partition -> body.addPartitions(toWire(partition)));
            return wire.setTransactionState(body).build();
        }
        if (value instanceof StateValue.TopologyValue topology) {
            ControlProto.TopologyValue.Builder body = ControlProto.TopologyValue.newBuilder().addAllBrokers(topology.brokers());
            for (StateValue.TopicTopology topic : topology.topics()) {
                ControlProto.TopicTopologyEntry.Builder entry = ControlProto.TopicTopologyEntry.newBuilder()
                        .setTopic(topic.topic())
                        .setExists(topic.exists())
                        .setTopicId(topic.topicId())
                        .setReplicationFactor(topic.replicationFactor());
                for (StateValue.PartitionLeader partition : topic.partitions()) {
                    ControlProto.PartitionLeaderEntry.Builder leader = ControlProto.PartitionLeaderEntry.newBuilder()
                            .setPartition(partition.partition())
                            .setLeader(partition.leader());
                    partition.leaderEpoch().ifPresent(leader::setLeaderEpoch);
                    entry.addPartitions(leader);
                }
                body.addTopics(entry);
            }
            for (StateValue.GroupCoordinator coordinator : topology.coordinators()) {
                body.addCoordinators(ControlProto.GroupCoordinatorEntry.newBuilder()
                        .setGroup(coordinator.group())
                        .setCoordinator(coordinator.coordinator()));
            }
            for (var c : topology.transactionCoordinators()) body.addTransactionCoordinators(ControlProto.TransactionCoordinatorEntry.newBuilder().setTransactionalId(c.transactionalId()).setCoordinator(c.coordinator()));
            for(var c:topology.shareCoordinators().stream().sorted(java.util.Comparator.comparing(StateValue.ShareCoordinator::key)).toList())body.addShareCoordinators(ControlProto.ShareCoordinatorEntry.newBuilder().setKey(shareKey(c.key())).setTopicId(c.topicId()).setCoordinator(c.coordinator()));
            return wire.setTopology(body).build();
        }
        if (value instanceof StateValue.GroupStateValue group) {
            ControlProto.GroupStateValue.Builder body = ControlProto.GroupStateValue.newBuilder()
                    .setGroup(group.group())
                    .setExists(group.exists())
                    .setState(group.state())
                    .setEpoch(group.epoch());
            for (StateValue.GroupMemberState member : group.members()) {
                ControlProto.GroupMemberEntry.Builder entry =
                        ControlProto.GroupMemberEntry.newBuilder().setMemberId(member.memberId());
                member.instanceId().ifPresent(entry::setInstanceId);
                member.assignment().forEach((topic, partitions) -> {
                    ControlProto.GroupAssignedTopic.Builder assigned =
                            ControlProto.GroupAssignedTopic.newBuilder().setTopic(topic);
                    partitions.stream().sorted().forEach(assigned::addPartitions);
                    entry.addAssignment(assigned);
                });
                body.addMembers(entry);
            }
            group.protocol().ifPresent(body::setProtocol);
            return wire.setGroupState(body).build();
        }
        if (value instanceof StateValue.LogValue log) {
            ControlProto.LogValue.Builder body = ControlProto.LogValue.newBuilder()
                    .setLogStart(log.logStart())
                    .setEnd(log.end())
                    .setComplete(log.complete());
            for (StateValue.LogRecord record : log.records()) {
                ControlProto.LogRecord.Builder entry = ControlProto.LogRecord.newBuilder().setOffset(record.offset());
                byte[] key = record.key();
                byte[] recordValue = record.value();
                if (key != null) {
                    entry.setKey(com.google.protobuf.ByteString.copyFrom(key));
                }
                if (recordValue != null) {
                    entry.setValue(com.google.protobuf.ByteString.copyFrom(recordValue));
                }
                body.addRecords(entry);
            }
            return wire.setLog(body).build();
        }
        throw new IllegalStateException("no wire mapping for state value " + value.getClass().getName());
    }

    public static StateSnapshot fromWire(ControlProto.StateSnapshot snapshot) {
        return checked("state snapshot", () -> {
            if (!snapshot.hasQuery()) {
                throw new IllegalArgumentException("a snapshot names the query it answers");
            }
            StateAnswer answer;
            switch (snapshot.getAnswerCase()) {
                case PRESENT:
                    answer = new StateAnswer.Present(fromWire(snapshot.getPresent()));
                    break;
                case UNSUPPORTED:
                    answer = new StateAnswer.Unsupported(snapshot.getUnsupported().getReason());
                    break;
                case UNAVAILABLE:
                    answer = new StateAnswer.Unavailable(snapshot.getUnavailable().getReason());
                    break;
                default:
                    throw new IllegalArgumentException("the snapshot has no answer or one this version does not know");
            }
            return new StateSnapshot(
                    fromWire(snapshot.getQuery()),
                    answer,
                    snapshot.hasFrontier() ? java.util.OptionalLong.of(snapshot.getFrontier()) : java.util.OptionalLong.empty(),
                    fromWire(snapshot.getGuarantee()),
                    snapshot.getProvenance());
        });
    }

    private static StateValue fromWire(ControlProto.StateValue value) {
        switch (value.getValueCase()) {
            case COMMITTED_OFFSETS: {
                Map<TopicPartition, Long> offsets = new java.util.LinkedHashMap<>();
                for (ControlProto.CommittedOffset entry : value.getCommittedOffsets().getOffsetsList()) {
                    if (offsets.put(fromWire(entry.getPartition()), entry.getOffset()) != null) {
                        throw new IllegalArgumentException("a partition is committed twice in one answer");
                    }
                }
                return new StateValue.CommittedOffsetsValue(offsets);
            }
            case PARTITION_OFFSETS: {
                Map<TopicPartition, StateValue.PartitionOffset> offsets = new java.util.LinkedHashMap<>();
                for (ControlProto.PartitionOffsetEntry entry : value.getPartitionOffsets().getOffsetsList()) {
                    StateValue.PartitionOffset offset = new StateValue.PartitionOffset(
                            entry.getLogStart(),
                            entry.getHighWatermark(),
                            entry.hasLastStableOffset()
                                    ? java.util.OptionalLong.of(entry.getLastStableOffset())
                                    : java.util.OptionalLong.empty());
                    if (offsets.put(fromWire(entry.getPartition()), offset) != null) {
                        throw new IllegalArgumentException("a partition is reported twice in one answer");
                    }
                }
                return new StateValue.PartitionOffsetsValue(offsets);
            }
            case TRANSACTION_STATE: {
                ControlProto.TransactionStateValue transaction = value.getTransactionState();
                List<TopicPartition> partitions = new java.util.ArrayList<>();
                for (ControlProto.PartitionRef partition : transaction.getPartitionsList()) {
                    TopicPartition added = fromWire(partition);
                    if (partitions.contains(added)) {
                        throw new IllegalArgumentException("a partition is added twice in one answer");
                    }
                    partitions.add(added);
                }
                return new StateValue.TransactionStateValue(
                        transaction.getTransactionalId(),
                        transaction.getExists(),
                        transaction.getState(),
                        transaction.getProducerId(),
                        transaction.getProducerEpoch(),
                        transaction.getTimeoutMs(),
                        transaction.hasStartMs() ? java.util.OptionalLong.of(transaction.getStartMs()) : java.util.OptionalLong.empty(),
                        partitions);
            }
            case CONNECTION_STATS: {
                Map<Integer, StateValue.ConnectionCounts> brokers = new java.util.LinkedHashMap<>();
                for (ControlProto.ConnectionStatsValue.Broker entry : value.getConnectionStats().getBrokersList()) {
                    if (brokers.put(entry.getBrokerId(),
                            new StateValue.ConnectionCounts(entry.getAccepted(), entry.getRejected(), entry.getOpen(),
                                    entry.hasTlsHandshakesCompleted() ? java.util.OptionalLong.of(entry.getTlsHandshakesCompleted()) : java.util.OptionalLong.empty(),
                                    entry.hasTlsHandshakesFailed() ? java.util.OptionalLong.of(entry.getTlsHandshakesFailed()) : java.util.OptionalLong.empty())) != null) {
                        throw new IllegalArgumentException("a broker is reported twice in one answer");
                    }
                }
                return new StateValue.ConnectionStatsValue(brokers);
            }
            case TOPOLOGY: {
                ControlProto.TopologyValue topology = value.getTopology();
                List<StateValue.TopicTopology> topics = new java.util.ArrayList<>();
                java.util.Set<String> seenTopics = new java.util.HashSet<>();
                for (ControlProto.TopicTopologyEntry entry : topology.getTopicsList()) {
                    if (!seenTopics.add(entry.getTopic())) {
                        throw new IllegalArgumentException("a topic is reported twice in one answer");
                    }
                    List<StateValue.PartitionLeader> partitions = new java.util.ArrayList<>();
                    java.util.Set<Integer> seenPartitions = new java.util.HashSet<>();
                    for (ControlProto.PartitionLeaderEntry leader : entry.getPartitionsList()) {
                        if (!seenPartitions.add(leader.getPartition())) {
                            throw new IllegalArgumentException("a partition is reported twice in one answer");
                        }
                        partitions.add(new StateValue.PartitionLeader(
                                leader.getPartition(),
                                leader.getLeader(),
                                leader.hasLeaderEpoch() ? java.util.OptionalInt.of(leader.getLeaderEpoch()) : java.util.OptionalInt.empty()));
                    }
                    topics.add(new StateValue.TopicTopology(
                            entry.getTopic(), entry.getExists(), entry.getTopicId(), entry.getReplicationFactor(), partitions));
                }
                List<StateValue.GroupCoordinator> coordinators = new java.util.ArrayList<>();
                java.util.Set<String> seenGroups = new java.util.HashSet<>();
                for (ControlProto.GroupCoordinatorEntry entry : topology.getCoordinatorsList()) {
                    if (!seenGroups.add(entry.getGroup())) {
                        throw new IllegalArgumentException("a group is reported twice in one answer");
                    }
                    coordinators.add(new StateValue.GroupCoordinator(entry.getGroup(), entry.getCoordinator()));
                }
                return new StateValue.TopologyValue(topology.getBrokersList(), topics, coordinators,
                        topology.getTransactionCoordinatorsList().stream().map(c->new StateValue.TransactionCoordinator(c.getTransactionalId(),c.getCoordinator())).toList(),
                        topology.getShareCoordinatorsList().stream().map(c->{if(!c.hasKey()||!c.hasCoordinator())throw new IllegalArgumentException("missing share placement");return new StateValue.ShareCoordinator(shareKey(c.getKey()),c.getTopicId(),c.getCoordinator());}).toList());
            }
            case GROUP_STATE: {
                ControlProto.GroupStateValue group = value.getGroupState();
                List<StateValue.GroupMemberState> members = new java.util.ArrayList<>();
                java.util.Set<String> seen = new java.util.HashSet<>();
                for (ControlProto.GroupMemberEntry entry : group.getMembersList()) {
                    if (!seen.add(entry.getMemberId())) {
                        throw new IllegalArgumentException("a member is reported twice in one answer");
                    }
                    Map<String, java.util.Set<Integer>> assignment = new java.util.LinkedHashMap<>();
                    for (ControlProto.GroupAssignedTopic topic : entry.getAssignmentList()) {
                        java.util.Set<Integer> partitions = new java.util.HashSet<>(topic.getPartitionsList());
                        if (partitions.size() != topic.getPartitionsCount()
                                || assignment.put(topic.getTopic(), partitions) != null) {
                            throw new IllegalArgumentException("a partition or topic is assigned twice to one member");
                        }
                    }
                    members.add(new StateValue.GroupMemberState(
                            entry.getMemberId(),
                            entry.hasInstanceId() ? java.util.Optional.of(entry.getInstanceId()) : java.util.Optional.empty(),
                            assignment));
                }
                return new StateValue.GroupStateValue(
                        group.getGroup(), group.getExists(), group.getState(), group.getEpoch(), members,
                        group.hasProtocol() ? java.util.Optional.of(group.getProtocol()) : java.util.Optional.empty());
            }
            case LOG: {
                ControlProto.LogValue log = value.getLog();
                List<StateValue.LogRecord> records = new java.util.ArrayList<>();
                for (ControlProto.LogRecord record : log.getRecordsList()) {
                    records.add(new StateValue.LogRecord(
                            record.getOffset(),
                            record.hasKey() ? record.getKey().toByteArray() : null,
                            record.hasValue() ? record.getValue().toByteArray() : null));
                }
                return new StateValue.LogValue(log.getLogStart(), log.getEnd(), records, log.getComplete());
            }
            default:
                throw new IllegalArgumentException("the state value has no body or one this version does not know");
        }
    }

    /** An arming generation as the wire states it: not set is not reported, never a default (0 is refused by the event). */
    private static java.util.OptionalLong arming(boolean present, long value) {
        return present ? java.util.OptionalLong.of(value) : java.util.OptionalLong.empty();
    }
    private static ControlProto.ShareCoordinatorKey shareKey(studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey key){return ControlProto.ShareCoordinatorKey.newBuilder().setGroup(key.group()).setTopic(key.topic()).setPartition(key.partition()).build();}
    private static studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey shareKey(ControlProto.ShareCoordinatorKey key){return new studio.goodlabs.kafka.kestrel.domain.kafka.ShareCoordinatorKey(key.getGroup(),key.getTopic(),key.getPartition());}

    /** Absent stays absent: an unset or unrecognised mechanism is never reported as one, and never derived from the action. */
    private static java.util.Optional<ScenarioEvent.FaultApplied.Mechanism> faultMechanism(ControlProto.ScenarioEvent.FaultApplied e) {
        if (!e.hasMechanism()) return java.util.Optional.empty();
        switch (e.getMechanism()) {
            case FAULT_MECHANISM_RESPONSE_INJECTION: return java.util.Optional.of(ScenarioEvent.FaultApplied.Mechanism.RESPONSE_INJECTION);
            case FAULT_MECHANISM_TRANSPORT_INTERFERENCE: return java.util.Optional.of(ScenarioEvent.FaultApplied.Mechanism.TRANSPORT_INTERFERENCE);
            case FAULT_MECHANISM_REQUEST_SCHEDULING: return java.util.Optional.of(ScenarioEvent.FaultApplied.Mechanism.REQUEST_SCHEDULING);
            case FAULT_MECHANISM_BROKER_STATE_MUTATION: return java.util.Optional.of(ScenarioEvent.FaultApplied.Mechanism.BROKER_STATE_MUTATION);
            default: return java.util.Optional.empty();
        }
    }

    private static java.util.Optional<ScenarioEvent.FaultApplied.ErrorOrigin> faultErrorOrigin(ControlProto.ScenarioEvent.FaultApplied e) {
        if (!e.hasErrorOrigin()) return java.util.Optional.empty();
        switch (e.getErrorOrigin()) {
            case FAULT_ERROR_ORIGIN_SYNTHETIC: return java.util.Optional.of(ScenarioEvent.FaultApplied.ErrorOrigin.SYNTHETIC);
            case FAULT_ERROR_ORIGIN_BROKER: return java.util.Optional.of(ScenarioEvent.FaultApplied.ErrorOrigin.BROKER);
            default: return java.util.Optional.empty();
        }
    }
}
