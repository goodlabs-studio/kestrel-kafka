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
    private static final String VERSION = "create/v2";

    private Fingerprint() {}

    static String ofCreate(RemoteProto.CreateSessionRequest request) {
        StringBuilder canonical = new StringBuilder(VERSION).append('\n');
        field(canonical, "backend", request.getBackend());
        field(canonical, "options", sorted(request.getBackendOptionsMap()));
        RemoteProto.ClusterSpec spec = request.getSpecification();
        field(canonical, "brokers", Integer.toString(spec.getBrokers()));
        List<String> topics = new ArrayList<>();
        for (RemoteProto.TopicSpec topic : spec.getTopicsList()) {
            topics.add(framed(topic.getName()) + topic.getPartitions() + sorted(topic.getConfigsMap()));
        }
        topics.sort(null);
        field(canonical, "topics", framedAll(topics));
        field(canonical, "release", spec.getKafkaRelease().getMajor() + "." + spec.getKafkaRelease().getMinor());
        field(canonical, "settings", sorted(spec.getBrokerSettingsMap()));
        // An absent endpoints message and an empty one are the same default.
        RemoteProto.EndpointSpec endpoints = spec.getEndpoints();
        String bind = endpoints.getBindHost();
        field(canonical, "endpoints", framed(bind) + framed(endpoints.getAdvertisedHost().isEmpty() ? bind : endpoints.getAdvertisedHost())
                + endpoints.getBasePort());
        RemoteProto.TopicAutoCreation auto = spec.getTopicAutoCreation();
        field(canonical, "auto", auto.getEnabled() ? "on#" + auto.getPartitions() : "off");
        field(canonical, "capabilities", framedAll(new TreeSet<>(request.getDeclaredCapabilityIdsList())));
        field(canonical, "session-verifier", verifier(request.getSessionCredentialVerifier()));
        field(canonical, "recovery-verifier", request.hasRecoveryVerifier() ? verifier(request.getRecoveryVerifier()) : "none");
        return sha256(canonical.toString());
    }

    /**
     * The identity of an arm: the session and the whole rule. A rule is compared by what it means (a selector that does not
     * name a topic is the same as an absent topic), never by bytes.
     */
    static String ofArm(String sessionId, RemoteProto.FaultRuleSpec rule) {
        StringBuilder canonical = new StringBuilder("arm/v1\n");
        field(canonical, "session", sessionId);
        field(canonical, "rule", rule.getRuleId());
        RemoteProto.FaultSelector selector = rule.getSelector();
        field(canonical, "api", selector.hasApiKey() ? Integer.toString(selector.getApiKey()) : "unset");
        field(canonical, "topic", selector.hasTopic() ? framed(selector.getTopic()) : "unset");
        field(canonical, "partition", selector.hasPartition() ? Integer.toString(selector.getPartition()) : "unset");
        field(canonical, "occurrence", Integer.toString(selector.getOccurrence()));
        field(canonical, "scope", Integer.toString(selector.getScopeValue()));
        field(canonical, "phase", Integer.toString(rule.getPhaseValue()));
        RemoteProto.FaultAction action = rule.getAction();
        String kind;
        switch (action.getKindCase()) {
            case RETURN_ERROR:
                kind = "return-error:" + (action.getReturnError().hasErrorCode() ? Integer.toString(action.getReturnError().getErrorCode()) : "unset");
                break;
            case DISCONNECT_CONNECTION:
                kind = "disconnect-connection";
                break;
            case OBSERVE:
                kind = "observe";
                break;
            case HOLD_REQUEST:
                kind = "hold-request";
                break;
            case WITHHOLD_RESPONSE:
                kind = "withhold-response";
                break;
            default:
                kind = "unset";
                break;
        }
        field(canonical, "action", kind);
        return sha256(canonical.toString());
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
