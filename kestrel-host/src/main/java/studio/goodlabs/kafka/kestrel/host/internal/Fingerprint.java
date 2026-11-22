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
        clusterSpec(canonical, request.getSpecification());
        field(canonical, "capabilities", framedAll(new TreeSet<>(request.getDeclaredCapabilityIdsList())));
        field(canonical, "session-verifier", verifier(request.getSessionCredentialVerifier()));
        field(canonical, "recovery-verifier", request.hasRecoveryVerifier() ? verifier(request.getRecoveryVerifier()) : "none");
        return sha256(canonical.toString());
    }

    /** The canonical form of a cluster specification, shared by a session's creation and a scenario definition. */
    private static void clusterSpec(StringBuilder canonical, RemoteProto.ClusterSpec spec) {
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
        field(canonical, "scope", Integer.toString(selector.getScopeValue()));
    }

    private static String actionKind(RemoteProto.FaultAction action) {
        switch (action.getKindCase()) {
            case RETURN_ERROR:
                return "return-error:" + (action.getReturnError().hasErrorCode() ? Integer.toString(action.getReturnError().getErrorCode()) : "unset");
            case DISCONNECT_CONNECTION:
                return "disconnect-connection";
            case OBSERVE:
                return "observe";
            case HOLD_REQUEST:
                return "hold-request:" + (action.getHoldRequest().hasReleaseAfterMillis()
                        ? Integer.toUnsignedString(action.getHoldRequest().getReleaseAfterMillis()) : "signal");
            case WITHHOLD_RESPONSE:
                return "withhold-response:" + (action.getWithholdResponse().hasReleaseAfterMillis()
                        ? Integer.toUnsignedString(action.getWithholdResponse().getReleaseAfterMillis()) : "signal");
            case RESET_CONNECTION:
                return "reset-connection";
            default:
                return "unset";
        }
    }

    /**
     * The identity of a scenario definition (D9, Proposed): every field that decides what the run does, in a fixed order, with
     * maps sorted, the order of steps and assertions kept (it is meaning), a topic list sorted like a session's, and nothing
     * that is not part of the definition. Never the serialised bytes, which differ across languages and library versions
     * and carry unknown fields. Versioned, so two versions never compare equal by accident.
     */
    static String ofRun(RemoteProto.ScenarioDefinition definition) {
        StringBuilder canonical = new StringBuilder("run/v3\n");
        field(canonical, "schema", Integer.toString(definition.getSchemaVersion()));
        field(canonical, "name", definition.getName());
        field(canonical, "backend", definition.getBackend());
        field(canonical, "options", sorted(definition.getBackendOptionsMap()));
        clusterSpec(canonical, definition.getCluster());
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
                case NO_LOSS:
                    assertions.add("no-loss:" + framed(assertion.getNoLoss().toString()));
                    break;
                case NO_UNJUSTIFIED_DUPLICATES:
                    assertions.add("no-unjustified-duplicates:" + framed(assertion.getNoUnjustifiedDuplicates().toString()));
                    break;
                case FAULT_EFFECTIVENESS:
                    assertions.add("fault-effectiveness:" + framed(assertion.getFaultEffectiveness().toString()));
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
        return sha256(canonical.toString());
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
            case WAIT_FOR:
                one.append("wait-for\n");
                selector(one, step.getWaitFor().getSelector());
                break;
            case ARM:
                RemoteProto.FaultRuleSpec rule = step.getArm().getRule();
                one.append("arm\n");
                field(one, "rule", rule.getRuleId());
                selector(one, rule.getSelector());
                field(one, "phase", Integer.toString(rule.getPhaseValue()));
                field(one, "action", actionKind(rule.getAction()));
                break;
            case RELEASE_HOLD:
                one.append("release-hold\n");
                field(one, "rule", step.getReleaseHold().getRuleId());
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
