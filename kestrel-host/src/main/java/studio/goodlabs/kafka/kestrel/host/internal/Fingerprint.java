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
import static studio.goodlabs.kafka.kestrel.definition.internal.CanonicalForm.*;
import studio.goodlabs.kafka.kestrel.definition.internal.CanonicalForm;
import studio.goodlabs.kafka.kestrel.definition.internal.DefinitionDigests;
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

    private Fingerprint() {}

    /** The semantic identity of a cluster mutation (see {@link CanonicalForm#ofMutation}). */
    static String ofMutation(String sessionId, studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation mutation) {
        return CanonicalForm.ofMutation(sessionId, mutation);
    }

    /**
     * The identity of a scenario definition (D9): see {@link DefinitionDigests#ofDefinition}. The algorithm is shared with the Java
     * engine, so a definition has one digest wherever it is computed.
     */
    static String ofDefinition(RemoteProto.ScenarioDefinition definition) {
        return DefinitionDigests.ofDefinition(definition);
    }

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



    /** The canonical form of a session's cluster specification: the logical cluster, its endpoints and its security. */
    private static void clusterSpec(StringBuilder canonical, RemoteProto.ClusterSpec spec) {
        CanonicalForm.clusterSpec(canonical, spec, out -> endpoints(out, spec.getEndpoints()),
                out -> field(out, "security", security(spec.getSecurity())));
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


    static String ofDisarmConnection(String sessionId, String ruleId) {
        return sha256("disarm-connection/v1\n" + framed(sessionId) + framed(ruleId));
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




    /**
     * The identity of CREATING a run (#205): the portable definition and the execution target together, its own versioned domain
     * (never the old {@code run/v3}, which folded a backend into the definition). It is what an idempotency key is compared
     * with; the definition digest of the run's provenance is {@link #ofDefinition}, which no target influences. A write-only
     * value of the target (a private key, a password) is kept only as the keyed digest.
     */
    static String ofRunCreation(RemoteProto.ScenarioDefinition definition, RemoteProto.ExecutionTarget target) {
        StringBuilder canonical = new StringBuilder("run-creation/v1\n");
        field(canonical, "definition", framed(DefinitionDigests.body(definition)));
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

    /**
     * The identity of what a consumer declared it can perform (a host-driven binding): the operations and barriers and runtime profiles as
     * sets, the intervention choices in the order the definition declares them, the client profile and the self-reported name and version.
     * It is the digest the consumer attaches with and the one the run reports in its provenance.
     */
    static String ofBindingDeclaration(RemoteProto.BindingDeclaration declaration) {
        var canonical = new StringBuilder("binding-declaration/v1\n");
        field(canonical, "operations", framedAll(new java.util.TreeSet<>(declaration.getOperationsList())));
        var choices = new java.util.ArrayList<String>();
        for (var choice : declaration.getInterventionsList()) choices.add(framed(choice.getCheckpoint()) + framed(choice.getMode().name()) + framed(choice.getActionId()));
        field(canonical, "interventions", framedAll(choices));
        field(canonical, "barriers", framedAll(new java.util.TreeSet<>(declaration.getBarriersList())));
        field(canonical, "profiles", framedAll(new java.util.TreeSet<>(declaration.getExternalRuntimeProfilesList())));
        var profile = declaration.getClientProfile();
        field(canonical, "client", framed(profile.getLibrary()) + framedAll(new java.util.TreeSet<>(profile.getModesList())));
        field(canonical, "implementation", framed(declaration.getImplementationName()) + framed(declaration.getImplementationVersion()));
        return sha256(canonical.toString());
    }

    static String ofActorBinding(RemoteProto.ActorBinding binding) {
        // No maps, secrets or unknown fields; order is validated against the definition.
        return sha256("actor-binding/v1\n" + java.util.Base64.getEncoder().encodeToString(binding.toByteArray()));
    }










    static String ofDisarm(String sessionId, String ruleId) {
        return sha256("disarm/v1\n" + framed(sessionId) + framed(ruleId));
    }

    static String ofRelease(String sessionId, String ruleId) {
        return sha256("release-hold/v1\n" + framed(sessionId) + framed(ruleId));
    }

    /** Request rules only keeps the identity the call had before it had a scope, so a retry across the upgrade is the same request. */
    static String ofDisarmAll(String sessionId, studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle.Scope scope) {
        if (scope == studio.goodlabs.kafka.kestrel.application.port.in.FaultLifecycle.Scope.REQUEST_RULES) {
            return sha256("disarm-all/v1\n" + framed(sessionId));
        }
        return sha256("disarm-all/v2\n" + framed(sessionId) + framed(scope.name()));
    }

    private static String verifier(RemoteProto.CredentialVerifier verifier) {
        return verifier.getAlgorithm() + ":" + HexFormat.of().formatHex(verifier.getDigest().toByteArray());
    }





}
