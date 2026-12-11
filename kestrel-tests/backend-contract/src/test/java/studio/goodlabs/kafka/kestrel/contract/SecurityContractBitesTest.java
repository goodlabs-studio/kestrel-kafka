// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslSettings;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslUser;

/**
 * Proves the security contract is not vacuous (D6-09 to D6-12): a simulated backend and client that depart from it in
 * exactly one way fail at least one contract test, and the flawless one fails none. The simulation applies what a
 * broker does with the configured users and entries over the observing double, so the departures are about the
 * backend (letting a wrong password in, ignoring an entry), not about the real client.
 */
class SecurityContractBitesTest {

    enum Flaw {
        NONE,
        ACCEPTS_WRONG_CREDENTIALS,
        ACCEPTS_UNSUPPORTED_MECHANISM,
        SERVES_ANONYMOUS,
        IGNORES_TOPIC_ENTRIES,
        IGNORES_DENY,
        SUPERUSER_IS_CHECKED,
        IGNORES_GROUP_ENTRIES,
        IGNORES_TRANSACTIONAL_ID_ENTRIES,
        IGNORES_CLUSTER_ENTRIES,
        WRONG_ERROR_FOR_TOPIC
    }

    private static final Set<CapabilityId> SECURITY = new HashSet<>(List.of(
            SaslMechanism.PLAIN.capability(),
            SaslMechanism.SCRAM_SHA_256.capability(),
            SaslMechanism.SCRAM_SHA_512.capability(),
            CoreCapabilities.CLUSTER_AUTHORISATION));

    private static SecurityContract contractFor(Flaw flaw, boolean advertised) {
        Set<CapabilityId> ids = new HashSet<>(ObservingBackend.ALL_CAPABILITIES);
        if (advertised) {
            ids.addAll(SECURITY);
        }
        ObservingBackend inner = new ObservingBackend(ids, 128, ObservingBackend.Flaw.NONE);
        Map<String, ClusterSpecification> specs = new ConcurrentHashMap<>();
        ClusterBackend backend = new ClusterBackend() {
        /** A test double or stub states no implementation version: unknown, explicitly. */
        @Override public java.util.Optional<String> implementationVersion() { return java.util.Optional.empty(); }

            @Override
            public BackendCapabilities capabilities() {
                return inner.capabilities();
            }

            @Override
            public PreflightResult preflight(ClusterSpecification spec, Set<CapabilityRequirement> required) {
                return inner.preflight(spec, required);
            }

            @Override
            public ClusterSession start(ClusterSpecification spec) {
                ClusterSession session = inner.start(spec);
                specs.put(session.id().value(), spec);
                return session;
            }
        };
        SecurityContract.SecurityClient client = new Simulation(flaw, inner, specs);
        return new SecurityContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<SecurityClient> securityClient() {
                return Optional.of(client);
            }

            @Override
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(inner.traffic());
            }

            @Override
            public java.time.Duration observationTimeout() {
                return java.time.Duration.ofMillis(400);
            }
        };
    }

    /** What a Kafka broker does with the users and entries of the specification, with one deliberate departure. */
    private record Simulation(Flaw flaw, ObservingBackend inner, Map<String, ClusterSpecification> specs)
            implements SecurityContract.SecurityClient {

        private SaslSettings sasl(ClusterSession session) {
            return specs.get(session.id().value()).security().sasl().orElseThrow();
        }

        /** The user the credentials authenticate, or the failure a broker gives. */
        private Object authenticated(ClusterSession session, SecurityContract.Credentials credentials) {
            SaslSettings sasl = sasl(session);
            if (credentials.mechanism().isEmpty()) {
                return flaw == Flaw.SERVES_ANONYMOUS
                        ? new SaslUser(SaslMechanism.PLAIN, "anonymous", "x").asSuperuser()
                        : SecurityContract.Outcome.failed("connection closed by the broker");
            }
            if (!sasl.mechanisms().contains(credentials.mechanism().get()) && flaw != Flaw.ACCEPTS_UNSUPPORTED_MECHANISM) {
                return SecurityContract.Outcome.error(SecurityContract.UNSUPPORTED_SASL_MECHANISM, "unsupported mechanism");
            }
            Optional<SaslUser> user = sasl.users().stream().filter(u -> u.name().equals(credentials.user())).findFirst();
            boolean known = user.isPresent() && user.get().password().equals(credentials.password());
            if (!known) {
                if (flaw == Flaw.ACCEPTS_WRONG_CREDENTIALS) {
                    return new SaslUser(SaslMechanism.PLAIN, "anyone", "x").asSuperuser();
                }
                return SecurityContract.Outcome.error(SecurityContract.SASL_AUTHENTICATION_FAILED, "authentication failed");
            }
            return user.get();
        }

        private boolean allowed(
                ClusterSession session, SaslUser user, AclEntry.Resource resource, String name, AclEntry.Operation op, Flaw ignoredBy) {
            if (flaw == ignoredBy) {
                return true;
            }
            if (!sasl(session).authorisation() || (user.superuser() && flaw != Flaw.SUPERUSER_IS_CHECKED)) {
                return true;
            }
            boolean allow = false;
            for (AclEntry e : user.acls()) {
                boolean matches = e.resource() == resource
                        && (e.name().equals(name) || e.name().equals("*"))
                        && (e.operation() == op || e.operation() == AclEntry.Operation.ALL
                                || (op == AclEntry.Operation.DESCRIBE && e.operation() == AclEntry.Operation.WRITE));
                if (!matches) {
                    continue;
                }
                if (!e.allow() && flaw != Flaw.IGNORES_DENY) {
                    return false;
                }
                allow |= e.allow();
            }
            return allow;
        }

        private SecurityContract.Outcome denied(int code, String what) {
            return SecurityContract.Outcome.error(
                    flaw == Flaw.WRONG_ERROR_FOR_TOPIC && code == SecurityContract.TOPIC_AUTHORIZATION_FAILED ? 3 : code, what);
        }

        @Override
        public SecurityContract.Outcome authenticate(ClusterSession session, SecurityContract.Credentials credentials) {
            Object who = authenticated(session, credentials);
            return who instanceof SecurityContract.Outcome outcome ? outcome : SecurityContract.Outcome.ok();
        }

        @Override
        public SecurityContract.Outcome produce(ClusterSession session, SecurityContract.Credentials credentials, String topic) {
            Object who = authenticated(session, credentials);
            if (who instanceof SecurityContract.Outcome outcome) {
                return outcome;
            }
            if (!allowed(session, (SaslUser) who, AclEntry.Resource.TOPIC, topic, AclEntry.Operation.WRITE, Flaw.IGNORES_TOPIC_ENTRIES)) {
                return denied(SecurityContract.TOPIC_AUTHORIZATION_FAILED, "topic denied");
            }
            inner.traffic().sendRequest(session);
            return SecurityContract.Outcome.ok();
        }

        @Override
        public SecurityContract.Outcome consume(
                ClusterSession session, SecurityContract.Credentials credentials, String topic, String group) {
            Object who = authenticated(session, credentials);
            if (who instanceof SecurityContract.Outcome outcome) {
                return outcome;
            }
            SaslUser user = (SaslUser) who;
            if (!allowed(session, user, AclEntry.Resource.TOPIC, topic, AclEntry.Operation.READ, Flaw.IGNORES_TOPIC_ENTRIES)) {
                return denied(SecurityContract.TOPIC_AUTHORIZATION_FAILED, "topic denied");
            }
            if (!allowed(session, user, AclEntry.Resource.GROUP, group, AclEntry.Operation.READ, Flaw.IGNORES_GROUP_ENTRIES)) {
                return denied(SecurityContract.GROUP_AUTHORIZATION_FAILED, "group denied");
            }
            return SecurityContract.Outcome.ok();
        }

        @Override
        public SecurityContract.Outcome produceTransactionally(
                ClusterSession session, SecurityContract.Credentials credentials, String topic, String transactionalId) {
            Object who = authenticated(session, credentials);
            if (who instanceof SecurityContract.Outcome outcome) {
                return outcome;
            }
            SaslUser user = (SaslUser) who;
            if (!allowed(session, user, AclEntry.Resource.TRANSACTIONAL_ID, transactionalId, AclEntry.Operation.WRITE,
                    Flaw.IGNORES_TRANSACTIONAL_ID_ENTRIES)) {
                return denied(SecurityContract.TRANSACTIONAL_ID_AUTHORIZATION_FAILED, "transactional id denied");
            }
            if (!allowed(session, user, AclEntry.Resource.TOPIC, topic, AclEntry.Operation.WRITE, Flaw.IGNORES_TOPIC_ENTRIES)) {
                return denied(SecurityContract.TOPIC_AUTHORIZATION_FAILED, "topic denied");
            }
            return SecurityContract.Outcome.ok();
        }

        @Override
        public SecurityContract.Outcome describeAcls(ClusterSession session, SecurityContract.Credentials credentials) {
            Object who = authenticated(session, credentials);
            if (who instanceof SecurityContract.Outcome outcome) {
                return outcome;
            }
            if (!allowed(session, (SaslUser) who, AclEntry.Resource.CLUSTER, "", AclEntry.Operation.DESCRIBE, Flaw.IGNORES_CLUSTER_ENTRIES)) {
                return denied(SecurityContract.CLUSTER_AUTHORIZATION_FAILED, "cluster denied");
            }
            return SecurityContract.Outcome.ok();
        }
    }

    private static List<String> failures(Flaw flaw, boolean advertised) throws IllegalAccessException {
        SecurityContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : SecurityContract.class.getDeclaredMethods()) {
            if (!method.isAnnotationPresent(Test.class)) {
                continue;
            }
            try {
                method.invoke(contract);
            } catch (InvocationTargetException e) {
                if (!(e.getCause() instanceof TestAbortedException)) {
                    failed.add(method.getName() + ": " + e.getCause().getMessage());
                }
            }
        }
        return failed;
    }

    @Test
    void aFlawlessSimulationFailsNoContractTest() throws Exception {
        assertThat(failures(Flaw.NONE, true)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = Flaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(Flaw flaw) throws Exception {
        assertThat(failures(flaw, true)).as("a backend that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoSecurityIsAskedForNothingButTheDerivation() throws Exception {
        assertThat(failures(Flaw.NONE, false)).isEmpty();
    }
}
