// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.TestAbortedException;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterMutationPort;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.PreflightResult;
import studio.goodlabs.kafka.kestrel.domain.capability.BackendCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslUser;

/**
 * Proves the credential rotation contract is not vacuous: a simulated cluster that departs from it in exactly one way fails at
 * least one contract test, and the flawless one fails none. The simulation keeps a credential store per session and applies a
 * change to it the way the sidecar does through the cluster's own store.
 */
class ScramRotationContractBitesTest {

    enum Flaw {
        NONE,
        IGNORES_THE_CHANGE,
        KEEPS_THE_OLD_PASSWORD,
        DROPS_EXISTING_CONNECTIONS,
        CREATES_THE_PRINCIPAL,
        CREATES_THE_MECHANISM,
        CHANGES_EVERY_USER,
        TRUSTS_ANY_CLIENT,
        LEAKS_THE_PASSWORD,
        OUTLIVES_THE_SESSION,
        A_REFUSAL_CLEARS_THE_CREDENTIAL,
        ADDS_A_PRINCIPAL_FOR_THE_CHANGE
    }

    private static final Set<CapabilityId> ADVERTISED = new HashSet<>();

    static {
        ADVERTISED.addAll(ObservingBackend.ALL_CAPABILITIES);
        ADVERTISED.add(ScramRotationContract.CHANGE_SCRAM_CREDENTIAL);
        ADVERTISED.add(SaslMechanism.SCRAM_SHA_256.capability());
        ADVERTISED.add(SaslMechanism.SCRAM_SHA_512.capability());
    }

    /** The credentials of one session: {@code mechanism|user} to password, and whether connections made so far are alive. */
    private static final class Store {
        final Map<String, String> passwords = new ConcurrentHashMap<>();
        volatile int epoch;
        volatile boolean closed;

        static String key(SaslMechanism mechanism, String user) {
            return mechanism + "|" + user;
        }
    }

    private static ScramRotationContract contractFor(Flaw flaw, boolean advertised) {
        Set<CapabilityId> ids = new HashSet<>(advertised ? ADVERTISED : ObservingBackend.ALL_CAPABILITIES);
        ObservingBackend inner = new ObservingBackend(ids, 128, ObservingBackend.Flaw.NONE);
        Map<String, Store> stores = new ConcurrentHashMap<>();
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
                Store store = new Store();
                for (SaslUser user : spec.security().sasl().orElseThrow().users()) {
                    store.passwords.put(Store.key(user.mechanism(), user.name()), user.password());
                }
                stores.put(session.id().value(), store);
                return (ClusterSession) Proxy.newProxyInstance(
                        ClusterSession.class.getClassLoader(), new Class<?>[] {ClusterSession.class}, (proxy, method, args) -> {
                            try {
                                if (method.getName().equals("mutations") && method.getParameterCount() == 0) {
                                    ClusterMutationPort delegate = session.mutations();
                                    return (ClusterMutationPort) mutation -> {
                                        if (mutation instanceof ClusterMutation.ChangeScramCredential change) {
                                            apply(flaw, store, change);
                                        } else {
                                            delegate.execute(mutation);
                                        }
                                    };
                                }
                                if (method.getName().equals("close") && method.getParameterCount() == 0) {
                                    store.closed = true;
                                }
                                return method.invoke(session, args);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        });
            }
        };
        return new ScramRotationContract() {
            @Override
            public ClusterBackend createBackend() {
                return backend;
            }

            @Override
            public Optional<ObservationTraffic> observationTraffic() {
                return Optional.of(inner.traffic());
            }

            @Override
            public java.time.Duration observationTimeout() {
                return java.time.Duration.ofMillis(400);
            }

            @Override
            public Optional<ScramTraffic> scramTraffic() {
                return Optional.of(new Traffic(flaw, stores));
            }
        };
    }

    /** What a cluster does with a credential change, with one deliberate departure. */
    private static void apply(Flaw flaw, Store store, ClusterMutation.ChangeScramCredential change) {
        if (store.closed && flaw != Flaw.OUTLIVES_THE_SESSION) {
            throw new BackendError.Closed("the session is closed");
        }
        String key = Store.key(change.mechanism(), change.user());
        boolean known = store.passwords.containsKey(key);
        if (!known && flaw == Flaw.CREATES_THE_PRINCIPAL) {
            store.passwords.put(key, change.password());
            return;
        }
        if (!known && flaw == Flaw.CREATES_THE_MECHANISM && store.passwords.keySet().stream().anyMatch(k -> k.endsWith("|" + change.user()))) {
            store.passwords.put(key, change.password());
            return;
        }
        if (!known) {
            if (flaw == Flaw.A_REFUSAL_CLEARS_THE_CREDENTIAL) {
                store.passwords.keySet().removeIf(k -> k.endsWith("|" + ScramRotationContract.USER));
            }
            String text = flaw == Flaw.LEAKS_THE_PASSWORD
                    ? "no credential for " + change.user() + " (password " + change.password() + ")"
                    : "no credential for " + change.user();
            throw new BackendError.NotFound(text);
        }
        switch (flaw) {
            case IGNORES_THE_CHANGE -> { }
            case KEEPS_THE_OLD_PASSWORD -> store.passwords.put(Store.key(change.mechanism(), change.user()) + "#old",
                    store.passwords.get(key));
            case CHANGES_EVERY_USER -> store.passwords.replaceAll((k, v) -> k.startsWith(change.mechanism() + "|") ? change.password() : v);
            default -> { }
        }
        if (flaw != Flaw.IGNORES_THE_CHANGE && flaw != Flaw.CHANGES_EVERY_USER) {
            store.passwords.put(key, change.password());
        }
        if (flaw == Flaw.ADDS_A_PRINCIPAL_FOR_THE_CHANGE) {
            // the hidden superuser the owner rejected: the administration leaves a principal behind
            store.passwords.put(Store.key(change.mechanism(), "kestrel-admin"), "internal");
        }
        if (flaw == Flaw.DROPS_EXISTING_CONNECTIONS) {
            store.epoch++;
        }
    }

    private record Traffic(Flaw flaw, Map<String, Store> stores) implements ScramRotationContract.ScramTraffic {

        private Store store(ClusterSession session) {
            return stores.get(session.id().value());
        }

        @Override
        public boolean authenticates(ClusterSession session, SaslMechanism mechanism, String user, String password) {
            Map<String, String> passwords = store(session).passwords;
            String key = Store.key(mechanism, user);
            return password.equals(passwords.get(key))
                    || (flaw == Flaw.KEEPS_THE_OLD_PASSWORD && password.equals(passwords.get(key + "#old")));
        }

        @Override
        public ScramRotationContract.AuthenticatedConnection connect(
                ClusterSession session, SaslMechanism mechanism, String user, String password) {
            Store store = store(session);
            int epoch = store.epoch;
            return new ScramRotationContract.AuthenticatedConnection() {
                @Override
                public boolean serves() {
                    return store.epoch == epoch;
                }

                @Override
                public void close() { }
            };
        }

        @Override
        public Set<String> principals(ClusterSession session, SaslMechanism mechanism) {
            Set<String> users = new TreeSet<>();
            store(session).passwords.keySet().stream().filter(k -> !k.endsWith("#old")).forEach(k -> users.add(k.substring(k.indexOf('|') + 1)));
            return users;
        }

        @Override
        public boolean aClientChangedACredential(ClusterSession session, SaslMechanism mechanism, String user, String password) {
            if (flaw == Flaw.TRUSTS_ANY_CLIENT) {
                store(session).passwords.put(Store.key(mechanism, user), password);
                return true;
            }
            return false;
        }
    }

    private static List<String> failures(Flaw flaw, boolean advertised) throws IllegalAccessException {
        ScramRotationContract contract = contractFor(flaw, advertised);
        List<String> failed = new ArrayList<>();
        for (Method method : ScramRotationContract.class.getDeclaredMethods()) {
            if (!method.isAnnotationPresent(Test.class)) {
                continue;
            }
            try {
                method.invoke(contract);
            } catch (InvocationTargetException e) {
                if (!(e.getCause() instanceof TestAbortedException)) {
                    failed.add(method.getName());
                }
            }
        }
        return failed;
    }

    @Test
    void aFlawlessClusterFailsNoContractTest() throws Exception {
        assertThat(failures(Flaw.NONE, true)).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = Flaw.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    void everyDeliberateDepartureIsCaught(Flaw flaw) throws Exception {
        assertThat(failures(flaw, true)).as("a cluster that %s must fail the contract", flaw).isNotEmpty();
    }

    @Test
    void aBackendThatAdvertisesNoCredentialChangeIsAskedForNothing() throws Exception {
        assertThat(failures(Flaw.NONE, false)).isEmpty();
    }
}
