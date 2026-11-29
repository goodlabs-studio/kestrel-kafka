// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslSettings;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslUser;

/**
 * Required of a backend that advertises {@code cluster.mutation.change-scram-credential} (owner decision of 2026-11-24, backend-owned
 * security administration): the password of a SCRAM principal the cluster already has is replaced in the cluster's own credential
 * store, and nothing else about the cluster's security changes. The witnesses are an unmodified Kafka client and the cluster's own
 * report of its principals, never the mutation's return:
 *
 * <ul>
 *   <li><b>credential rotation</b>: the next authentication needs the new password and the old one no longer works;
 *   <li><b>existing sessions</b>: a connection authenticated before the change stays valid;
 *   <li><b>principal-set integrity</b>: the principals are the same afterwards, a user or a mechanism the cluster does not have
 *       is an error and never a created principal, and the other principals are untouched;
 *   <li><b>origin isolation</b>: a client that sends the same administration over the wire is not trusted, and the credential is
 *       unchanged;
 *   <li><b>confidentiality</b>: the password is in no event, error or text;
 *   <li><b>lifecycle</b>: the authority is the session's and ends with it.
 * </ul>
 */
public interface ScramRotationContract extends ObservationFixture {

    CapabilityId CHANGE_SCRAM_CREDENTIAL = new CapabilityId("cluster.mutation.change-scram-credential");

    String USER = "rotating-user";
    String OTHER_USER = "bystander";
    String OLD = "old-passw0rd-D6-13";
    String NEW = "new-passw0rd-D6-13";
    String BYSTANDER_PASSWORD = "bystander-passw0rd-D6-13";

    /** An unmodified Kafka client of a cluster that authenticates, and the cluster's own report of its principals. */
    interface ScramTraffic {
        /** Whether a new connection authenticates with these credentials. */
        boolean authenticates(ClusterSession session, SaslMechanism mechanism, String user, String password);

        /** A connection authenticated now, which the contract asks again after the change. */
        AuthenticatedConnection connect(ClusterSession session, SaslMechanism mechanism, String user, String password);

        /** The users the cluster holds a credential for, as the cluster reports them. */
        Set<String> principals(ClusterSession session, SaslMechanism mechanism);

        /** Whether a client of the cluster that is not the backend, sending credential administration over the wire, changed a credential. */
        boolean aClientChangedACredential(ClusterSession session, SaslMechanism mechanism, String user, String password);
    }

    /** A connection that was authenticated before the change. */
    interface AuthenticatedConnection extends AutoCloseable {
        /** Whether an ordinary request is still served on the connection. */
        boolean serves();

        @Override
        void close();
    }

    default Optional<ScramTraffic> scramTraffic() {
        return Optional.empty();
    }

    private ScramTraffic requireScramTraffic() {
        return scramTraffic().orElseThrow(() -> new AssertionError(
                "the backend advertises a credential change but its test class supplies no ScramTraffic to prove it"));
    }

    private void assumeAdvertised(SaslMechanism mechanism) {
        Assumptions.assumeTrue(createBackend().capabilities().supports(CHANGE_SCRAM_CREDENTIAL), "no credential change is advertised");
        Assumptions.assumeTrue(createBackend().capabilities().supports(mechanism.capability()), mechanism.capability() + " is not advertised");
    }

    private ClusterSpecification spec(SaslMechanism mechanism) {
        return sampleSpec().withSecurity(ClusterSecurity.withSasl(SaslSettings.of(
                new SaslUser(mechanism, USER, OLD), new SaslUser(mechanism, OTHER_USER, BYSTANDER_PASSWORD))));
    }

    private static ClusterMutation change(SaslMechanism mechanism, String user, String password) {
        return new ClusterMutation.ChangeScramCredential(mechanism, user, password);
    }

    @Test
    default void aChangedCredentialIsTheOneTheNextAuthenticationNeedsAndAnExistingConnectionStaysValid() {
        for (SaslMechanism mechanism : List.of(SaslMechanism.SCRAM_SHA_256, SaslMechanism.SCRAM_SHA_512)) {
            if (!createBackend().capabilities().supports(CHANGE_SCRAM_CREDENTIAL)
                    || !createBackend().capabilities().supports(mechanism.capability())) {
                continue;
            }
            ScramTraffic traffic = requireScramTraffic();
            try (ClusterSession session = createBackend().start(spec(mechanism))) {
                assertThat(traffic.authenticates(session, mechanism, USER, OLD)).as("the configured password authenticates").isTrue();
                Set<String> principals = traffic.principals(session, mechanism);
                try (AuthenticatedConnection existing = traffic.connect(session, mechanism, USER, OLD)) {
                    assertThat(existing.serves()).as("the connection is served before the change").isTrue();

                    session.mutations().execute(change(mechanism, USER, NEW));

                    assertThat(traffic.authenticates(session, mechanism, USER, NEW)).as("%s: the new password authenticates", mechanism).isTrue();
                    assertThat(traffic.authenticates(session, mechanism, USER, OLD)).as("%s: the old password no longer does", mechanism).isFalse();
                    assertThat(existing.serves()).as("%s: a connection authenticated before the change stays valid", mechanism).isTrue();
                }
                assertThat(traffic.authenticates(session, mechanism, OTHER_USER, BYSTANDER_PASSWORD))
                        .as("%s: another principal is untouched", mechanism).isTrue();
                assertThat(traffic.principals(session, mechanism)).as("%s: the principals are the same", mechanism).isEqualTo(principals);
            }
        }
    }

    @Test
    default void aChangeNeverCreatesAPrincipalAndAnErrorChangesNothing() {
        assumeAdvertised(SaslMechanism.SCRAM_SHA_256);
        ScramTraffic traffic = requireScramTraffic();
        try (ClusterSession session = createBackend().start(spec(SaslMechanism.SCRAM_SHA_256))) {
            Set<String> principals = traffic.principals(session, SaslMechanism.SCRAM_SHA_256);

            assertThatThrownBy(() -> session.mutations().execute(change(SaslMechanism.SCRAM_SHA_256, "nobody", NEW)))
                    .as("a user the cluster does not have").isInstanceOf(BackendError.class);
            assertThat(traffic.authenticates(session, SaslMechanism.SCRAM_SHA_256, "nobody", NEW))
                    .as("the refused change created no principal").isFalse();
            if (createBackend().capabilities().supports(SaslMechanism.SCRAM_SHA_512.capability())) {
                assertThatThrownBy(() -> session.mutations().execute(change(SaslMechanism.SCRAM_SHA_512, USER, NEW)))
                        .as("a mechanism the user does not have").isInstanceOf(BackendError.class);
                assertThat(traffic.authenticates(session, SaslMechanism.SCRAM_SHA_512, USER, NEW))
                        .as("the refused change gave the user no credential for another mechanism").isFalse();
            }

            assertThat(traffic.principals(session, SaslMechanism.SCRAM_SHA_256)).as("the principals are the same").isEqualTo(principals);
            assertThat(traffic.authenticates(session, SaslMechanism.SCRAM_SHA_256, USER, OLD))
                    .as("a refused change left the credential as it was").isTrue();
        }
        assertThatThrownBy(() -> change(SaslMechanism.PLAIN, USER, NEW)).as("PLAIN has no runtime change")
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    default void aClientCannotChangeACredentialByAskingForAnAdministrationOverTheWire() {
        assumeAdvertised(SaslMechanism.SCRAM_SHA_256);
        ScramTraffic traffic = requireScramTraffic();
        try (ClusterSession session = createBackend().start(spec(SaslMechanism.SCRAM_SHA_256))) {
            assertThat(traffic.aClientChangedACredential(session, SaslMechanism.SCRAM_SHA_256, USER, NEW))
                    .as("the authority to administer credentials is the backend's, not a client's").isFalse();
            assertThat(traffic.authenticates(session, SaslMechanism.SCRAM_SHA_256, USER, OLD)).as("the credential is as it was").isTrue();
            assertThat(traffic.authenticates(session, SaslMechanism.SCRAM_SHA_256, USER, NEW)).as("and the client's choice is not one").isFalse();
        }
    }

    @Test
    default void aPasswordIsInNoEventNoErrorAndNoText() {
        assumeAdvertised(SaslMechanism.SCRAM_SHA_256);
        ScramTraffic traffic = requireScramTraffic();
        ClusterSpecification spec = spec(SaslMechanism.SCRAM_SHA_256);
        try (ClusterSession session = createBackend().start(spec)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            ClusterMutation rotation = change(SaslMechanism.SCRAM_SHA_256, USER, NEW);
            session.mutations().execute(rotation);
            traffic.authenticates(session, SaslMechanism.SCRAM_SHA_256, USER, NEW);
            ClusterMutation refused = change(SaslMechanism.SCRAM_SHA_256, "nobody", NEW);
            Throwable error = null;
            try {
                session.mutations().execute(refused);
            } catch (BackendError e) {
                error = e;
            }
            assertThat(error).as("a change for a user the cluster does not have is refused").isNotNull();
            for (String text : List.of(
                    String.valueOf(probe.events()),
                    String.valueOf(rotation),
                    String.valueOf(refused),
                    String.valueOf(error),
                    String.valueOf(rotation.requiredCapabilities()),
                    String.valueOf(session.runtimeCapabilities()),
                    String.valueOf(createBackend().capabilities()))) {
                assertThat(text).doesNotContain(NEW).doesNotContain(OLD);
            }
        }
    }

    @Test
    default void theAuthorityEndsWithTheSession() {
        assumeAdvertised(SaslMechanism.SCRAM_SHA_256);
        ClusterSession session = createBackend().start(spec(SaslMechanism.SCRAM_SHA_256));
        session.close();
        assertThatThrownBy(() -> session.mutations().execute(change(SaslMechanism.SCRAM_SHA_256, USER, NEW)))
                .as("a closed session administers nothing").isInstanceOf(BackendError.class);
    }
}
