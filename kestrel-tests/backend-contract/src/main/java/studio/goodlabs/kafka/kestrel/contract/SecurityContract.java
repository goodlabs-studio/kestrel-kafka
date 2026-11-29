// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.application.port.out.ReplayPosition;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslSettings;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslUser;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;

/**
 * Required of a backend that advertises one of {@code cluster.security.sasl.<mechanism>} or
 * {@link CoreCapabilities#CLUSTER_AUTHORISATION} (D6-09 to D6-12). Authentication: a client with the right
 * credentials is served and its requests are observed; a wrong password, an unknown user, a mechanism no user
 * has and no SASL at all are real failures of that client, with the Kafka error the protocol defines and
 * nothing served. Authorisation: a user is denied what its entries do not allow (topic, group, transactional
 * id, cluster), a DENY wins, a superuser bypasses the checks. Secrets: a password appears in no event, no
 * capability and no text of the specification.
 *
 * <p>The evidence is an unmodified Kafka client supplied by the backend's test class as a
 * {@link SecurityClient}. A backend that advertises a capability of this contract without one fails.
 */
public interface SecurityContract extends ObservationFixture {

    /** Kafka error codes the contract expects, by what the protocol defines. */
    int TOPIC_AUTHORIZATION_FAILED = 29;

    int GROUP_AUTHORIZATION_FAILED = 30;
    int CLUSTER_AUTHORIZATION_FAILED = 31;
    int UNSUPPORTED_SASL_MECHANISM = 33;
    int TRANSACTIONAL_ID_AUTHORIZATION_FAILED = 53;
    int SASL_AUTHENTICATION_FAILED = 58;

    String OTHER_TOPIC = "other-topic";
    String SECRET = "s3cr3t-passw0rd-D6-12";

    /** The credentials a client presents; no mechanism means it does not use SASL at all. */
    record Credentials(Optional<SaslMechanism> mechanism, String user, String password) {
        public static Credentials of(SaslMechanism mechanism, String user, String password) {
            return new Credentials(Optional.of(mechanism), user, password);
        }

        public static Credentials none() {
            return new Credentials(Optional.empty(), "", "");
        }
    }

    /** What a client saw: it worked, or it failed, with the Kafka error code when the failure is one. */
    record Outcome(boolean succeeded, OptionalInt kafkaErrorCode, String detail) {
        public static Outcome ok() {
            return new Outcome(true, OptionalInt.empty(), "");
        }

        public static Outcome error(int code, String detail) {
            return new Outcome(false, OptionalInt.of(code), detail);
        }

        public static Outcome failed(String detail) {
            return new Outcome(false, OptionalInt.empty(), detail);
        }
    }

    /** An unmodified Kafka client of the cluster, configured the way a user configures SASL. */
    interface SecurityClient {
        /** Produces one record to {@code topic}. */
        Outcome produce(ClusterSession session, Credentials credentials, String topic);

        /** Joins {@code group} and reads {@code topic}. */
        Outcome consume(ClusterSession session, Credentials credentials, String topic, String group);

        /** Opens a transaction with {@code transactionalId} and writes one record to {@code topic}. */
        Outcome produceTransactionally(ClusterSession session, Credentials credentials, String topic, String transactionalId);

        /** Connects and asks the cluster for its identity, which is as far as authentication goes. */
        Outcome authenticate(ClusterSession session, Credentials credentials);

        /** Asks for the cluster's ACLs, which needs the cluster's DESCRIBE. */
        Outcome describeAcls(ClusterSession session, Credentials credentials);
    }

    default Optional<SecurityClient> securityClient() {
        return Optional.empty();
    }

    private SecurityClient requireClient() {
        return securityClient().orElseThrow(() -> new AssertionError(
                "the backend advertises a security capability but its test class supplies no SecurityClient to prove it"));
    }

    private void assumeAdvertised(SaslMechanism mechanism) {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(mechanism.capability()),
                mechanism.capability() + " is not advertised, so its contract does not apply");
    }

    private void assumeSasl() {
        Assumptions.assumeFalse(mechanismsAdvertised().isEmpty(), "no SASL mechanism is advertised, so authentication is not asked of the backend");
    }

    private void assumeAuthorisation() {
        Assumptions.assumeTrue(
                createBackend().capabilities().supports(CoreCapabilities.CLUSTER_AUTHORISATION),
                "cluster.security.authorisation is not advertised, so its contract does not apply");
        // Authorisation is a property of an authenticated cluster, so some mechanism must be there to name users.
        assertThat(mechanismsAdvertised()).as("authorisation names users, so a SASL mechanism must be advertised too").isNotEmpty();
    }

    private List<SaslMechanism> mechanismsAdvertised() {
        return List.of(SaslMechanism.values()).stream()
                .filter(m -> createBackend().capabilities().supports(m.capability()))
                .collect(Collectors.toList());
    }

    private SaslMechanism anyMechanism() {
        return mechanismsAdvertised().get(0);
    }

    private ClusterSpecification spec(SaslSettings sasl) {
        return sampleSpec()
                .withTopics(List.of(new TopicSpec("contract-topic", 1), new TopicSpec(OTHER_TOPIC, 1)))
                .withSecurity(ClusterSecurity.withSasl(sasl));
    }

    private static List<ScenarioEvent.RequestObserved> produces(List<ScenarioEvent> events) {
        return events.stream()
                .filter(ScenarioEvent.RequestObserved.class::isInstance)
                .map(ScenarioEvent.RequestObserved.class::cast)
                .filter(r -> r.api().equals(KnownKafkaIds.PRODUCE))
                .collect(Collectors.toList());
    }

    private static boolean responded(List<ScenarioEvent> seen, ScenarioEvent.RequestObserved request) {
        return seen.stream().anyMatch(e -> e instanceof ScenarioEvent.ResponseWritten w && w.requestId().equals(request.requestId()));
    }

    // --- derivation (no backend needed) ---

    @Test
    default void securityOptionsDeriveTheCapabilitiesThatProveThem() {
        SaslUser plain = new SaslUser(SaslMechanism.PLAIN, "u", "p");
        SaslUser scram = new SaslUser(SaslMechanism.SCRAM_SHA_512, "v", "q");

        assertThat(sampleSpec().withSecurity(ClusterSecurity.withSasl(SaslSettings.of(plain, scram))).derivedRequirements())
                .extracting(r -> r.id())
                .containsExactlyInAnyOrder(SaslMechanism.PLAIN.capability(), SaslMechanism.SCRAM_SHA_512.capability());
        assertThat(sampleSpec().withSecurity(ClusterSecurity.withSasl(SaslSettings.withAuthorisation(plain))).derivedRequirements())
                .extracting(r -> r.id())
                .containsExactlyInAnyOrder(SaslMechanism.PLAIN.capability(), CoreCapabilities.CLUSTER_AUTHORISATION);
    }

    // --- authentication ---

    @Test
    default void aClientWithTheRightCredentialsIsServedAndItsRequestsAreObserved() {
        assumeSasl();
        SecurityClient client = requireClient();
        for (SaslMechanism mechanism : mechanismsAdvertised()) {
            try (ClusterSession session = createBackend().start(spec(SaslSettings.of(new SaslUser(mechanism, "alice", SECRET))))) {
                assertThat(session.runtimeCapabilities().supports(mechanism.capability())).isTrue();
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

                Outcome outcome = client.produce(session, Credentials.of(mechanism, "alice", SECRET), "contract-topic");

                assertThat(outcome.succeeded()).as("%s with the right credentials: %s", mechanism, outcome.detail()).isTrue();
                assertThat(probe.awaitMatching(
                                seen -> produces(seen).stream().anyMatch(r -> responded(seen, r)), observationTimeout()))
                        .as("the Produce of an authenticated client was observed and answered")
                        .isTrue();
            }
        }
    }

    @Test
    default void aWrongPasswordAndAnUnknownUserFailAuthenticationAndNothingIsServed() {
        assumeSasl();
        SecurityClient client = requireClient();
        for (SaslMechanism mechanism : mechanismsAdvertised()) {
            try (ClusterSession session = createBackend().start(spec(SaslSettings.of(new SaslUser(mechanism, "alice", SECRET))))) {
                ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

                Credentials wrongPassword = Credentials.of(mechanism, "alice", "not-the-password");
                Credentials unknownUser = Credentials.of(mechanism, "mallory", SECRET);
                for (Credentials credentials : List.of(wrongPassword, unknownUser)) {
                    Outcome outcome = client.authenticate(session, credentials);
                    assertThat(outcome.succeeded()).as("%s: bad credentials are never a success", mechanism).isFalse();
                    assertThat(outcome.kafkaErrorCode())
                            .as("%s: the client sees SASL_AUTHENTICATION_FAILED: %s", mechanism, outcome.detail())
                            .isEqualTo(OptionalInt.of(SASL_AUTHENTICATION_FAILED));
                    assertThat(client.produce(session, credentials, "contract-topic").succeeded())
                            .as("%s: a client that failed to authenticate produces nothing", mechanism)
                            .isFalse();
                }
                assertThat(produces(probe.events())).as("no Produce was served to a client that failed to authenticate").isEmpty();
            }
        }
    }

    @Test
    default void aMechanismNoUserHasIsUnsupportedAndAClientWithoutSaslIsNeverServed() {
        assumeSasl();
        SecurityClient client = requireClient();
        SaslMechanism configured = anyMechanism();
        SaslMechanism other = List.of(SaslMechanism.values()).stream().filter(m -> m != configured).findFirst().orElseThrow();
        try (ClusterSession session = createBackend().start(spec(SaslSettings.of(new SaslUser(configured, "alice", SECRET))))) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());

            Outcome unsupported = client.authenticate(session, Credentials.of(other, "alice", SECRET));
            Outcome anonymous = client.produce(session, Credentials.none(), "contract-topic");

            assertThat(unsupported.succeeded()).isFalse();
            assertThat(client.produce(session, Credentials.of(other, "alice", SECRET), "contract-topic").succeeded()).isFalse();
            assertThat(unsupported.kafkaErrorCode())
                    .as("a mechanism the cluster does not offer: UNSUPPORTED_SASL_MECHANISM (%s): %s", other, unsupported.detail())
                    .isEqualTo(OptionalInt.of(UNSUPPORTED_SASL_MECHANISM));
            assertThat(anonymous.succeeded()).as("a client that does not authenticate is never served: %s", anonymous.detail()).isFalse();
            assertThat(produces(probe.events())).isEmpty();
        }
    }

    // --- authorisation ---

    private ClusterSpecification authorised(SaslUser... users) {
        return spec(SaslSettings.withAuthorisation(users));
    }

    private SaslUser user(String name, AclEntry... entries) {
        return new SaslUser(anyMechanism(), name, SECRET).withAcls(entries);
    }

    private Credentials as(String name) {
        return Credentials.of(anyMechanism(), name, SECRET);
    }

    @Test
    default void aTopicTheUserMayNotWriteIsDeniedWithTopicAuthorizationFailed() {
        assumeAuthorisation();
        SecurityClient client = requireClient();
        try (ClusterSession session = createBackend().start(authorised(
                user("writer", AclEntry.allow(AclEntry.Resource.TOPIC, "contract-topic", AclEntry.Operation.WRITE),
                        AclEntry.allow(AclEntry.Resource.TOPIC, "contract-topic", AclEntry.Operation.DESCRIBE))))) {
            assertThat(session.runtimeCapabilities().supports(CoreCapabilities.CLUSTER_AUTHORISATION)).isTrue();

            Outcome allowed = client.produce(session, as("writer"), "contract-topic");
            Outcome denied = client.produce(session, as("writer"), OTHER_TOPIC);

            assertThat(allowed.succeeded()).as("what the entries allow is served: %s", allowed.detail()).isTrue();
            assertThat(denied.succeeded()).isFalse();
            assertThat(denied.kafkaErrorCode()).as(denied.detail()).isEqualTo(OptionalInt.of(TOPIC_AUTHORIZATION_FAILED));
        }
    }

    @Test
    default void aUserWithNoEntriesIsDeniedEverything() {
        assumeAuthorisation();
        SecurityClient client = requireClient();
        try (ClusterSession session = createBackend().start(authorised(user("nobody")))) {
            Outcome denied = client.produce(session, as("nobody"), "contract-topic");

            assertThat(denied.succeeded()).isFalse();
            assertThat(denied.kafkaErrorCode()).as(denied.detail()).isEqualTo(OptionalInt.of(TOPIC_AUTHORIZATION_FAILED));
        }
    }

    @Test
    default void aDenyEntryWinsOverAnAllow() {
        assumeAuthorisation();
        SecurityClient client = requireClient();
        try (ClusterSession session = createBackend().start(authorised(
                user("mixed", AclEntry.allow(AclEntry.Resource.TOPIC, "*", AclEntry.Operation.ALL),
                        AclEntry.deny(AclEntry.Resource.TOPIC, "contract-topic", AclEntry.Operation.WRITE))))) {
            Outcome denied = client.produce(session, as("mixed"), "contract-topic");
            Outcome allowed = client.produce(session, as("mixed"), OTHER_TOPIC);

            assertThat(denied.succeeded()).isFalse();
            assertThat(denied.kafkaErrorCode()).as(denied.detail()).isEqualTo(OptionalInt.of(TOPIC_AUTHORIZATION_FAILED));
            assertThat(allowed.succeeded()).as("the deny covers one topic: %s", allowed.detail()).isTrue();
        }
    }

    @Test
    default void aSuperuserBypassesEveryCheck() {
        assumeAuthorisation();
        SecurityClient client = requireClient();
        try (ClusterSession session = createBackend().start(authorised(user("root").asSuperuser()))) {
            assertThat(client.produce(session, as("root"), OTHER_TOPIC).succeeded()).isTrue();
            assertThat(client.describeAcls(session, as("root")).succeeded()).isTrue();
        }
    }

    @Test
    default void aGroupTheUserMayNotReadIsDeniedWithGroupAuthorizationFailed() {
        assumeAuthorisation();
        SecurityClient client = requireClient();
        try (ClusterSession session = createBackend().start(authorised(
                user("reader", AclEntry.allow(AclEntry.Resource.TOPIC, "contract-topic", AclEntry.Operation.READ),
                        AclEntry.allow(AclEntry.Resource.GROUP, "allowed-group", AclEntry.Operation.READ))))) {
            Outcome allowed = client.consume(session, as("reader"), "contract-topic", "allowed-group");
            Outcome denied = client.consume(session, as("reader"), "contract-topic", "forbidden-group");

            assertThat(allowed.succeeded()).as("the group its entries allow: %s", allowed.detail()).isTrue();
            assertThat(denied.succeeded()).isFalse();
            assertThat(denied.kafkaErrorCode()).as(denied.detail()).isEqualTo(OptionalInt.of(GROUP_AUTHORIZATION_FAILED));
        }
    }

    @Test
    default void aTransactionalIdTheUserMayNotWriteIsDeniedWithTransactionalIdAuthorizationFailed() {
        assumeAuthorisation();
        SecurityClient client = requireClient();
        try (ClusterSession session = createBackend().start(authorised(
                user("txn", AclEntry.allow(AclEntry.Resource.TOPIC, "contract-topic", AclEntry.Operation.WRITE),
                        AclEntry.allow(AclEntry.Resource.TRANSACTIONAL_ID, "allowed-txn", AclEntry.Operation.WRITE))))) {
            Outcome allowed = client.produceTransactionally(session, as("txn"), "contract-topic", "allowed-txn");
            Outcome denied = client.produceTransactionally(session, as("txn"), "contract-topic", "forbidden-txn");

            assertThat(allowed.succeeded()).as("the transactional id its entries allow: %s", allowed.detail()).isTrue();
            assertThat(denied.succeeded()).isFalse();
            assertThat(denied.kafkaErrorCode()).as(denied.detail()).isEqualTo(OptionalInt.of(TRANSACTIONAL_ID_AUTHORIZATION_FAILED));
        }
    }

    @Test
    default void aClusterOperationTheUserMayNotDoIsDeniedWithClusterAuthorizationFailed() {
        assumeAuthorisation();
        SecurityClient client = requireClient();
        try (ClusterSession session = createBackend().start(authorised(
                user("plain-user", AclEntry.allow(AclEntry.Resource.TOPIC, "contract-topic", AclEntry.Operation.WRITE)),
                user("operator", AclEntry.allow(AclEntry.Resource.CLUSTER, "", AclEntry.Operation.DESCRIBE))))) {
            Outcome denied = client.describeAcls(session, as("plain-user"));
            Outcome allowed = client.describeAcls(session, as("operator"));

            assertThat(denied.succeeded()).isFalse();
            assertThat(denied.kafkaErrorCode()).as(denied.detail()).isEqualTo(OptionalInt.of(CLUSTER_AUTHORIZATION_FAILED));
            assertThat(allowed.succeeded()).as("the cluster entry allows it: %s", allowed.detail()).isTrue();
        }
    }

    // --- D6-12: no secret leaks ---

    @Test
    default void aPasswordAppearsInNoEventNoCapabilityAndNoTextOfTheSpecification() {
        assumeSasl();
        SecurityClient client = requireClient();
        SaslMechanism mechanism = anyMechanism();
        ClusterSpecification spec = spec(SaslSettings.of(new SaslUser(mechanism, "alice", SECRET)));
        try (ClusterSession session = createBackend().start(spec)) {
            ObservationProbe probe = ObservationProbe.subscribe(session, ReplayPosition.live());
            client.produce(session, Credentials.of(mechanism, "alice", SECRET), "contract-topic");
            client.produce(session, Credentials.of(mechanism, "alice", "wrong-" + SECRET), "contract-topic");
            probe.awaitMatching(seen -> !produces(seen).isEmpty(), observationTimeout());

            for (String text : List.of(
                    String.valueOf(probe.events()),
                    String.valueOf(session.runtimeCapabilities()),
                    String.valueOf(createBackend().capabilities()),
                    String.valueOf(session.bootstrapEndpoints()),
                    String.valueOf(spec),
                    String.valueOf(spec.derivedRequirements()))) {
                assertThat(text).doesNotContain(SECRET);
            }
        }
    }

    /** The ids a backend that advertises SASL or authorisation is held to this contract for. */
    static boolean isSecurityId(CapabilityId id) {
        return id.equals(CoreCapabilities.CLUSTER_AUTHORISATION)
                || List.of(SaslMechanism.values()).stream().anyMatch(m -> m.capability().equals(id));
    }
}
