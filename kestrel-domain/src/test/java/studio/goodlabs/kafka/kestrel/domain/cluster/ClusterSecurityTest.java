// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

class ClusterSecurityTest {

    private static final String CERT = "-----BEGIN CERTIFICATE-----\nQUJD\n-----END CERTIFICATE-----\n";
    private static final String KEY = "-----BEGIN PRIVATE KEY-----\nU0VDUkVULUtFWS1CT0RZ\n-----END PRIVATE KEY-----\n";

    private static ClusterSpecification plain() {
        return new ClusterSpecification(1, List.of(), KafkaTarget.of(3, 7));
    }

    @Test
    void noSecurityDerivesNothingAndIsTheDefault() {
        assertThat(plain().security()).isEqualTo(ClusterSecurity.NONE);
        assertThat(plain().derivedRequirements()).isEmpty();
    }

    @Test
    void tlsDerivesTheTlsCapability() {
        ClusterSpecification spec = plain().withSecurity(ClusterSecurity.withTls(new TlsSettings(CERT, KEY)));

        assertThat(spec.derivedRequirements()).extracting(r -> r.id()).containsExactly(CoreCapabilities.CLUSTER_TLS);
    }

    @Test
    void theKeyIsInNoTextTheSpecificationProduces() {
        TlsSettings tls = new TlsSettings(CERT, KEY);
        ClusterSpecification spec = plain().withSecurity(ClusterSecurity.withTls(tls));

        assertThat(tls.toString()).doesNotContain("U0VDUkVULUtFWS1CT0RZ").doesNotContain("QUJD");
        assertThat(spec.toString()).doesNotContain("U0VDUkVULUtFWS1CT0RZ");
        assertThat(spec.derivedRequirements().toString()).doesNotContain("U0VDUkVULUtFWS1CT0RZ");
    }

    @Test
    void saslDerivesOneCapabilityPerMechanismAndAuthorisationItsOwn() {
        SaslUser plain = new SaslUser(SaslMechanism.PLAIN, "u", "p");
        SaslUser scram = new SaslUser(SaslMechanism.SCRAM_SHA_512, "v", "q");

        assertThat(plain().withSecurity(ClusterSecurity.withSasl(SaslSettings.of(plain, scram))).derivedRequirements())
                .extracting(r -> r.id().value())
                .containsExactlyInAnyOrder("cluster.security.sasl.plain", "cluster.security.sasl.scram-sha-512");
        assertThat(plain().withSecurity(ClusterSecurity.withSasl(SaslSettings.withAuthorisation(plain))).derivedRequirements())
                .extracting(r -> r.id().value())
                .containsExactlyInAnyOrder("cluster.security.sasl.plain", "cluster.security.authorisation");
    }

    @Test
    void aPasswordIsInNoTextAndInertEntriesOrDuplicateUsersAreRefused() {
        SaslUser alice = new SaslUser(SaslMechanism.PLAIN, "alice", "hunter2-secret");

        assertThat(alice.toString()).doesNotContain("hunter2-secret").contains("alice");
        assertThat(SaslSettings.of(alice).toString()).doesNotContain("hunter2-secret");
        assertThatThrownBy(() -> SaslSettings.of(alice, alice)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SaslSettings.of(alice.withAcls(AclEntry.allow(AclEntry.Resource.TOPIC, "t", AclEntry.Operation.READ))))
                .as("entries with authorisation off would be inert")
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SaslUser(SaslMechanism.PLAIN, "a b", "p")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SaslUser(SaslMechanism.PLAIN, "a", "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SaslSettings(List.of(), false)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void materialThatIsNotPemIsRefused() {
        assertThatThrownBy(() -> new TlsSettings("nope", KEY)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TlsSettings(CERT, "nope")).isInstanceOf(IllegalArgumentException.class);
    }
}
