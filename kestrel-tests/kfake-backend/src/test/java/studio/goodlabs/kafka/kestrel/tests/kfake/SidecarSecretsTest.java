// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.adapters.grpc.GrpcClusterBackend;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.SecurityContract.Credentials;
import studio.goodlabs.kafka.kestrel.contract.TlsFixtures;
import studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslSettings;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslUser;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.compatibility.KafkaTarget;

/**
 * D6-12 for the process: the sidecar's own output, which is its log, never holds a password or a private key, whether
 * the credentials were right, wrong or the specification was refused. (The events, capabilities and texts of a
 * session are held to the same by {@code SecurityContract} and {@code TlsContract}.)
 */
class SidecarSecretsTest {

    private static final String PASSWORD = "p4ssw0rd-never-in-a-log-D6-12";

    private static String body(String pem) {
        return pem.lines().filter(l -> !l.startsWith("-----")).collect(Collectors.joining());
    }

    @Test
    void thePasswordsAndTheKeyAppearNowhereInTheSidecarsOutput() {
        try (SidecarProcess sidecar = new SidecarProcess(16)) {
            ClusterSpecification spec = new ClusterSpecification(1, List.of(new TopicSpec("contract-topic", 1)), KafkaTarget.of(3, 7))
                    .withSecurity(ClusterSecurity.withSasl(SaslSettings.withAuthorisation(
                                    new SaslUser(SaslMechanism.SCRAM_SHA_256, "alice", PASSWORD)
                                            .withAcls(AclEntry.allow(AclEntry.Resource.TOPIC, "contract-topic", AclEntry.Operation.WRITE))))
                            .andTls(TlsFixtures.settings("good")));
            SecurityKafkaClient client = new SecurityKafkaClient();
            try (ClusterSession session = GrpcClusterBackend.connect(sidecar.channel()).start(spec)) {
                client.authenticate(session, Credentials.of(SaslMechanism.SCRAM_SHA_256, "alice", PASSWORD));
                client.authenticate(session, Credentials.of(SaslMechanism.SCRAM_SHA_256, "alice", "wrong-" + PASSWORD));
            }
            // A specification the sidecar refuses is worded without the secrets, and the error the caller gets too.
            String badKey = "-----BEGIN PRIVATE KEY-----\nQk9HVVMta2V5LW1hdGVyaWFs\n-----END PRIVATE KEY-----\n";
            ClusterSpecification refused = spec.withSecurity(ClusterSecurity.withSasl(SaslSettings.of(
                            new SaslUser(SaslMechanism.PLAIN, "bob", PASSWORD)))
                    .andTls(new studio.goodlabs.kafka.kestrel.domain.cluster.TlsSettings(TlsFixtures.certificate("good"), badKey)));
            Throwable refusal = org.assertj.core.api.Assertions.catchThrowable(
                    () -> GrpcClusterBackend.connect(sidecar.channel()).start(refused).close());
            assertThat(refusal).as("a certificate that does not match its key is refused").isNotNull();
            assertThat(String.valueOf(refusal.getMessage())).doesNotContain(PASSWORD).doesNotContain("Qk9HVVMta2V5LW1hdGVyaWFs");
            String output = sidecar.output();
            assertThat(output)
                    .doesNotContain(PASSWORD)
                    .doesNotContain("Qk9HVVMta2V5LW1hdGVyaWFs")
                    .doesNotContain(body(TlsFixtures.privateKey("good")));
        }
    }
}
