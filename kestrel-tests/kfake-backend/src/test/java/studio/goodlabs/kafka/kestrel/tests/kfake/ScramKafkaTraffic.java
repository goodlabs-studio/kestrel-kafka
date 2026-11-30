// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ScramCredentialInfo;
import org.apache.kafka.clients.admin.UserScramCredentialUpsertion;
import org.apache.kafka.common.config.SaslConfigs;
import studio.goodlabs.kafka.kestrel.application.port.out.ClusterSession;
import studio.goodlabs.kafka.kestrel.contract.ScramRotationContract;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism;

/**
 * Unmodified Apache Kafka admin clients, configured for SASL the way a user configures it. They authenticate, report the
 * cluster's own principals (DescribeUserScramCredentials) and try, as an outsider, the administration the backend does itself.
 */
final class ScramKafkaTraffic implements ScramRotationContract.ScramTraffic {

    private static final int BOUND_MS = 8_000;

    @Override
    public boolean authenticates(ClusterSession session, SaslMechanism mechanism, String user, String password) {
        try (Admin admin = Admin.create(config(session, mechanism, user, password))) {
            admin.describeCluster().clusterId().get(BOUND_MS + 4_000, TimeUnit.MILLISECONDS);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public ScramRotationContract.AuthenticatedConnection connect(ClusterSession session, SaslMechanism mechanism, String user, String password) {
        Admin admin = Admin.create(config(session, mechanism, user, password));
        try {
            admin.describeCluster().clusterId().get(BOUND_MS + 4_000, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            admin.close();
            throw new AssertionError("a connection that should authenticate did not: " + e, e);
        }
        return new ScramRotationContract.AuthenticatedConnection() {
            @Override
            public boolean serves() {
                try {
                    admin.describeCluster().clusterId().get(BOUND_MS + 4_000, TimeUnit.MILLISECONDS);
                    return true;
                } catch (Exception e) {
                    return false;
                }
            }

            @Override
            public void close() {
                admin.close();
            }
        };
    }

    @Override
    public Set<String> principals(ClusterSession session, SaslMechanism mechanism) {
        // Asked as the bystander, who is a principal of every cluster of the contract; nothing is asked as the user being changed.
        try (Admin admin = Admin.create(config(session, mechanism, ScramRotationContract.OTHER_USER,
                ScramRotationContract.BYSTANDER_PASSWORD))) {
            Set<String> users = new HashSet<>();
            admin.describeUserScramCredentials().all().get(BOUND_MS + 4_000, TimeUnit.MILLISECONDS)
                    .forEach((user, description) -> users.add(user));
            return users;
        } catch (Exception e) {
            throw new AssertionError("the cluster's principals could not be read: " + e, e);
        }
    }

    @Override
    public boolean aClientChangedACredential(ClusterSession session, SaslMechanism mechanism, String user, String password) {
        // Both outsiders ask at once: each is refused or never served, which only its own bound ends, so the bounds overlap
        // rather than add up. The verdict is the same: whether any of them changed the credential.
        List<Admin> admins = new java.util.ArrayList<>();
        List<org.apache.kafka.common.KafkaFuture<Void>> changes = new java.util.ArrayList<>();
        try {
            for (String clientId : List.of("outsider", "kestrel-backend")) {
                Properties config = new Properties();
                config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
                config.put(CommonClientConfigs.CLIENT_ID_CONFIG, clientId);
                config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "4000");
                config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Integer.toString(BOUND_MS));
                Admin admin = Admin.create(config);
                admins.add(admin);
                ScramCredentialInfo info = new ScramCredentialInfo(
                        mechanism == SaslMechanism.SCRAM_SHA_256
                                ? org.apache.kafka.clients.admin.ScramMechanism.SCRAM_SHA_256
                                : org.apache.kafka.clients.admin.ScramMechanism.SCRAM_SHA_512,
                        4096);
                changes.add(admin.alterUserScramCredentials(List.of(new UserScramCredentialUpsertion(user, info, password))).all());
            }
            boolean changed = false;
            for (var change : changes) {
                try {
                    change.get(BOUND_MS + 4_000, TimeUnit.MILLISECONDS);
                    changed = true;
                } catch (Exception e) {
                    // refused or not served: the credential was not changed by this client
                }
            }
            return changed;
        } finally {
            admins.forEach(admin -> admin.close(java.time.Duration.ZERO));
        }
    }

    private static Properties config(ClusterSession session, SaslMechanism mechanism, String user, String password) {
        Properties config = new Properties();
        config.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, KafkaTraffic.bootstrap(session));
        config.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_PLAINTEXT");
        config.put(SaslConfigs.SASL_MECHANISM, mechanism.kafkaName());
        config.put(SaslConfigs.SASL_JAAS_CONFIG, "org.apache.kafka.common.security.scram.ScramLoginModule required username=\""
                + user + "\" password=\"" + password + "\";");
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "4000");
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Integer.toString(BOUND_MS));
        return config;
    }
}
