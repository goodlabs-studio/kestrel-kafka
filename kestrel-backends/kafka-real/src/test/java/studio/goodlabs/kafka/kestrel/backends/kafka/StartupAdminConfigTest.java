// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Properties;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.junit.jupiter.api.Test;

/**
 * The startup bound is the bound of the whole startup call, not of one request of it. An admin client that has timed out its caller
 * still waits, when it is closed, for the call it has pending to end by its own API timeout (60 seconds unless configured), so a
 * start that fails reports its failure a minute late unless that timeout is the startup bound too.
 */
class StartupAdminConfigTest {

    @Test
    void theWholeCallEndsWithinTheStartupBoundAsEachRequestOfItDoes() {
        Properties config = RealKafkaBackend.startupAdminConfig("127.0.0.1:9", 7);

        assertThat(config.get(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG)).isEqualTo("127.0.0.1:9");
        assertThat(config.get(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG)).isEqualTo(7_000);
        assertThat(config.get(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG))
                .as("a call that has timed out must not hold the close of the client for the default 60 seconds")
                .isEqualTo(7_000);
    }
}
