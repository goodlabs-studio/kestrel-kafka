// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.ConnectException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import org.junit.jupiter.api.Test;

/** A refusal at accept is seen by the client either after the connect or as the connect's own reset; nothing else is a refusal. */
class RefusedConnectTest {

    @Test
    void aResetThatArrivesBeforeTheConnectReportsSuccessIsTheRefusalSeenEarly() throws Exception {
        boolean early = RefusedConnect.connectAndClose("127.0.0.1:9092", 1_000, (socket, address, timeout) -> {
            throw new SocketException("Connection reset by peer");
        });

        assertThat(early).as("the connect ended with the reset of the refusal").isTrue();
    }

    @Test
    void aConnectThatSucceedsIsTheRefusalSeenAfterTheConnect() throws Exception {
        assertThat(RefusedConnect.connectAndClose("127.0.0.1:9092", 1_000, (socket, address, timeout) -> { })).isFalse();
    }

    @Test
    void anythingThatIsNotAResetStillFails() {
        assertThatThrownBy(() -> RefusedConnect.connectAndClose("127.0.0.1:9092", 1_000, (socket, address, timeout) -> {
            throw new ConnectException("Connection refused");
        })).isInstanceOf(ConnectException.class);
        assertThatThrownBy(() -> RefusedConnect.connectAndClose("127.0.0.1:9092", 1_000, (socket, address, timeout) -> {
            throw new SocketTimeoutException("Connect timed out");
        })).isInstanceOf(SocketTimeoutException.class);
        assertThatThrownBy(() -> RefusedConnect.connectAndClose("127.0.0.1:9092", 1_000, (socket, address, timeout) -> {
            throw new SocketException("Network is unreachable");
        })).isInstanceOf(SocketException.class);
    }
}
