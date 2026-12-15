// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer.workflows;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.util.Locale;

/**
 * Opens a connection that a connection rule may refuse. A refusal is a close at accept: the kernel completes the handshake and the
 * backend resets the connection before it reads a byte. How the client sees it is a race inside the client's own connect: usually the
 * connect returns and the first read fails, but on a fast loopback the reset can arrive before {@code connect} has reported success,
 * so the connect itself ends with "Connection reset by peer". Both are the same refusal, and the rule's recorded
 * {@code ConnectionClosed(REFUSED)} event, not the connect call's timing, is the evidence a test asserts on. Anything else that ends
 * a connect (a connection refused, a timeout, an unreachable host) is not a refusal at accept and still fails.
 */
final class RefusedConnect {

    /** The seam over {@link Socket#connect}, so the early reset is reproduced without depending on kernel timing. */
    interface Connector {
        void connect(Socket socket, InetSocketAddress address, int timeoutMillis) throws IOException;
    }

    private RefusedConnect() {
    }

    /** Connects to {@code address} ({@code host:port}); returns true when the connect itself ended with the reset of a refusal. */
    static boolean connectAndClose(String address, int timeoutMillis) throws IOException {
        return connectAndClose(address, timeoutMillis, Socket::connect);
    }

    static boolean connectAndClose(String address, int timeoutMillis, Connector connector) throws IOException {
        int colon = address.lastIndexOf(':');
        var target = new InetSocketAddress(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1)));
        try (var socket = new Socket()) {
            connector.connect(socket, target, timeoutMillis);
            return false;
        } catch (SocketException e) {
            if (String.valueOf(e.getMessage()).toLowerCase(Locale.ROOT).contains("reset")) {
                return true;
            }
            throw e;
        }
    }
}
