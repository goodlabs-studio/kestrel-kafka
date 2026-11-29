// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Objects;
import java.util.OptionalInt;

/**
 * Where a cluster's brokers listen and what they tell clients to connect to. The bind host is the
 * interface the sockets open on; the advertised host is the name or address Metadata hands out, which
 * is what a client in another network (a container, a proxy) has to be able to reach. They differ
 * exactly when something sits between the two.
 *
 * <p>A base port pins broker {@code i} to {@code basePort + i}, so a node id always maps to the same
 * address. Without one the backend picks the ports. Kestrel never resolves or probes a host: the
 * caller supplies the advertised host that is correct for its network.
 *
 * @param bindHost the interface to bind, an IP address
 * @param advertisedHost the host brokers advertise; defaults to the bind host
 * @param basePort the port of broker 0 when pinned
 */
public record BrokerEndpoints(String bindHost, String advertisedHost, OptionalInt basePort) {

    /** Loopback on ports the backend picks: what a cluster gets when nothing is asked for. */
    public static final BrokerEndpoints LOOPBACK = new BrokerEndpoints("127.0.0.1", "127.0.0.1", OptionalInt.empty());

    public BrokerEndpoints {
        Objects.requireNonNull(bindHost, "bindHost");
        Objects.requireNonNull(advertisedHost, "advertisedHost");
        Objects.requireNonNull(basePort, "basePort");
        if (!isIpLiteral(bindHost)) {
            throw new IllegalArgumentException("a bind host is an IP address, not a name: " + bindHost);
        }
        if (advertisedHost.isBlank() || advertisedHost.chars().anyMatch(c -> Character.isWhitespace(c) || "/:[]".indexOf(c) >= 0)) {
            throw new IllegalArgumentException("advertised host must be a host name or an IPv4 address: " + advertisedHost);
        }
        basePort.ifPresent(port -> {
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("port out of range: " + port);
            }
        });
    }

    /**
     * An IPv4 or IPv6 literal, with the semantics of Go's {@code net.ParseIP} (no zone, no leading
     * zeros). Nothing is resolved: a string with a colon is parsed by the JDK as an IPv6 literal and
     * rejected if malformed, and anything else must be a strict dotted quad before it is handed over.
     */
    private static boolean isIpLiteral(String host) {
        if (host.indexOf(':') >= 0) {
            if (!host.chars().allMatch(c -> Character.digit(c, 16) >= 0 || c == ':' || c == '.')) {
                return false;
            }
            // the JDK accepts leading zeros in an embedded IPv4 suffix, which Go rejects
            if (host.indexOf('.') >= 0 && !isDottedQuad(host.substring(host.lastIndexOf(':') + 1))) {
                return false;
            }
            try {
                InetAddress.getByName(host);
                return true;
            } catch (UnknownHostException e) {
                return false;
            }
        }
        return isDottedQuad(host);
    }

    /** Four decimal octets, 0 to 255, without leading zeros. */
    private static boolean isDottedQuad(String host) {
        String[] parts = host.split("\\.", -1);
        if (parts.length != 4) {
            return false;
        }
        for (String part : parts) {
            boolean decimal = !part.isEmpty() && part.length() <= 3 && part.chars().allMatch(c -> c >= '0' && c <= '9');
            if (!decimal || (part.length() > 1 && part.charAt(0) == '0') || Integer.parseInt(part) > 255) {
                return false;
            }
        }
        return true;
    }

    public static BrokerEndpoints advertising(String bindHost, String advertisedHost) {
        return new BrokerEndpoints(bindHost, advertisedHost, OptionalInt.empty());
    }

    public BrokerEndpoints pinnedAt(int basePort) {
        return new BrokerEndpoints(bindHost, advertisedHost, OptionalInt.of(basePort));
    }

    /** Whether anything beyond the default is being asked for, which a backend must be able to honour. */
    public boolean isDefault() {
        return equals(LOOPBACK);
    }
}
