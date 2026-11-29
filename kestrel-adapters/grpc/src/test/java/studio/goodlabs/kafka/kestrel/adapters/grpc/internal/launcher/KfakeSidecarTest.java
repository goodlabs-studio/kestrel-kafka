// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.InetAddress;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The control plane has no authentication or TLS, so the launcher accepts loopback and nothing else. */
@Timeout(120)
class KfakeSidecarTest {

    @Test
    void aSidecarThatReportsAControlPlaneBeyondLoopbackIsRefusedAndStopped() {
        Throwable failure = org.assertj.core.api.Assertions.catchThrowable(() -> KfakeSidecar.launch(
                StubChild.command("widened"),
                Duration.ofSeconds(30),
                new ManagedProcess.Bounds(Duration.ofSeconds(2), Duration.ofSeconds(3), Duration.ofSeconds(10))));

        assertThat(failure).isInstanceOf(IOException.class).hasMessageContaining("not a loopback address").hasMessageContaining("0.0.0.0:5555");
    }

    @Test
    void whatWasStartedIsStoppedWhenTheSidecarCannotBeNegotiatedWith() {
        // The stub says it is ready on a loopback port where nothing speaks the control protocol.
        Throwable failure = org.assertj.core.api.Assertions.catchThrowable(() -> KfakeSidecar.launch(
                StubChild.command("obedient"),
                Duration.ofSeconds(30),
                new ManagedProcess.Bounds(Duration.ofSeconds(2), Duration.ofSeconds(3), Duration.ofSeconds(10))));

        assertThat(failure).isInstanceOf(IOException.class).hasMessageContaining("did not negotiate the control protocol");
    }

    @Test
    void anAddressIsAcceptedOnlyOnLoopback() throws IOException {
        for (String ok : new String[] {"127.0.0.1:5000", "[::1]:5000", "127.1.2.3:80"}) {
            assertThat(KfakeSidecar.HostPort.parse(ok).verifiedLoopback().isLoopbackLiteral()).as(ok).isTrue();
        }
        for (String refused : new String[] {"0.0.0.0:5000", "10.0.0.7:5000", "192.168.1.1:80", "[::]:5000", "example.org:80"}) {
            assertThatThrownBy(() -> KfakeSidecar.HostPort.parse(refused).verifiedLoopback())
                    .as(refused)
                    .isInstanceOf(IOException.class);
        }
    }

    private static InetAddress[] resolvingTo(String... addresses) throws IOException {
        InetAddress[] result = new InetAddress[addresses.length];
        for (int i = 0; i < addresses.length; i++) {
            result[i] = InetAddress.getByAddress("localhost", InetAddress.getByName(addresses[i]).getAddress());
        }
        return result;
    }

    @Test
    void localhostIsResolvedOnceAndTheConnectionUsesTheNumericLoopbackAddress() throws IOException {
        KfakeSidecar.HostPort verified =
                KfakeSidecar.HostPort.parse("localhost:5000").verifiedLoopback(host -> resolvingTo("::1", "127.0.0.1"));

        assertThat(verified.host()).as("the literal, so the name is never resolved again").isEqualTo("127.0.0.1");
        assertThat(verified.port()).isEqualTo(5000);
    }

    @Test
    void aNameThatResolvesBeyondLoopbackCannotRedirectTheControlConnection() {
        // A manipulated hosts file or resolver: localhost, but not here.
        assertThatThrownBy(() -> KfakeSidecar.HostPort.parse("localhost:5000").verifiedLoopback(host -> resolvingTo("10.0.0.7")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("localhost resolves to 10.0.0.7");
        assertThatThrownBy(() -> KfakeSidecar.HostPort.parse("localhost:5000")
                        .verifiedLoopback(host -> resolvingTo("127.0.0.1", "192.168.1.9")))
                .as("every address it resolves to must be loopback, not just the first")
                .isInstanceOf(IOException.class);
    }

    @Test
    void aChannelIsNeverOpenedToAnUnverifiedName() {
        assertThatThrownBy(() -> KfakeSidecar.channelTo(new KfakeSidecar.HostPort("localhost", 5000)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("not a verified loopback address");
    }

    @Test
    void anAddressThatIsNotHostAndPortIsRejected() {
        for (String bad : new String[] {"no-port", ":5000", "host:", "host:abc"}) {
            assertThatThrownBy(() -> KfakeSidecar.HostPort.parse(bad)).as(bad).isInstanceOf(IOException.class);
        }
    }

    @Test
    void aRunningSidecarIsNeverLaunchedByAnAddressLinkAndItsNonLoopbackAddressIsRefused() {
        assertThatThrownBy(() -> AddressLink.to("10.0.0.7:5000"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("not a loopback address");
    }
}
