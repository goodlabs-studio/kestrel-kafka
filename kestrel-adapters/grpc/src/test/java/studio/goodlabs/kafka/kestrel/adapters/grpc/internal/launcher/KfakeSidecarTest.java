package studio.goodlabs.kafka.kestrel.adapters.grpc.internal.launcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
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

        assertThat(failure).isInstanceOf(IOException.class).hasMessageContaining("not loopback").hasMessageContaining("0.0.0.0:5555");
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
        for (String ok : new String[] {"127.0.0.1:5000", "[::1]:5000", "localhost:5000", "127.1.2.3:80"}) {
            assertThat(KfakeSidecar.HostPort.parse(ok).isLoopback()).as(ok).isTrue();
        }
        for (String refused : new String[] {"0.0.0.0:5000", "10.0.0.7:5000", "192.168.1.1:80", "[::]:5000", "example.org:80"}) {
            assertThat(KfakeSidecar.HostPort.parse(refused).isLoopback()).as(refused).isFalse();
        }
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
                .hasMessageContaining("not loopback");
    }
}
