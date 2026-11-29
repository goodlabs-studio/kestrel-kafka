// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.application.port.out.BackendError;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.host.internal.RemoteErrors;
import studio.goodlabs.kafka.kestrel.host.internal.Verifier;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * Every {@link BackendError} kind has an explicit remote kind (the same fail-closed rule the control protocol has, #160):
 * a kind added later and not mapped here fails the build, and one this host did not map is reported as infrastructure
 * that says so, never as a deliberate error and never as a success.
 */
class RemoteErrorsTest {

    private static Map<Class<? extends BackendError>, BackendError> samples() {
        Map<Class<? extends BackendError>, BackendError> samples = new LinkedHashMap<>();
        for (BackendError e : new BackendError[] {
            new BackendError.CapabilityMissing(Set.of(new CapabilityId("a.b")), "needs a.b"),
            new BackendError.Timeout("slow"),
            new BackendError.Cancelled("stopped"),
            new BackendError.TransportFailure("down", null),
            new BackendError.ObservationLost(5, 40),
            new BackendError.Closed("session ended"),
            new BackendError.NotFound("no rule r"),
            new BackendError.AlreadyExists("rule r is armed"),
            new BackendError.InvalidArgument("bad id"),
            new BackendError.ResourceExhausted("too many sessions"),
            new BackendError.Unresolved("arming rule r", BackendError.Unresolved.Cause.TIMEOUT, "lost track", null),
            new BackendError.Unrecognised(99, "newer"),
        }) {
            samples.put(e.getClass(), e);
        }
        return samples;
    }

    @Test
    void everyBackendErrorKindIsMappedToARemoteKindAndAKindThatIsNotIsNamedAsUnmapped() {
        Set<Class<?>> sampled = new HashSet<>(samples().keySet());
        Set<Class<?>> permitted = new HashSet<>(java.util.Arrays.asList(BackendError.class.getPermittedSubclasses()));
        assertThat(sampled).as("a new BackendError kind needs a mapping in RemoteErrors.detail and a sample here").isEqualTo(permitted);

        samples().forEach((type, error) -> {
            RemoteProto.ErrorDetail detail = RemoteErrors.detail(error);
            assertThat(detail.getKind()).as(type.getSimpleName()).isNotEqualTo(RemoteProto.ErrorKind.ERROR_KIND_UNSPECIFIED);
            assertThat(detail.getHint()).as(type.getSimpleName()).doesNotContain("unmapped backend error kind");
        });
    }

    @Test
    void theKindsKeepTheirMeaningOnTheWire() {
        assertThat(RemoteErrors.detail(new BackendError.CapabilityMissing(Set.of(new CapabilityId("a.b")), "x")).getMissingCapabilityIdsList())
                .containsExactly("a.b");
        RemoteProto.ErrorDetail lost = RemoteErrors.detail(new BackendError.ObservationLost(5, 40));
        assertThat(lost.getKind()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_OBSERVATION_LOST);
        assertThat(lost.getRequestedCursor()).isNotEmpty();
        assertThat(lost.getOldestRetainedCursor()).isNotEmpty();
        assertThat(RemoteErrors.detail(new BackendError.Closed("x")).getKind()).isEqualTo(RemoteProto.ErrorKind.ERROR_KIND_SESSION_ENDED);
        assertThat(RemoteErrors.detail(new BackendError.Unresolved("op", BackendError.Unresolved.Cause.TRANSPORT, "d", null))
                        .getUnresolvedCause())
                .isEqualTo(RemoteProto.UnresolvedCause.UNRESOLVED_CAUSE_TRANSPORT);
    }

    @Test
    void aVerifierAcceptsOnlyTheSecretItWasMadeFromAndAnUnknownAlgorithmIsRefused() {
        Verifier verifier = Verifier.sha256Of("secret-one".getBytes());

        assertThat(verifier.accepts("secret-one".getBytes())).isTrue();
        assertThat(verifier.accepts("secret-two".getBytes())).isFalse();
        assertThat(verifier.accepts(null)).isFalse();
        assertThat(Verifier.parse(verifier.toString()).accepts("secret-one".getBytes())).isTrue();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> Verifier.parse("md5:00")).isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> Verifier.parse("sha-256:zz")).isInstanceOf(IllegalArgumentException.class);
    }
}
