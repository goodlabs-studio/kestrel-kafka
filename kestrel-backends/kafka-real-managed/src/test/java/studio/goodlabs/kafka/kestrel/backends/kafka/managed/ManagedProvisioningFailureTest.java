// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.backends.kafka.managed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * What a failed start reports (ADR-0021): the failure that stopped it, never the failure of releasing what it had begun. A
 * container that could not start and then could not be stopped is the case Docker makes hard to cause, so both failures are
 * injected. Nothing here needs Docker.
 */
class ManagedProvisioningFailureTest {

    @Test
    void aStartThatFailsReportsItsOwnFailureAndAttachesTheFailedReleaseToIt() {
        AtomicInteger releases = new AtomicInteger();

        assertThatThrownBy(() -> ManagedKafkaProvisioner.startReleasingOnFailure(
                        () -> {
                            throw new IllegalStateException("the container did not start");
                        },
                        () -> {
                            releases.incrementAndGet();
                            throw new IllegalArgumentException("the container could not be stopped");
                        }))
                .isInstanceOf(IllegalStateException.class).hasMessage("the container did not start")
                .satisfies(thrown -> assertThat(thrown.getSuppressed()).singleElement()
                        .isInstanceOf(IllegalArgumentException.class).extracting(Throwable::getMessage).isEqualTo("the container could not be stopped"));

        assertThat(releases).as("the release was attempted once").hasValue(1);
    }

    @Test
    void aStartThatSucceedsIsNotReleased() {
        AtomicInteger releases = new AtomicInteger();

        ManagedKafkaProvisioner.startReleasingOnFailure(() -> {}, releases::incrementAndGet);

        assertThat(releases).hasValue(0);
    }

    @Test
    void anActionAfterTheStartThatFailsAlsoReportsItsOwnFailureAndReleasesWhatWasStarted() {
        AtomicInteger releases = new AtomicInteger();

        assertThatThrownBy(() -> ManagedKafkaProvisioner.releasingOnFailure(
                        () -> {
                            throw new IllegalStateException("the effective profile could not be read");
                        },
                        () -> {
                            releases.incrementAndGet();
                            throw new IllegalArgumentException("the container could not be stopped");
                        }))
                .isInstanceOf(IllegalStateException.class).hasMessage("the effective profile could not be read")
                .satisfies(thrown -> assertThat(thrown.getSuppressed()).singleElement().extracting(Throwable::getMessage).isEqualTo("the container could not be stopped"));

        assertThat(releases).hasValue(1);
        assertThat(ManagedKafkaProvisioner.releasingOnFailure(() -> "profile", releases::incrementAndGet)).isEqualTo("profile");
        assertThat(releases).as("a result is returned without releasing anything").hasValue(1);
    }
}
