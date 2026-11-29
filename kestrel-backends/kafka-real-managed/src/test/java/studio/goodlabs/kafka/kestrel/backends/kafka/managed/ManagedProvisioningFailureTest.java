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

    private static final String BIND = "driver failed programming external connectivity on endpoint x";

    @Test
    void aPortBindFailureThatWasReleasedIsTriedAgainWithAFreshAttempt() {
        java.util.List<Integer> started = new java.util.ArrayList<>();
        java.util.List<Integer> released = new java.util.ArrayList<>();
        AtomicInteger created = new AtomicInteger();

        int winner = ManagedKafkaProvisioner.startingWithRetry(3, created::incrementAndGet, attempt -> {
            started.add(attempt);
            if (attempt < 3) {
                throw new IllegalStateException(BIND);
            }
        }, released::add);

        assertThat(winner).isEqualTo(3);
        assertThat(started).containsExactly(1, 2, 3);
        assertThat(released).as("each failed attempt was released before the next began").containsExactly(1, 2);
    }

    @Test
    void aPortBindFailureWhoseReleaseFailedIsNotTriedAgainSoNothingIsLeftBehindBeneathANewAttempt() {
        AtomicInteger created = new AtomicInteger();

        assertThatThrownBy(() -> ManagedKafkaProvisioner.startingWithRetry(3, created::incrementAndGet, attempt -> {
                    throw new IllegalStateException(BIND);
                }, attempt -> {
                    throw new IllegalArgumentException("the container could not be stopped");
                }))
                .isInstanceOf(IllegalStateException.class).hasMessage(BIND)
                .satisfies(thrown -> assertThat(thrown.getSuppressed()).singleElement()
                        .extracting(Throwable::getMessage).isEqualTo("the container could not be stopped"));

        assertThat(created).as("no second attempt was made").hasValue(1);
    }

    @Test
    void aFailureThatIsNotAPortBindFailureIsNeverTriedAgain() {
        AtomicInteger created = new AtomicInteger();

        assertThatThrownBy(() -> ManagedKafkaProvisioner.startingWithRetry(3, created::incrementAndGet, attempt -> {
                    throw new IllegalStateException("the image could not be pulled");
                }, attempt -> {}))
                .hasMessage("the image could not be pulled");

        assertThat(created).hasValue(1);
    }

    @Test
    void aPortBindFailureOnEveryAttemptEndsInAnErrorNamingTheAttemptsAndKeepingTheLastCause() {
        AtomicInteger created = new AtomicInteger();

        assertThatThrownBy(() -> ManagedKafkaProvisioner.startingWithRetry(2, created::incrementAndGet, attempt -> {
                    throw new IllegalStateException(BIND);
                }, attempt -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("2 attempts").hasCauseInstanceOf(IllegalStateException.class);

        assertThat(created).hasValue(2);
    }
}
