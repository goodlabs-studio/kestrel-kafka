// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;

/**
 * The taxonomy of backend failures (ADR-0004, ADR-0010; docs/design/java-remote-mapping.md section 2.1).
 * Kinds are never collapsed, so each permitted subclass names its kind, and the names are distinct.
 */
class BackendErrorKindsTest {

    private static final List<String> TAXONOMY = List.of(
            "capability-missing",
            "timeout",
            "cancelled",
            "transport-failure",
            "observation-lost",
            "closed",
            "not-found",
            "already-exists",
            "invalid-argument",
            "resource-exhausted",
            "unresolved",
            "unrecognised");

    private static List<BackendError> oneOfEveryKind() {
        return List.of(
                new BackendError.CapabilityMissing(Set.of(new CapabilityId("a.b")), "missing"),
                new BackendError.Timeout("slow"),
                new BackendError.Cancelled("stopped"),
                new BackendError.TransportFailure("down", null),
                new BackendError.ObservationLost(1, 2),
                new BackendError.Closed("closed"),
                new BackendError.NotFound("no such rule"),
                new BackendError.AlreadyExists("rule exists"),
                new BackendError.InvalidArgument("not an id"),
                new BackendError.ResourceExhausted("too many"),
                new BackendError.Unresolved(
                        "arming rule r", BackendError.Unresolved.Cause.TIMEOUT, "may have been applied", null),
                new BackendError.Unrecognised(99, "a kind from a newer backend"));
    }

    @Test
    void everyPermittedKindIsInTheTaxonomyUnderADistinctName() {
        List<String> names = oneOfEveryKind().stream().map(BackendError::kind).collect(Collectors.toList());

        assertThat(names).containsExactlyElementsOf(TAXONOMY);
        assertThat(Set.copyOf(names)).hasSameSizeAs(names);
    }

    @Test
    void theTaxonomyCoversEveryPermittedSubclassSoANewKindCannotBeAddedSilently() {
        Set<Class<?>> covered = oneOfEveryKind().stream().map(Object::getClass).collect(Collectors.toSet());

        assertThat(Arrays.asList(BackendError.class.getPermittedSubclasses()))
                .as("a new BackendError kind needs a taxonomy row, a wire mapping and an outcome decision")
                .containsExactlyInAnyOrderElementsOf(covered);
    }

    @Test
    void anUnresolvedCallNamesTheOperationAndWhyItIsUnresolved() {
        BackendError.Unresolved unresolved = new BackendError.Unresolved(
                "executing mutation create-topic", BackendError.Unresolved.Cause.TRANSPORT, "connection reset", null);

        assertThat(unresolved.operation()).isEqualTo("executing mutation create-topic");
        assertThat(unresolved.unresolvedCause()).isEqualTo(BackendError.Unresolved.Cause.TRANSPORT);
        assertThat(unresolved.getMessage()).contains("executing mutation create-topic", "connection reset");
    }

    @Test
    void anUnrecognisedKindKeepsTheNumberItArrivedWith() {
        BackendError.Unrecognised unrecognised = new BackendError.Unrecognised(99, "newer");

        assertThat(unrecognised.wireKind()).isEqualTo(99);
        assertThat(unrecognised.getMessage()).contains("99", "newer");
    }
}
