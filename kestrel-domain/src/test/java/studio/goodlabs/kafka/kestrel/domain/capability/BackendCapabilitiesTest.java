// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.capability;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Set;
import org.junit.jupiter.api.Test;

class BackendCapabilitiesTest {

    private static final CapabilityId A = new CapabilityId("a");
    private static final CapabilityId B = new CapabilityId("b");

    @Test
    void missingListsOnlyUnmetRequirements() {
        BackendCapabilities capabilities = BackendCapabilities.of(A);

        assertThat(capabilities.missing(Set.of(new CapabilityRequirement(A), new CapabilityRequirement(B))))
                .containsExactly(B);
    }

    @Test
    void noRequirementsAreAlwaysMet() {
        assertThat(BackendCapabilities.none().missing(Set.of())).isEmpty();
    }

    @Test
    void subsetRelationHolds() {
        assertThat(BackendCapabilities.of(A).isSubsetOf(BackendCapabilities.of(A, B))).isTrue();
        assertThat(BackendCapabilities.of(A, B).isSubsetOf(BackendCapabilities.of(A))).isFalse();
        assertThat(BackendCapabilities.none().isSubsetOf(BackendCapabilities.none())).isTrue();
    }
}
