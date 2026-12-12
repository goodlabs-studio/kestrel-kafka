// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package example.consumer;

import studio.goodlabs.kafka.kestrel.domain.scenario.Arguments;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import studio.goodlabs.kafka.kestrel.api.ExecutionTarget;
import studio.goodlabs.kafka.kestrel.api.Kestrel;
import studio.goodlabs.kafka.kestrel.domain.scenario.Catalogue;

/**
 * A catalogue experiment, discovered and bound from a project that sees only the published artifacts. Instantiation is read-only and
 * provisions nothing. Running a revision with your own implementation is the bind workflows ({@code BindOwnImplementationWorkflowTest}): a
 * phase recipe such as this one runs through a {@code PhaseExecutor}, a typed-plan recipe through an {@code OperationBinding}.
 */
@Timeout(300)
class PackagedCatalogueTest {

    // --8<-- [start:catalogue-bind]
    private static final Catalogue.Reference LOST_ACKNOWLEDGEMENT =
            new Catalogue.Reference("produce.after-apply-response-loss-retry", "8");

    private static Kestrel kestrel(Path sidecarCache) {
        return Kestrel.builder()
                .defaultTarget(new ExecutionTarget("kfake", Map.of("cache-dir", sidecarCache.toString())))
                .build();
    }

    @Test
    void aCatalogueRevisionIsDiscoveredAndBoundWithoutProvisioningAnything(@TempDir Path cache) {
        try (Kestrel kestrel = kestrel(cache)) {
            assertThat(kestrel.catalogue().listDescriptors())
                    .extracting(Catalogue.Descriptor::reference)
                    .contains(LOST_ACKNOWLEDGEMENT);

            // Instantiation is read-only: it binds the parameters and provisions nothing.
            Catalogue.Entry entry =
                    kestrel.catalogue().instantiate(LOST_ACKNOWLEDGEMENT, Arguments.of("topic", "orders", "prefix", "example-"));

            assertThat(entry.phases())
                    .extracting(Catalogue.Phase::checkpoint)
                    .containsExactly("ready", "baseline", "retried", "");
        }
    }
    // --8<-- [end:catalogue-bind]
}
