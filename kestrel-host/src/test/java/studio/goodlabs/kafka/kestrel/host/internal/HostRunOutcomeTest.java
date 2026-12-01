// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import org.junit.jupiter.api.Test;

class HostRunOutcomeTest {
    @Test void cancellationBeforeCommitPreservesDiagnosticsAndInfrastructureFailure() {
        HostRunOutcomeProbe.main(new String[0]);
    }
}
