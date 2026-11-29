// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Mandatory for every backend: no capability may be advertised without its contract being run. */
public interface HonestyContract extends BackendContractFixture {

    @Test
    default void everyAdvertisedCapabilityHasItsContractApplied() {
        assertThat(HonestyCheck.violations(createBackend(), getClass())).isEmpty();
    }
}
