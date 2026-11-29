// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

public record BrokerId(int value) {

    public BrokerId {
        if (value < 0) {
            throw new IllegalArgumentException("broker id must be non-negative: " + value);
        }
    }

    @Override
    public String toString() {
        return "broker-" + value;
    }
}
