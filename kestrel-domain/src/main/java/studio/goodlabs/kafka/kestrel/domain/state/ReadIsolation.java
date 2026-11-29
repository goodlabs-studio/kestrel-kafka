// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

/** Which records of a partition a log read returns, as a Kafka consumer's isolation level does. */
public enum ReadIsolation {
    READ_UNCOMMITTED,
    READ_COMMITTED
}
