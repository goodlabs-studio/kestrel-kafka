// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.kafka;

/**
 * What one partition of a multi-partition group offset request answered: the Kafka error code of that partition and the committed offset, or no offset
 * (a fetch of a partition with no commit answers none, with no error; a partition that answered an error carries no offset, -1). The client states it; nothing here is inferred from another partition.
 */
public record PartitionOffsetResult(int partition, long offset, int error, boolean absent) {
    public PartitionOffsetResult {
        if (partition < 0 || error < Short.MIN_VALUE || error > Short.MAX_VALUE || (absent ? offset != -1 || error != 0 : offset < -1 || offset == -1 && error == 0))
            throw new IllegalArgumentException("invalid partition offset result");
    }
}
