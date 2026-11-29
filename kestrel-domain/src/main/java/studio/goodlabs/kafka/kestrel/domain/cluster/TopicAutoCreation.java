// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

/**
 * Whether a request for a topic that does not exist creates it, and with how many partitions. Off is
 * the default; turning it on needs the capability {@code cluster.topic.auto-create}.
 *
 * @param enabled whether a client that asks for an unknown topic (and allows it to be created) gets one
 * @param partitions the partition count of an auto-created topic; ignored while disabled
 */
public record TopicAutoCreation(boolean enabled, int partitions) {

    public static final TopicAutoCreation DISABLED = new TopicAutoCreation(false, 1);

    public TopicAutoCreation {
        if (partitions < 1) {
            throw new IllegalArgumentException("an auto-created topic needs at least one partition: " + partitions);
        }
    }

    public static TopicAutoCreation enabled(int partitions) {
        return new TopicAutoCreation(true, partitions);
    }
}
