// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

/** Ids the registry and the first scenarios refer to. Not a catalog: ids are open, and these are named only where code uses them. */
public final class KnownCompatibilityIds {

    /** The KIP-848 server-side consumer group protocol (as opposed to the classic protocol). */
    public static final FeatureId CONSUMER_GROUP_PROTOCOL = new FeatureId("consumer-group.protocol");

    /** The client is configured to use the KIP-848 protocol ({@code group.protocol=consumer}). */
    public static final ClientProtocolMode CONSUMER_GROUP_PROTOCOL_CLIENT =
            new ClientProtocolMode("consumer-group.protocol=consumer");

    private KnownCompatibilityIds() {}
}
