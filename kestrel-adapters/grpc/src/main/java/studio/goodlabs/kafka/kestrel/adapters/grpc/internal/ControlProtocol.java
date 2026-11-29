// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.adapters.grpc.internal;

/** The control-protocol versions this adapter speaks (ADR-0010). */
public final class ControlProtocol {

    /** The oldest control-protocol version this adapter can speak. */
    public static final int MIN_VERSION = 1;

    /** The newest control-protocol version this adapter can speak. */
    public static final int MAX_VERSION = 2;

    /**
     * The first version that carries state witnesses ({@code ReadState}, #62). A connection that negotiated
     * less carries none of the {@code state.*} capabilities, whatever the backend says, and never sends the call.
     */
    public static final int STATE_VERSION = 2;

    /** Whether a connection that negotiated {@code version} can carry {@code capability}. */
    public static boolean carries(int version, studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId capability) {
        return version >= STATE_VERSION || !capability.value().startsWith("state.");
    }

    private ControlProtocol() {}
}
