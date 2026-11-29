// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port.out;

/**
 * Where a backend provider puts what outlives a single session, such as a process it launched
 * (ADR-0014). The scope belongs to whoever owns the registry the provider was created through:
 * when that owner shuts down, everything handed to it is closed, after every session is, in the
 * reverse of the order it was given.
 *
 * <p>A resource handed over after the owner began shutting down is closed at once and
 * {@link BackendError.Closed} is thrown, so nothing is left running with nobody to stop it.
 */
public interface ResourceScope {

    /** Hands {@code resource} to the owner and returns it, for chaining. */
    <T extends AutoCloseable> T own(T resource);

    /** A scope that owns nothing: for a provider used on its own, such as in a test of that provider. */
    static ResourceScope unowned() {
        return new ResourceScope() {
            @Override
            public <T extends AutoCloseable> T own(T resource) {
                return resource;
            }
        };
    }
}
