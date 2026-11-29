// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.bootstrap;

/**
 * Closing a {@link BackendRegistry} did not release everything it owns: a session or resource
 * failed to close, or work in flight did not finish within the shutdown bound. What could not be
 * released is still owned, so closing again retries it. The failures are the suppressed
 * exceptions.
 */
public final class RegistryShutdownException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    RegistryShutdownException(String message) {
        super(message);
    }
}
