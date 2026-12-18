// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * What a run learned of its backend's implementation version: written once by the run's own thread when it creates the backend,
 * read by anyone who asks for the run's provenance. Empty until then, and empty when the backend does not know its version.
 */
final class BackendVersionObserver implements Consumer<Optional<String>>, Supplier<Optional<String>> {
    private volatile Optional<String> version = Optional.empty();

    @Override
    public void accept(Optional<String> value) {
        version = value;
    }

    @Override
    public Optional<String> get() {
        return version;
    }
}
