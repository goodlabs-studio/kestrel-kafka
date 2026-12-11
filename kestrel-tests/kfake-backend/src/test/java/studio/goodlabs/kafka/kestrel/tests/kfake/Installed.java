// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.tests.kfake;

import studio.goodlabs.kafka.kestrel.api.ActorExecutorProvider;
import studio.goodlabs.kafka.kestrel.api.OperationBinding;

/**
 * Installs one executor under test the way an operator installs a managed executor: registered with the facade and selected by its
 * exact reference, never handed to a run. A consumer's own binding is handed to a run with {@code operations(...)} and is given inputs
 * only; the executor KESTREL provides, and the wrappers that test its receipts, are installed.
 */
final class Installed implements ActorExecutorProvider {
    static final Reference REF = new Reference("executor-under-test", "1");
    private final OperationBinding binding;

    Installed(OperationBinding binding) { this.binding = binding; }

    @Override public Descriptor descriptor() { return new Descriptor(REF, "the executor under test", binding.clientProfile()); }

    @Override public OperationBinding create() { return binding; }
}
