// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import studio.goodlabs.kafka.kestrel.application.port.out.WorkloadDriver;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.cluster.BootstrapEndpoints;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;

/** Typed native workload. A callback is Java-only and is not a portable remote definition. */
@FunctionalInterface
public interface Workload<R extends WorkloadObservations> {
    R run(Context context) throws Exception;
    default ClientProfile clientProfile() { return ClientProfile.undeclared(); }
    record Context(BootstrapEndpoints endpoints, WorkloadDriver.Checkpoints checkpoints) {}
}
