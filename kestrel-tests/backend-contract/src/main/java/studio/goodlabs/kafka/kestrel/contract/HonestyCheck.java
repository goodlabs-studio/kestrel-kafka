// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import studio.goodlabs.kafka.kestrel.application.port.out.ClusterBackend;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.capability.CoreCapabilities;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Finds capabilities a backend advertises without proving them. A capability counts as proven
 * only if a contract is registered for it <em>and</em> the backend's test class implements
 * that contract, so it actually runs.
 */
public final class HonestyCheck {

    private HonestyCheck() {}

    /** Human-readable violations; empty means the backend's advertised capabilities are all covered. */
    public static List<String> violations(ClusterBackend backend, Class<?> backendTestClass) {
        List<String> violations = new ArrayList<>();
        for (CapabilityId capability : backend.capabilities().supported()) {
            Optional<Class<? extends BackendContractFixture>> contract = ContractRegistry.contractFor(capability);
            if (contract.isEmpty()) {
                violations.add("advertises '" + capability + "' but no contract is registered for it");
            } else if (!contract.get().isAssignableFrom(backendTestClass)) {
                violations.add("advertises '" + capability + "' but "
                        + backendTestClass.getSimpleName() + " does not implement "
                        + contract.get().getSimpleName());
            }
        }
        // An event type is read through the recorder, so advertising one without observation.events means nothing.
        boolean observation = backend.capabilities().supports(CoreCapabilities.OBSERVATION);
        for (CapabilityId capability : backend.capabilities().supported()) {
            if (capability.value().startsWith("observation.event.") && !observation) {
                violations.add("advertises '" + capability + "' without '" + CoreCapabilities.OBSERVATION
                        + "': an event type is observable only through a recorder with replay");
            }
        }
        // A mutation needs the general capability as well as its own kind, so a kind alone cannot be used.
        boolean mutation = backend.capabilities().supports(CoreCapabilities.CLUSTER_MUTATION);
        for (CapabilityId capability : backend.capabilities().supported()) {
            if (capability.value().startsWith("cluster.mutation.") && !mutation) {
                violations.add("advertises '" + capability + "' without '" + CoreCapabilities.CLUSTER_MUTATION
                        + "': a mutation needs the general capability as well as its own kind");
            }
        }
        // A fault is advertisable only together with the evidence that makes it attributable (ADR-0015 section 6): a
        // hold needs the event that records it, the connection of a request, and the fault event it is caused by.
        for (CapabilityId capability : backend.capabilities().supported()) {
            boolean requestHold = HoldContract.REQUEST_HOLD.matcher(capability.value()).matches()
                    || HoldContract.REQUEST_HOLD_BOUND.matcher(capability.value()).matches();
            boolean responseHold = HoldContract.RESPONSE_HOLD.matcher(capability.value()).matches()
                    || HoldContract.RESPONSE_HOLD_BOUND.matcher(capability.value()).matches();
            if (!requestHold && !responseHold) {
                continue;
            }
            List<CapabilityId> evidence = new ArrayList<>(List.of(
                    CoreCapabilities.OBSERVATION,
                    ObservationCapabilities.FAULT_APPLIED,
                    ObservationCapabilities.REQUEST_CONNECTION));
            if (requestHold) {
                evidence.add(ObservationCapabilities.REQUEST_HOLD_RESOLVED);
            } else {
                evidence.add(ObservationCapabilities.RESPONSE_WITHHELD);
                evidence.add(ObservationCapabilities.RESPONSE_RELEASED);
            }
            for (CapabilityId needed : evidence) {
                if (!backend.capabilities().supports(needed)) {
                    violations.add("advertises '" + capability + "' without '" + needed + "': a hold is advertised only "
                            + "together with the evidence that makes it attributable");
                }
            }
        }
        // Retention of a withheld response across the peer's close is advertisable only with what makes its claims attributable (ADR-0015
        // amendment): the events that record the hold, the close of the peer and the delivery, and the ordinary withhold cell of its API.
        for (CapabilityId capability : backend.capabilities().supported()) {
            java.util.regex.Matcher survive = RetainedResponseContract.SURVIVE.matcher(capability.value());
            if (!survive.matches()) {
                continue;
            }
            List<CapabilityId> evidence = new ArrayList<>(List.of(
                    CoreCapabilities.OBSERVATION,
                    ObservationCapabilities.FAULT_APPLIED,
                    ObservationCapabilities.REQUEST_CONNECTION,
                    ObservationCapabilities.RESPONSE_WITHHELD,
                    ObservationCapabilities.RESPONSE_RELEASED,
                    ObservationCapabilities.REQUEST_HOLD_RESOLVED,
                    ObservationCapabilities.CONNECTION_CLOSED,
                    ObservationCapabilities.CONNECTION_CLOSED_CONNECTION,
                    ObservationCapabilities.RESPONSE_RELEASED_DELIVERY,
                    new CapabilityId("fault.before-send.withhold.api-" + survive.group(1) + ".signal")));
            for (CapabilityId needed : evidence) {
                if (!backend.capabilities().supports(needed)) {
                    violations.add("advertises '" + capability + "' without '" + needed + "': a retention across the peer's close is "
                            + "advertised only together with the evidence that makes its claims attributable");
                }
            }
        }
        // A witness kind or a guarantee is read through state inspection, so neither can be used alone (#62).
        boolean state = backend.capabilities().supports(CoreCapabilities.STATE_INSPECTION);
        for (CapabilityId capability : backend.capabilities().supported()) {
            if ((capability.value().startsWith("state.read.") || capability.value().startsWith("state.guarantee."))
                    && !state) {
                violations.add("advertises '" + capability + "' without '" + CoreCapabilities.STATE_INSPECTION
                        + "': a witness kind or a guarantee is read through state inspection");
            }
        }
        return violations;
    }
}
