// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;

/**
 * What the consumer supplies to run a portable external definition: the client it will actually use and, for a typed
 * actor plan, its explicit choice for each product intervention. It carries no target and no credentials, and it is
 * checked against the definition before provisioning: a binding that does not match is {@code Invalid}.
 *
 * @param client the declared client profile; a declaration, not proof of traffic
 * @param actors the intervention choices for a typed actor plan; present exactly when the definition declares one
 */
public record ExternalWorkloadBinding(ClientProfile client, Optional<ActorBinding> actors) {
    public ExternalWorkloadBinding { Objects.requireNonNull(client); Objects.requireNonNull(actors); }
    /** A binding for a definition without a typed actor plan. */
    public static ExternalWorkloadBinding untyped(ClientProfile client) { return new ExternalWorkloadBinding(client, Optional.empty()); }
    /** A binding for a definition that declares a typed actor plan, with the consumer's intervention choices. */
    public static ExternalWorkloadBinding actors(ClientProfile client, ActorBinding binding) { return new ExternalWorkloadBinding(client, Optional.of(binding)); }
}
