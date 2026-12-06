// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.api;

import java.util.Objects;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorBinding;

/** Client declaration, and (for typed plans) explicit intervention choices. No target credentials. */
public record ExternalWorkloadBinding(ClientProfile client, Optional<ActorBinding> actors) {
    public ExternalWorkloadBinding { Objects.requireNonNull(client); Objects.requireNonNull(actors); }
    public static ExternalWorkloadBinding untyped(ClientProfile client) { return new ExternalWorkloadBinding(client, Optional.empty()); }
    public static ExternalWorkloadBinding actors(ClientProfile client, ActorBinding binding) { return new ExternalWorkloadBinding(client, Optional.of(binding)); }
}
