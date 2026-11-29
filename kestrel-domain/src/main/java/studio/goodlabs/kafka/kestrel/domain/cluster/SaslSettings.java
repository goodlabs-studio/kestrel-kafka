// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Authentication of a cluster's data plane, and optionally authorisation (D6-09 to D6-11). The users are the
 * whole set of principals the cluster knows: a client that is none of them fails to authenticate, and a client
 * whose mechanism is not one any user has gets an unsupported-mechanism error, never a pass.
 *
 * @param users every principal, each with one mechanism
 * @param authorisation whether ACLs are checked. With it, a user that is not a superuser is denied what its
 *     entries do not allow; without it, ACL entries would be inert and are refused
 */
public record SaslSettings(List<SaslUser> users, boolean authorisation) {

    public SaslSettings {
        users = List.copyOf(users);
        if (users.isEmpty()) {
            throw new IllegalArgumentException("SASL needs at least one user");
        }
        Set<String> names = new HashSet<>();
        for (SaslUser user : users) {
            if (!names.add(user.name())) {
                throw new IllegalArgumentException("SASL user " + user.name() + " is listed twice");
            }
            if (!authorisation && !user.acls().isEmpty()) {
                throw new IllegalArgumentException("user " + user.name() + " has ACL entries but authorisation is off");
            }
        }
    }

    public static SaslSettings of(SaslUser... users) {
        return new SaslSettings(List.of(users), false);
    }

    public static SaslSettings withAuthorisation(SaslUser... users) {
        return new SaslSettings(List.of(users), true);
    }

    /** The mechanisms the users authenticate with. */
    public Set<SaslMechanism> mechanisms() {
        Set<SaslMechanism> mechanisms = new java.util.LinkedHashSet<>();
        users.forEach(u -> mechanisms.add(u.mechanism()));
        return mechanisms;
    }
}
