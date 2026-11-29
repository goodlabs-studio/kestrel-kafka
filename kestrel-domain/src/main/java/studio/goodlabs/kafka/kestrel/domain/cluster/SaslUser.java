// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.List;
import java.util.Objects;

/**
 * A principal a cluster authenticates (D6-09). The password is a secret: it is never part of
 * {@link #toString()}, and it appears in no event, no capability id and no outcome text (D6-12).
 *
 * @param mechanism how the user authenticates
 * @param name the user name; the principal is {@code User:<name>}
 * @param password the secret
 * @param superuser bypasses every ACL check
 * @param acls what the user may do when authorisation is on; ignored for a superuser
 */
public record SaslUser(SaslMechanism mechanism, String name, String password, boolean superuser, List<AclEntry> acls) {

    public SaslUser {
        Objects.requireNonNull(mechanism, "mechanism");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(password, "password");
        acls = List.copyOf(acls);
        if (name.isBlank() || name.chars().anyMatch(c -> Character.isWhitespace(c) || c == 0 || c == ',' || c == '=')) {
            throw new IllegalArgumentException("a SASL user name is not blank and has no whitespace, comma or '='");
        }
        if (password.isEmpty()) {
            throw new IllegalArgumentException("a SASL user has a password");
        }
    }

    public SaslUser(SaslMechanism mechanism, String name, String password) {
        this(mechanism, name, password, false, List.of());
    }

    public SaslUser withAcls(AclEntry... entries) {
        return new SaslUser(mechanism, name, password, superuser, List.of(entries));
    }

    public SaslUser asSuperuser() {
        return new SaslUser(mechanism, name, password, true, acls);
    }

    /** Names the user and the mechanism, never the password. */
    @Override
    public String toString() {
        return "SaslUser[" + mechanism + ", name=" + name + ", password=redacted]";
    }
}
