// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.cluster;

import java.util.Objects;

/**
 * One access-control entry of a user (D6-11). Without a matching ALLOW entry an operation is denied; a DENY
 * entry always wins. The principal is the user the entry is listed under.
 *
 * @param resource what the entry is about
 * @param name the resource name; for {@link Resource#CLUSTER} blank means the cluster itself; {@code *} matches
 *     every resource of the type under a literal pattern
 * @param pattern whether {@code name} is the resource's whole name or its prefix
 * @param operation what is allowed or denied
 * @param allow true for ALLOW, false for DENY
 */
public record AclEntry(Resource resource, String name, Pattern pattern, Operation operation, boolean allow) {

    public enum Resource {
        TOPIC,
        GROUP,
        CLUSTER,
        TRANSACTIONAL_ID
    }

    public enum Pattern {
        LITERAL,
        PREFIXED
    }

    public enum Operation {
        ALL,
        READ,
        WRITE,
        CREATE,
        DELETE,
        ALTER,
        DESCRIBE,
        CLUSTER_ACTION,
        DESCRIBE_CONFIGS,
        ALTER_CONFIGS,
        IDEMPOTENT_WRITE
    }

    public AclEntry {
        Objects.requireNonNull(resource, "resource");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(pattern, "pattern");
        Objects.requireNonNull(operation, "operation");
        if (name.isBlank() && resource != Resource.CLUSTER) {
            throw new IllegalArgumentException("an ACL entry on a " + resource + " names it");
        }
    }

    public static AclEntry allow(Resource resource, String name, Operation operation) {
        return new AclEntry(resource, name, Pattern.LITERAL, operation, true);
    }

    public static AclEntry deny(Resource resource, String name, Operation operation) {
        return new AclEntry(resource, name, Pattern.LITERAL, operation, false);
    }
}
