// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.ArrayList;
import java.util.List;
import studio.goodlabs.kafka.kestrel.domain.cluster.AclEntry;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSecurity;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslMechanism;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslSettings;
import studio.goodlabs.kafka.kestrel.domain.cluster.SaslUser;
import studio.goodlabs.kafka.kestrel.domain.cluster.TlsSettings;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The mapping between the remote security messages and the domain's {@link ClusterSecurity} (ADR-0017, "Decisions for
 * review (session security)"). The private key and the passwords are write-only: this class reads them once, to
 * build the domain value, and writes none of them anywhere; what it returns to the wire is {@link #opened}, the public part
 * only. A value the host does not know (an unspecified or unknown mechanism, resource, pattern or operation) is refused, never
 * read as another one, and no message built here names a secret.
 */
final class RemoteSecurity {

    private RemoteSecurity() {}

    /**
     * The domain security of a wire one.
     *
     * @throws IllegalArgumentException for anything that does not state a complete protection; the text never carries a secret
     */
    static ClusterSecurity toDomain(RemoteProto.SecuritySpec wire) {
        ClusterSecurity security = ClusterSecurity.NONE;
        if (wire.hasTls()) {
            security = security.andTls(new TlsSettings(wire.getTls().getCertificateChainPem(), wire.getTls().getPrivateKeyPem()));
        }
        if (wire.hasSasl()) {
            List<SaslUser> users = new ArrayList<>();
            for (RemoteProto.SaslUserSpec user : wire.getSasl().getUsersList()) {
                List<AclEntry> acls = new ArrayList<>();
                for (RemoteProto.AclEntrySpec entry : user.getAclsList()) {
                    acls.add(new AclEntry(resource(entry.getResource()), entry.getName(), pattern(entry.getPattern()),
                            operation(entry.getOperation()), entry.getAllow()));
                }
                users.add(new SaslUser(mechanism(user.getMechanism()), user.getName(), user.getPassword(), user.getSuperuser(), acls));
            }
            security = security.andSasl(new SaslSettings(users, wire.getSasl().getAuthorisation()));
        }
        return security;
    }

    /** The public part of a session's security, or null when it has none. Never a key, a password or a user name. */
    static RemoteProto.OpenedSecurity opened(ClusterSecurity security) {
        if (security.isNone()) {
            return null;
        }
        RemoteProto.OpenedSecurity.Builder wire = RemoteProto.OpenedSecurity.newBuilder();
        security.tls().ifPresent(tls -> wire.setTlsTrustAnchorPem(tls.certificateChainPem()));
        security.sasl().ifPresent(sasl -> sasl.mechanisms().forEach(m -> wire.addSaslMechanisms(toWire(m))));
        return wire.build();
    }

    static RemoteProto.SaslMechanismSpec toWire(SaslMechanism mechanism) {
        switch (mechanism) {
            case PLAIN:
                return RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_PLAIN;
            case SCRAM_SHA_256:
                return RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_SCRAM_SHA_256;
            case SCRAM_SHA_512:
                return RemoteProto.SaslMechanismSpec.SASL_MECHANISM_SPEC_SCRAM_SHA_512;
            default:
                throw new IllegalStateException("unmapped SASL mechanism " + mechanism);
        }
    }

    static SaslMechanism mechanism(RemoteProto.SaslMechanismSpec wire) {
        switch (wire) {
            case SASL_MECHANISM_SPEC_PLAIN:
                return SaslMechanism.PLAIN;
            case SASL_MECHANISM_SPEC_SCRAM_SHA_256:
                return SaslMechanism.SCRAM_SHA_256;
            case SASL_MECHANISM_SPEC_SCRAM_SHA_512:
                return SaslMechanism.SCRAM_SHA_512;
            default:
                throw new IllegalArgumentException("a SASL user states a mechanism this host knows");
        }
    }

    private static AclEntry.Resource resource(RemoteProto.AclResourceSpec wire) {
        switch (wire) {
            case ACL_RESOURCE_SPEC_TOPIC:
                return AclEntry.Resource.TOPIC;
            case ACL_RESOURCE_SPEC_GROUP:
                return AclEntry.Resource.GROUP;
            case ACL_RESOURCE_SPEC_CLUSTER:
                return AclEntry.Resource.CLUSTER;
            case ACL_RESOURCE_SPEC_TRANSACTIONAL_ID:
                return AclEntry.Resource.TRANSACTIONAL_ID;
            default:
                throw new IllegalArgumentException("an ACL entry states a resource this host knows");
        }
    }

    private static AclEntry.Pattern pattern(RemoteProto.AclPatternSpec wire) {
        switch (wire) {
            case ACL_PATTERN_SPEC_LITERAL:
                return AclEntry.Pattern.LITERAL;
            case ACL_PATTERN_SPEC_PREFIXED:
                return AclEntry.Pattern.PREFIXED;
            default:
                throw new IllegalArgumentException("an ACL entry states a pattern this host knows");
        }
    }

    private static AclEntry.Operation operation(RemoteProto.AclOperationSpec wire) {
        switch (wire) {
            case ACL_OPERATION_SPEC_ALL:
                return AclEntry.Operation.ALL;
            case ACL_OPERATION_SPEC_READ:
                return AclEntry.Operation.READ;
            case ACL_OPERATION_SPEC_WRITE:
                return AclEntry.Operation.WRITE;
            case ACL_OPERATION_SPEC_CREATE:
                return AclEntry.Operation.CREATE;
            case ACL_OPERATION_SPEC_DELETE:
                return AclEntry.Operation.DELETE;
            case ACL_OPERATION_SPEC_ALTER:
                return AclEntry.Operation.ALTER;
            case ACL_OPERATION_SPEC_DESCRIBE:
                return AclEntry.Operation.DESCRIBE;
            case ACL_OPERATION_SPEC_CLUSTER_ACTION:
                return AclEntry.Operation.CLUSTER_ACTION;
            case ACL_OPERATION_SPEC_DESCRIBE_CONFIGS:
                return AclEntry.Operation.DESCRIBE_CONFIGS;
            case ACL_OPERATION_SPEC_ALTER_CONFIGS:
                return AclEntry.Operation.ALTER_CONFIGS;
            case ACL_OPERATION_SPEC_IDEMPOTENT_WRITE:
                return AclEntry.Operation.IDEMPOTENT_WRITE;
            default:
                throw new IllegalArgumentException("an ACL entry states an operation this host knows");
        }
    }
}
