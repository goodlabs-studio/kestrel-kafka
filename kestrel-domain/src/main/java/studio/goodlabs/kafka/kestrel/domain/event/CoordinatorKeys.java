// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.event;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * The coordinator keys a {@code FindCoordinator} request carried, read from the request and never inferred
 * (ADR-0006, amendment of #56). A key is a bare string: what it names is the {@code keyType}, which the wire
 * carries from version 1 (0 a consumer group, 1 a transactional id, 2 a share group) and which is reported as the
 * number the wire holds, never as a name a reader would have to trust. A version 0 request has no key type
 * (the only coordinator it can ask for is a group's, but the request does not say so), so the key type is absent
 * for it, and absent is not 0.
 *
 * <p>Version 3 and before name one key, version 4 and later a list: the list is reported in wire order. A request
 * that names more keys than the backend retains, or more than its event size bound allows, reports a prefix and
 * {@code truncated}; {@link #completeKeys()} is then empty and an assertion that needs every key must treat that
 * as "cannot decide", never as "none".
 */
public record CoordinatorKeys(OptionalInt keyType, List<String> keys, boolean truncated) {

    /** The key type of a consumer group coordinator lookup. */
    public static final int GROUP = 0;

    /** The key type of a transaction coordinator lookup. */
    public static final int TRANSACTION = 1;

    public CoordinatorKeys {
        Objects.requireNonNull(keyType, "keyType");
        keys = List.copyOf(keys);
    }

    /** The keys, only if the list is complete; empty means "cannot decide", never "none". */
    public Optional<List<String>> completeKeys() {
        return truncated ? Optional.empty() : Optional.of(keys);
    }
}
