// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.state;

import java.util.Objects;

/**
 * The three things a backend can say to a state query, kept distinct (#62): it has the state
 * ({@link Present}), it cannot answer this particular question ({@link Unsupported}: the kind is
 * advertised but not for this input, for example a group type it does not model), or it could but cannot
 * now ({@link Unavailable}: a transition, a timeout, a lost source; retrying may help). An absent entry
 * inside a {@link Present} value (no commit for a partition) is a fact and stays absent, never defaulted.
 * Neither of the other two is ever a pass, and neither is ever converted into the other.
 */
public sealed interface StateAnswer {

    record Present(StateValue value) implements StateAnswer {
        public Present {
            Objects.requireNonNull(value, "value");
        }
    }

    record Unsupported(String reason) implements StateAnswer {
        public Unsupported {
            Objects.requireNonNull(reason, "reason");
        }
    }

    record Unavailable(String reason) implements StateAnswer {
        public Unavailable {
            Objects.requireNonNull(reason, "reason");
        }
    }
}
