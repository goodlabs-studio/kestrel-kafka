package studio.goodlabs.kafka.kestrel.domain.fault;

import java.util.Objects;

/** The {@code nth} (1-based) matching request within {@code scope}. */
public record Occurrence(int nth, OccurrenceScope scope) {

    public Occurrence {
        if (nth < 1) {
            throw new IllegalArgumentException("occurrence is 1-based: " + nth);
        }
        Objects.requireNonNull(scope, "scope");
    }
}
