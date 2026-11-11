package studio.goodlabs.kafka.kestrel.domain.fault;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.kafka.KnownKafkaIds;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class RequestSelectorTest {

    private static final Occurrence THIRD = new Occurrence(3, OccurrenceScope.TOPIC_PARTITION);

    @Test
    void partitionRequiresTopic() {
        assertThatThrownBy(() ->
                        new RequestSelector(KnownKafkaIds.PRODUCE, Optional.empty(), Optional.of(0), THIRD))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void occurrenceIsOneBased() {
        assertThatThrownBy(() -> new Occurrence(0, OccurrenceScope.CLUSTER))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fullySpecifiedSelectorIsBuiltByFactory() {
        RequestSelector selector = RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, THIRD);

        assertThat(selector.topic()).contains("orders");
        assertThat(selector.partition()).contains(0);
    }
}
