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
    void aGroupIsSelectedByItsExactIdAndIsNeverBlank() {
        RequestSelector selector = RequestSelector.ofGroup(KnownKafkaIds.OFFSET_COMMIT, "g1", THIRD);

        assertThat(selector.group()).contains("g1");
        assertThat(selector.topic()).isEmpty();
        assertThatThrownBy(() -> RequestSelector.ofGroup(KnownKafkaIds.OFFSET_COMMIT, " ", THIRD))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aSelectorWithoutAGroupSelectsEveryGroup() {
        assertThat(RequestSelector.of(KnownKafkaIds.OFFSET_COMMIT, "orders", 0, THIRD).group()).isEmpty();
    }

    @Test
    void fullySpecifiedSelectorIsBuiltByFactory() {
        RequestSelector selector = RequestSelector.of(KnownKafkaIds.PRODUCE, "orders", 0, THIRD);

        assertThat(selector.topic()).contains("orders");
        assertThat(selector.partition()).contains(0);
    }
}
