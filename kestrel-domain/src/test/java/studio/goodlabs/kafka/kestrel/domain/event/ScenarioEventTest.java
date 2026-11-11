package studio.goodlabs.kafka.kestrel.domain.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ScenarioEventTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void ruleArmedIsRuleLevelAndHasNoRequest() {
        ScenarioEvent.RuleArmed armed =
                new ScenarioEvent.RuleArmed(new EventId("e1"), 0, NOW, new RuleId("r1"), Optional.empty());

        assertThat(armed.ruleId()).isEqualTo(new RuleId("r1"));
        assertThat(ScenarioEvent.RuleArmed.class.getRecordComponents())
                .extracting(component -> component.getName())
                .doesNotContain("requestId");
    }

    @Test
    void eventCannotCauseItself() {
        assertThatThrownBy(() -> new ScenarioEvent.ConnectionClosed(
                        new EventId("e1"), 1, NOW, Optional.empty(), Optional.of(new EventId("e1"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void sequenceIsNonNegative() {
        assertThatThrownBy(() -> new ScenarioEvent.ConnectionClosed(
                        new EventId("e1"), -1, NOW, Optional.empty(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
