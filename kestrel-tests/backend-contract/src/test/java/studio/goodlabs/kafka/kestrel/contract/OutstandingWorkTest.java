package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class OutstandingWorkTest {

    @Test
    void workBegunIsOutstandingUntilItFinishes() {
        OutstandingWork work = new OutstandingWork();
        assertThat(work.none()).isTrue();
        work.begin();
        work.begin();
        assertThat(work.none()).isFalse();
        work.finish();
        assertThat(work.none()).as("one piece is still running").isFalse();
        work.finish();
        assertThat(work.none()).isTrue();
    }

    /**
     * The session closes while a timer task is running: the close abandons the count, and the task, which cannot be interrupted,
     * finishes after it. The count stays at zero, so "none outstanding" is true for the closed session and for work begun later.
     */
    @Test
    void aTaskThatFinishesAfterTheSessionClosedDoesNotTakeTheCountBelowZero() {
        OutstandingWork work = new OutstandingWork();
        work.begin(); // the task that is running
        work.abandonAll(); // the session closes
        work.finish(); // the running task ends afterwards

        assertThat(work.none()).as("a closed session owns nothing").isTrue();
        work.begin();
        assertThat(work.none()).as("work begun after that is counted as one, not cancelled by an earlier finish").isFalse();
        work.finish();
        assertThat(work.none()).isTrue();
    }
}
