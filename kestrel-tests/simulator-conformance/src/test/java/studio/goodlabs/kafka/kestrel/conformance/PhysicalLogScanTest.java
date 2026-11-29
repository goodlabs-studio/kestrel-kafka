// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan.Entry;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan.Isolation;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan.Range;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan.Result;
import studio.goodlabs.kafka.kestrel.conformance.PhysicalLogScan.Verdict;

/** What a scan may and may not establish. Nothing here needs Docker. */
class PhysicalLogScanTest {

    private static final TopicPartition T0 = new TopicPartition("t", 0);

    private static Entry entry(long offset, String id) {
        return new Entry("t", 0, offset, id);
    }

    private static Result result(long reached, long high, Entry... entries) {
        return PhysicalLogScan.of(Isolation.PHYSICAL_APPEND, List.of(new Range("t", 0, 0, high)), Map.of(T0, reached), List.of(entries));
    }

    @Test
    void aScanThatReachedTheHighBoundIsCompleteAndEstablishesUniquenessAndNoLoss() {
        Result scan = result(3, 3, entry(0, "a"), entry(1, "b"), entry(2, "c"));
        assertThat(scan.complete()).isTrue();
        assertThat(scan.uniqueness()).isEqualTo(Verdict.ESTABLISHED);
        assertThat(scan.noLoss(List.of("a", "b", "c"))).isEqualTo(Verdict.ESTABLISHED);
        assertThat(scan.offsetsStrictlyIncreasing()).isEqualTo(Verdict.ESTABLISHED);
    }

    @Test
    void aPartialScanEstablishesNeitherUniquenessNorAbsenceOfLossAndSaysWhatIsMissing() {
        Result scan = result(2, 5, entry(0, "a"), entry(1, "b"));
        assertThat(scan.complete()).isFalse();
        assertThat(scan.missing()).containsExactly(new Range("t", 0, 2, 5));
        assertThat(scan.diagnostics()).singleElement().asString().contains("t-0").contains("[2, 5)");
        assertThat(scan.uniqueness()).isEqualTo(Verdict.UNDECIDED);
        assertThat(scan.noLoss(List.of("a", "b"))).isEqualTo(Verdict.UNDECIDED);
        assertThat(scan.offsetsStrictlyIncreasing()).isEqualTo(Verdict.UNDECIDED);
    }

    @Test
    void aRangeNeverStartedIsMissingInFullAndAMissingPartitionIsNotSilentlyComplete() {
        Result scan = PhysicalLogScan.of(Isolation.PHYSICAL_APPEND,
                List.of(new Range("t", 0, 0, 2), new Range("t", 1, 0, 2)), Map.of(T0, 2L), List.of(entry(0, "a"), entry(1, "b")));
        assertThat(scan.missing()).containsExactly(new Range("t", 1, 0, 2));
        assertThat(scan.uniqueness()).isEqualTo(Verdict.UNDECIDED);
    }

    @Test
    void aDuplicateInACompleteScanIsViolatedAndNamesEveryPlaceItOccurs() {
        Result scan = result(4, 4, entry(0, "a"), entry(1, "b"), entry(2, "a"), entry(3, "c"));
        assertThat(scan.uniqueness()).isEqualTo(Verdict.VIOLATED);
        assertThat(scan.duplicates()).containsOnlyKeys("a");
        assertThat(scan.duplicates().get("a")).extracting(Entry::offset).containsExactly(0L, 2L);
    }

    @Test
    void aMissingRecordInACompleteScanIsLossButOnlyBecauseTheScanWasComplete() {
        Result scan = result(2, 2, entry(0, "a"), entry(1, "b"));
        assertThat(scan.noLoss(List.of("a", "b", "c"))).isEqualTo(Verdict.VIOLATED);
        assertThat(scan.lost(List.of("a", "b", "c"))).containsExactly("c");
    }

    @Test
    void offsetsThatAreNotContiguousDoNotMakeTheScanIncompleteOrCountAsRecords() {
        // offset 2 holds a transaction marker no consumer is shown; the position still reaches 4
        Result scan = result(4, 4, entry(0, "a"), entry(1, "b"), entry(3, "c"));
        assertThat(scan.complete()).isTrue();
        assertThat(scan.entries()).hasSize(3);
        assertThat(scan.noLoss(List.of("a", "b", "c"))).isEqualTo(Verdict.ESTABLISHED);
        assertThat(scan.uniqueness()).isEqualTo(Verdict.ESTABLISHED);
    }

    @Test
    void aRecordReadBeyondTheRequiredRangeIsNotEvidenceAboutIt() {
        Result scan = result(2, 2, entry(0, "a"), entry(1, "b"), entry(5, "a"));
        assertThat(scan.uniqueness()).isEqualTo(Verdict.ESTABLISHED);
    }

    @Test
    void anOutOfOrderOffsetIsViolated() {
        Result scan = result(3, 3, entry(0, "a"), entry(2, "b"), entry(1, "c"));
        assertThat(scan.offsetsStrictlyIncreasing()).isEqualTo(Verdict.VIOLATED);
    }

    @Test
    void increasingOffsetsDoNotShowThatTheLogicalRecordsWereAppendedInTheirOrder() {
        // the scan is perfectly ordered by offset, but the records are c, b, a: the reverse of what was sent
        Result scan = result(3, 3, entry(0, "c"), entry(1, "b"), entry(2, "a"));
        assertThat(scan.offsetsStrictlyIncreasing()).isEqualTo(Verdict.ESTABLISHED);
        assertThat(scan.logicalOrder("t", 0, List.of("a", "b", "c"))).isEqualTo(Verdict.VIOLATED);
    }

    @Test
    void theLogicalOrderIsEstablishedForTheExpectedSequenceAndIgnoresWhatIsMissingOrNotExpected() {
        Result scan = result(5, 5, entry(0, "a"), entry(1, "x"), entry(2, "c"), entry(4, "d"));
        assertThat(scan.logicalOrder("t", 0, List.of("a", "b", "c", "d"))).isEqualTo(Verdict.ESTABLISHED);
        assertThat(scan.noLoss(List.of("a", "b", "c", "d"))).isEqualTo(Verdict.VIOLATED);
    }

    @Test
    void theLogicalOrderOfAPartialScanIsUndecided() {
        Result scan = result(2, 5, entry(0, "b"), entry(1, "a"));
        assertThat(scan.logicalOrder("t", 0, List.of("a", "b"))).isEqualTo(Verdict.UNDECIDED);
    }

    @Test
    void theIsolationLevelIsPartOfTheEvidence() {
        Result physical = result(1, 1, entry(0, "a"));
        Result visible = PhysicalLogScan.of(Isolation.COMMITTED_VISIBILITY, physical.required(), physical.covered(), physical.entries());
        assertThat(physical.isolation()).isNotEqualTo(visible.isolation());
    }

    @Test
    void aRangeMustBeBoundedAndOrdered() {
        assertThatThrownBy(() -> new Range("t", 0, 5, 2)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Range("t", 0, -1, 2)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void identitiesStayStructuredAndAreNotParsedFromAString() {
        Entry e = new Entry("orders", 3, 17, "k-9");
        assertThat(e.topic()).isEqualTo("orders");
        assertThat(e.partition()).isEqualTo(3);
        assertThat(e.offset()).isEqualTo(17);
        assertThat(e.logicalId()).isEqualTo("k-9");
    }

    @Test
    void aMechanismCannotBeUsedToClaimMoreThanItExercised() {
        assertThat(InjectionMechanism.CLIENT_SIDE.canEstablish(InjectionMechanism.Claim.BROKER_ORIGINATED_ERROR)).isFalse();
        assertThat(InjectionMechanism.CLIENT_SIDE.canEstablish(InjectionMechanism.Claim.ERROR_RESPONSE_REACHED_CLIENT_ON_THE_WIRE)).isFalse();
        assertThat(InjectionMechanism.CLIENT_SIDE.canEstablish(InjectionMechanism.Claim.RESPONSE_LOST_ON_THE_WIRE)).isFalse();
        assertThat(InjectionMechanism.CLIENT_SIDE.canEstablish(InjectionMechanism.Claim.CLIENT_RETRY_PATH_EXERCISED)).isTrue();
        assertThat(InjectionMechanism.SYNTHETIC_BROKER_RESPONSE.canEstablish(InjectionMechanism.Claim.BROKER_ORIGINATED_ERROR)).isFalse();
        assertThat(InjectionMechanism.SYNTHETIC_BROKER_RESPONSE.canEstablish(InjectionMechanism.Claim.ERROR_RESPONSE_REACHED_CLIENT_ON_THE_WIRE)).isTrue();
        assertThat(InjectionMechanism.WIRE_LOSS.canEstablish(InjectionMechanism.Claim.RESPONSE_LOST_ON_THE_WIRE)).isTrue();
        assertThat(InjectionMechanism.BROKER_STATE.canEstablish(InjectionMechanism.Claim.BROKER_ORIGINATED_ERROR)).isTrue();
        assertThat(InjectionMechanism.NONE.canEstablish(InjectionMechanism.Claim.CLIENT_RETRY_PATH_EXERCISED)).isFalse();
    }
}
