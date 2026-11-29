// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.contract;

import static org.assertj.core.api.Assertions.assertThat;

import studio.goodlabs.kafka.kestrel.contract.ObservationTraffic.DetailRequest;
import studio.goodlabs.kafka.kestrel.domain.capability.ObservationCapabilities;
import studio.goodlabs.kafka.kestrel.domain.event.RequestDetails;
import studio.goodlabs.kafka.kestrel.domain.event.RequestTopics;
import studio.goodlabs.kafka.kestrel.domain.event.ScenarioEvent;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The topics a Metadata asked about, and the topics and partitions a ListOffsets asked about, are reported on their
 * {@code RequestObserved} (ADR-0006, amendment of #56). Required of a backend that advertises
 * {@link ObservationCapabilities#TOPICS}.
 *
 * <p>The independent evidence is the request itself ({@link DetailRequest#carries()}). A topic that does not exist is
 * named all the same: the request is what is observed, and nothing depends on its answer. Topics named by id are resolved
 * only through the backend's own state and are otherwise reported by the id itself, which the Go tests of the backend prove
 * for a version the contract's client does not write.
 */
public interface RequestTopicsContract extends RequestDetailsFixture {

    @Test
    default void aMetadataCarriesTheTopicsItNamedInWireOrder() {
        assumeAdvertised(ObservationCapabilities.TOPICS);

        RequestTopics topics = detailsOf(DetailRequest.METADATA_TWO_TOPICS).topics()
                .orElseThrow(() -> new AssertionError("a Metadata that names topics reports them"));

        assertThat(topics).isEqualTo(DetailRequest.METADATA_TWO_TOPICS.carries().topics().orElseThrow());
        assertThat(topics.targets()).as("topics only: a Metadata has no partitions")
                .allSatisfy(target -> assertThat(target.partition()).isEmpty());
        assertThat(topics.allTopics()).isFalse();
    }

    @Test
    default void aMetadataForEveryTopicIsToldFromOneForNoTopicAndFromOneThatNamesTopics() {
        assumeAdvertised(ObservationCapabilities.TOPICS);

        List<ScenarioEvent.RequestObserved> observed = observedFor(
                DetailRequest.METADATA_ALL_TOPICS, DetailRequest.METADATA_NO_TOPICS, DetailRequest.METADATA_V0_EMPTY_LIST);

        assertThat(observed.get(0).details().topics()).as("a null topic list asks for every topic")
                .contains(new RequestTopics(true, List.of(), false));
        assertThat(observed.get(1).details().topics()).as("an empty topic list asks for none")
                .contains(new RequestTopics(false, List.of(), false));
        assertThat(observed.get(2).details().topics()).as("in version 0 an empty topic list asks for every topic")
                .contains(new RequestTopics(true, List.of(), false));
    }

    @Test
    default void aListOffsetsCarriesEveryTopicAndPartitionItAskedAbout() {
        assumeAdvertised(ObservationCapabilities.TOPICS);

        RequestTopics topics = detailsOf(DetailRequest.LIST_OFFSETS_THREE_PARTITIONS).topics()
                .orElseThrow(() -> new AssertionError("a ListOffsets reports what it asked about"));

        assertThat(topics).isEqualTo(DetailRequest.LIST_OFFSETS_THREE_PARTITIONS.carries().topics().orElseThrow());
        assertThat(topics.targets()).as("a partition of a topic that does not exist is named all the same")
                .contains(RequestTopics.Target.of("detail-missing", 0));
    }

    @Test
    default void twoRequestsThatNameDifferentTopicsAreDistinguishable() {
        assumeAdvertised(ObservationCapabilities.TOPICS);

        List<ScenarioEvent.RequestObserved> observed =
                observedFor(DetailRequest.METADATA_TWO_TOPICS, DetailRequest.LIST_OFFSETS_THREE_PARTITIONS);

        assertThat(observed.get(0).details().topics()).isNotEqualTo(observed.get(1).details().topics());
    }

    @Test
    default void aRequestOfAnotherApiCarriesNoTopics() {
        assumeAdvertised(ObservationCapabilities.TOPICS);

        List<ScenarioEvent.RequestObserved> observed = observedFor(
                DetailRequest.PRODUCE_ACKS_ALL, DetailRequest.END_TXN_COMMIT, DetailRequest.OFFSET_FETCH_V8_TWO_GROUPS,
                DetailRequest.FIND_COORDINATOR_V4_TWO_GROUPS, DetailRequest.LEAVE_GROUP_V3);

        assertThat(observed).allSatisfy(r -> assertThat(r.details().topics())
                .as("%s reports no topics of this kind (a Produce's partitions are the event's own partitions)", r.api())
                .isEmpty());
    }

    /**
     * A request that names thousands of topics produces a bounded event: a prefix of what was named, at most
     * {@link RequestDetails#MAX_LIST_ENTRIES}, marked truncated, and never a list presented as complete.
     */
    @Test
    default void aMetadataNamingThousandsOfTopicsReportsABoundedPrefixAndSaysItWasCut() {
        assumeAdvertised(ObservationCapabilities.TOPICS);

        RequestTopics topics = detailsOf(DetailRequest.METADATA_MANY_TOPICS).topics()
                .orElseThrow(() -> new AssertionError("a Metadata that names topics reports them, bounded"));

        List<RequestTopics.Target> named = DetailRequest.METADATA_MANY_TOPICS.carries().topics().orElseThrow().targets();
        assertThat(topics.truncated()).as("5000 topics were named and fewer are retained: it says so").isTrue();
        assertThat(topics.completeTargets()).as("a cut list is never offered as complete").isEmpty();
        assertThat(topics.targets()).as("a bounded prefix").isNotEmpty().hasSizeLessThanOrEqualTo(RequestDetails.MAX_LIST_ENTRIES);
        assertThat(topics.targets()).as("the topics retained are the first ones named, none shortened or reordered")
                .isEqualTo(named.subList(0, topics.targets().size()));
    }
}
