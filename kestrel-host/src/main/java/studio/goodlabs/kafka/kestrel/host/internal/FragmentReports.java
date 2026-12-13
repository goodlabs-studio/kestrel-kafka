// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The typed claims one receipt of a bound consumer carries, whichever family they belong to: every family decodes the fragment it is reported in with the decoder it
 * has for a whole completion, so a receipt is admitted by the one contract and a family has no separate wire path for being reported one action at a time.
 */
final class FragmentReports {
    private FragmentReports() {}

    static List<WorkloadObservations> decode(RemoteProto.ActorWorkload plan, RemoteProto.ActorCompletionReport fragment) {
        var claims = new ArrayList<Optional<? extends WorkloadObservations>>();
        claims.add(ControlLaneReports.domain(fragment));
        claims.add(ActorReadReports.domain(plan, fragment));
        claims.add(ClientOperationReports.decode(fragment));
        claims.add(ProtocolExchangeReports.domain(plan, fragment));
        claims.add(NativeConsumerReports.domain(fragment));
        claims.add(PartitionedOffsetReports.domain(fragment));
        claims.add(CoordinatorReports.domain(fragment));
        claims.add(NamedLogReadReports.decode(plan, fragment));
        claims.add(ProducerOutcomeReports.domain(fragment));
        claims.add(ProducerOutcomeReports.identities(fragment));
        claims.add(BatchOffsetReports.domain(fragment));
        claims.add(ActorWireReports.domain(plan, fragment));
        claims.add(TopicIncarnationReports.domain(fragment));
        claims.add(ExternalNativeReports.runtimeDomain(fragment));
        claims.add(ExternalNativeReports.domain(fragment));
        claims.add(ControllerReports.domain(fragment));
        claims.add(LeaderEpochReports.domain(fragment));
        claims.add(OffsetDepartureReports.domain(fragment));
        claims.add(OutstandingRequestReports.domain(fragment));
        claims.add(OverlappingInitReports.domain(fragment));
        claims.add(KeyedReports.domain(fragment));
        claims.add(ScopedTopicReports.domain(fragment));
        claims.add(ProtocolProbeReports.domain(fragment));
        claims.add(ShareCoordinatorReports.domain(fragment));
        claims.add(TransactionResolutionReports.domain(fragment));
        claims.add(WireAcksReports.domain(fragment));
        claims.add(BatchProduceReports.domain(fragment));
        var decoded = new ArrayList<WorkloadObservations>();
        for (var claim : claims) claim.ifPresent(decoded::add);
        return decoded;
    }

    /**
     * Whether a receipt carries one of the legacy observations that no family decodes (the values, records, acknowledgements and revocations an actor reported as a whole):
     * a receipt reports through the typed families only, never through a representation the host would ignore.
     */
    static boolean carriesUndecoded(RemoteProto.ActorCompletionReport fragment) {
        for (var observation : fragment.getActorsList())
            if (observation.getValuesCount() != 0 || observation.getRecordsCount() != 0 || observation.getAcknowledgementsCount() != 0 || observation.getRevocationsCount() != 0) return true;
        return false;
    }
}
