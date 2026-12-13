// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.scenario;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import studio.goodlabs.kafka.kestrel.domain.assertion.*;
import studio.goodlabs.kafka.kestrel.domain.identity.ActionId;

/**
 * The receipts a consumer reported one action at a time, as the typed claims of a plan: which actions they name and how the claims of the same family that
 * arrived separately become the one claim of that family the rest of the engine reads ({@link ActorReportContract#admit} admits a prefix of a plan; the whole
 * of what was reported is a completion, {@link ActorReportContract#validateJava}).
 */
public final class ReportedReceipts {
    private ReportedReceipts() {}

    private static <T> List<T> all(List<? extends WorkloadObservations> parts, Class<? extends WorkloadObservations> type, Function<WorkloadObservations, List<T>> list) {
        var result = new ArrayList<T>();
        for (var part : parts) if (type.isInstance(part)) result.addAll(list.apply(part));
        return result;
    }

    private static <T> Set<ActionId> ids(List<T> receipts, Function<T, ActionId> action) {
        var result = new LinkedHashSet<ActionId>();
        for (var receipt : receipts) result.add(action.apply(receipt));
        return result;
    }

    /**
     * The actions whose receipts this claim holds, by the identity each receipt names. A window of a log read against a named witness names the witness
     * and no action; a claim that is no receipt of an action names none.
     */
    public static Set<ActionId> actions(WorkloadObservations claim) {
        var result = new LinkedHashSet<ActionId>();
        if (claim instanceof ActorReadReport r) result.addAll(ids(r.reads(), ActorReadReport.Read::action));
        else if (claim instanceof ActorWireReport r) result.addAll(ids(r.responses(), ActorWireReport.Response::action));
        else if (claim instanceof ApiVersionReport r) result.addAll(ids(r.probes(), ApiVersionReport.Probe::action));
        else if (claim instanceof BatchOffsetFetchReport r) result.addAll(ids(r.receipts(), BatchOffsetFetchReport.Receipt::action));
        else if (claim instanceof BatchProduceReport r) result.addAll(ids(r.receipts(), BatchProduceReport.Receipt::action));
        else if (claim instanceof ClientOperationReport r) result.addAll(ids(r.receipts(), ClientOperationReport.Receipt::action));
        else if (claim instanceof ControlLaneReport r) result.addAll(ids(r.receipts(), ControlLaneReport.Receipt::action));
        else if (claim instanceof ControllerExchangeReport r) result.addAll(ids(r.receipts(), ControllerExchangeReport.Receipt::action));
        else if (claim instanceof CoordinatorDiscoveryReport r) {
            result.addAll(ids(r.lookups(), CoordinatorDiscoveryReport.Lookup::action));
            result.addAll(ids(r.inits(), CoordinatorDiscoveryReport.Init::action));
            result.addAll(ids(r.groupBindings(), CoordinatorDiscoveryReport.GroupBinding::action));
        } else if (claim instanceof ExternalNativeReport r) result.addAll(ids(r.receipts(), ExternalNativeReport.Receipt::action));
        else if (claim instanceof KeyedBatchReport r) result.addAll(ids(r.receipts(), KeyedBatchReport.Receipt::action));
        else if (claim instanceof LeaderEpochReport r) {
            result.addAll(ids(r.captures(), LeaderEpochReport.Capture::action));
            result.addAll(ids(r.queries(), LeaderEpochReport.Query::action));
        } else if (claim instanceof NativeConsumerReport r) result.addAll(ids(r.receipts(), NativeConsumerReport.Receipt::action));
        else if (claim instanceof NativeProducerIdentityReport r) result.addAll(ids(r.observations(), NativeProducerIdentityReport.Observation::action));
        else if (claim instanceof OffsetDepartureReport r) result.addAll(ids(r.receipts(), OffsetDepartureReport.Receipt::action));
        else if (claim instanceof OutstandingRequestReport r) {
            result.addAll(ids(r.members(), OutstandingRequestReport.Member::action));
            result.addAll(ids(r.raw(), OutstandingRequestReport.Raw::action));
        } else if (claim instanceof OverlappingInitReport r) {
            result.addAll(ids(r.inits(), OverlappingInitReport.Init::action));
            result.addAll(ids(r.probes(), OverlappingInitReport.Probe::action));
        } else if (claim instanceof PartitionedOffsetReport r) result.addAll(ids(r.receipts(), PartitionedOffsetReport.Receipt::action));
        else if (claim instanceof ProducerOutcomeReport r) result.addAll(ids(r.receipts(), ProducerOutcomeReport.Receipt::action));
        else if (claim instanceof ProtocolExchangeReport r) result.addAll(ids(r.receipts(), ProtocolExchangeReport.Receipt::action));
        else if (claim instanceof ProtocolProbeReport r) result.addAll(ids(r.receipts(), ProtocolProbeReport.Receipt::action));
        else if (claim instanceof ScopedTopicReport r) result.addAll(ids(r.receipts(), ScopedTopicReport.Receipt::action));
        else if (claim instanceof ShareCoordinatorReport r) result.addAll(ids(r.receipts(), ShareCoordinatorReport.Receipt::action));
        else if (claim instanceof WireAcksReport r) result.addAll(ids(r.receipts(), WireAcksReport.Receipt::action));
        else if (claim instanceof TopicIdFetchReport r) result.addAll(ids(r.receipts(), TopicIdFetchReport.Receipt::action));
        else if (claim instanceof TransactionResolutionReport r) {
            result.addAll(ids(r.resolutions(), TransactionResolutionReport.Resolution::action));
            result.addAll(ids(r.recoveries(), TransactionResolutionReport.Recovery::action));
        }
        return result;
    }

    /**
     * The claims of each family that arrived separately, one action at a time, as one claim per family, in the order each family first appeared.
     * A claim that is no receipt family (the log windows named by a witness are one) is concatenated like the others.
     */
    public static List<WorkloadObservations> merge(List<? extends WorkloadObservations> parts) {
        var families = new LinkedHashMap<Class<?>, List<WorkloadObservations>>();
        for (var part : parts) families.computeIfAbsent(part.getClass(), c -> new ArrayList<>()).add(part);
        var merged = new ArrayList<WorkloadObservations>();
        for (var family : families.values()) merged.add(family.size() == 1 ? family.get(0) : combine(family));
        return List.copyOf(merged);
    }

    @SuppressWarnings("unchecked")
    private static WorkloadObservations combine(List<WorkloadObservations> parts) {
        var type = parts.get(0).getClass();
        if (type == ActorReadReport.class) return new ActorReadReport(all(parts, type, p -> ((ActorReadReport) p).reads()));
        if (type == ActorWireReport.class) return new ActorWireReport(all(parts, type, p -> ((ActorWireReport) p).responses()));
        if (type == ApiVersionReport.class) return new ApiVersionReport(all(parts, type, p -> ((ApiVersionReport) p).probes()));
        if (type == BatchOffsetFetchReport.class) return new BatchOffsetFetchReport(all(parts, type, p -> ((BatchOffsetFetchReport) p).receipts()));
        if (type == BatchProduceReport.class) return new BatchProduceReport(all(parts, type, p -> ((BatchProduceReport) p).receipts()));
        if (type == ClientOperationReport.class) return new ClientOperationReport(all(parts, type, p -> ((ClientOperationReport) p).receipts()));
        if (type == ControlLaneReport.class) return new ControlLaneReport(all(parts, type, p -> ((ControlLaneReport) p).receipts()));
        if (type == ControllerExchangeReport.class) return new ControllerExchangeReport(all(parts, type, p -> ((ControllerExchangeReport) p).receipts()));
        if (type == CoordinatorDiscoveryReport.class) return new CoordinatorDiscoveryReport(all(parts, type, p -> ((CoordinatorDiscoveryReport) p).lookups()),
                all(parts, type, p -> ((CoordinatorDiscoveryReport) p).inits()), all(parts, type, p -> ((CoordinatorDiscoveryReport) p).groupBindings()));
        if (type == ExternalNativeReport.class) return new ExternalNativeReport(all(parts, type, p -> ((ExternalNativeReport) p).receipts()));
        if (type == KeyedBatchReport.class) return new KeyedBatchReport(all(parts, type, p -> ((KeyedBatchReport) p).receipts()));
        if (type == LeaderEpochReport.class) return new LeaderEpochReport(all(parts, type, p -> ((LeaderEpochReport) p).captures()), all(parts, type, p -> ((LeaderEpochReport) p).queries()));
        if (type == NamedLogReadReport.class) return new NamedLogReadReport(all(parts, type, p -> ((NamedLogReadReport) p).reads()));
        if (type == NativeConsumerReport.class) return new NativeConsumerReport(all(parts, type, p -> ((NativeConsumerReport) p).receipts()));
        if (type == NativeProducerIdentityReport.class) return new NativeProducerIdentityReport(all(parts, type, p -> ((NativeProducerIdentityReport) p).observations()));
        if (type == OffsetDepartureReport.class) return new OffsetDepartureReport(all(parts, type, p -> ((OffsetDepartureReport) p).receipts()));
        if (type == OutstandingRequestReport.class) return new OutstandingRequestReport(all(parts, type, p -> ((OutstandingRequestReport) p).members()), all(parts, type, p -> ((OutstandingRequestReport) p).raw()));
        if (type == OverlappingInitReport.class) return new OverlappingInitReport(all(parts, type, p -> ((OverlappingInitReport) p).inits()), all(parts, type, p -> ((OverlappingInitReport) p).probes()));
        if (type == PartitionedOffsetReport.class) return new PartitionedOffsetReport(all(parts, type, p -> ((PartitionedOffsetReport) p).receipts()));
        if (type == ProducerOutcomeReport.class) return new ProducerOutcomeReport(all(parts, type, p -> ((ProducerOutcomeReport) p).receipts()));
        if (type == ProtocolExchangeReport.class) return new ProtocolExchangeReport(all(parts, type, p -> ((ProtocolExchangeReport) p).receipts()));
        if (type == ProtocolProbeReport.class) return new ProtocolProbeReport(all(parts, type, p -> ((ProtocolProbeReport) p).receipts()));
        if (type == ScopedTopicReport.class) return new ScopedTopicReport(all(parts, type, p -> ((ScopedTopicReport) p).receipts()));
        if (type == ShareCoordinatorReport.class) return new ShareCoordinatorReport(all(parts, type, p -> ((ShareCoordinatorReport) p).receipts()));
        if (type == WireAcksReport.class) return new WireAcksReport(all(parts, type, p -> ((WireAcksReport) p).receipts()));
        if (type == TopicIdFetchReport.class) return new TopicIdFetchReport(all(parts, type, p -> ((TopicIdFetchReport) p).receipts()));
        if (type == TransactionResolutionReport.class) return new TransactionResolutionReport(all(parts, type, p -> ((TransactionResolutionReport) p).resolutions()), all(parts, type, p -> ((TransactionResolutionReport) p).recoveries()));
        throw new IllegalArgumentException("a report of a family that is not reported one action at a time: " + type.getSimpleName());
    }
}
