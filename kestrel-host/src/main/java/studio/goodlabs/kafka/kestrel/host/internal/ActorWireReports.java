// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ActorWireReport;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWireAdmission;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The wire form of the exact-wire responses a client reports for a typed plan (feature scenario.actor-wire-response.v1, #455). Admission is
 * the one the Java embedding applies ({@link ActorWireAdmission}); whether the received codes and offset are the declared ones is judged by
 * the domain oracle.
 */
final class ActorWireReports {
    static final String FEATURE = "scenario.actor-wire-response.v1";

    private ActorWireReports() {}

    /** Whether the action's response is answered by this family: not Fetch v13 or v16, which have their own receipts. */
    static boolean isWire(RemoteProto.ActorAction action) {
        return action.hasWireProduce() || action.hasWireListOffset() || action.hasGroupExchange() || action.hasTransactionExchange()
                || action.hasEstablishRouting()
                || action.hasWirePartitionRead() && action.getWirePartitionRead().getVersion() != 13 && action.getWirePartitionRead().getVersion() != 16;
    }

    private static ActorWireReport.Kind kind(RemoteProto.ActorWireKind wire) {
        return switch (wire) {
            case ACTOR_WIRE_KIND_PRODUCE -> ActorWireReport.Kind.PRODUCE;
            case ACTOR_WIRE_KIND_LIST_OFFSET -> ActorWireReport.Kind.LIST_OFFSET;
            case ACTOR_WIRE_KIND_PARTITION_READ -> ActorWireReport.Kind.PARTITION_READ;
            case ACTOR_WIRE_KIND_GROUP -> ActorWireReport.Kind.GROUP;
            case ACTOR_WIRE_KIND_TRANSACTION -> ActorWireReport.Kind.TRANSACTION;
            case ACTOR_WIRE_KIND_ROUTING -> ActorWireReport.Kind.ROUTING;
            default -> throw new IllegalArgumentException("the wire response kind is not stated");
        };
    }

    private static RemoteProto.ActorWireKind wireKind(ActorWireReport.Kind kind) {
        return switch (kind) {
            case PRODUCE -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PRODUCE;
            case LIST_OFFSET -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_LIST_OFFSET;
            case PARTITION_READ -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_PARTITION_READ;
            case GROUP -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_GROUP;
            case TRANSACTION -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_TRANSACTION;
            case ROUTING -> RemoteProto.ActorWireKind.ACTOR_WIRE_KIND_ROUTING;
        };
    }

    /** The domain report and its admission against the plan, or empty when the client reported no response. Malformed is an invalid argument. */
    static Optional<ActorWireReport> domain(RemoteProto.ActorWorkload plan, RemoteProto.ActorCompletionReport report) {
        var responses = new ArrayList<ActorWireReport.Response>();
        try {
            for (var wire : report.getWireResponsesList()) {
                responses.add(new ActorWireReport.Response(wire.getActionOrdinal(), kind(wire.getKind()), wire.getErrorCodesList(),
                        wire.hasOffset() ? OptionalLong.of(wire.getOffset()) : OptionalLong.empty()));
            }
            var actions = ReportActions.select(plan, ActorWireReports::isWire);
            ActorWireAdmission.validate(actions, responses);
            return responses.isEmpty() ? Optional.empty() : Optional.of(new ActorWireReport(responses));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, "invalid actor wire response report: " + bad.getMessage());
        }
    }

    static RemoteProto.ActorWireObservation.Builder encode(ActorWireReport.Response response) {
        var wire = RemoteProto.ActorWireObservation.newBuilder().setActionOrdinal(response.ordinal()).setKind(wireKind(response.kind()))
                .addAllErrorCodes(response.errors());
        response.offset().ifPresent(wire::setOffset);
        return wire;
    }

    static RemoteProto.ActorWireAssertion assertion(ActorWireOracle oracle) {
        var wire = RemoteProto.ActorWireAssertion.newBuilder();
        for (var expected : oracle.responses()) {
            var e = RemoteProto.ActorWireExpectation.newBuilder().setActionOrdinal(expected.ordinal()).setKind(wireKind(expected.kind()))
                    .setMatch(switch (expected.match()) {
                        case EXACT -> RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_EXACT;
                        case NONZERO -> RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_NONZERO;
                        case ANY -> RemoteProto.ActorWireMatch.ACTOR_WIRE_MATCH_ANY;
                    }).addAllErrorCodes(expected.errors());
            expected.offset().ifPresent(e::setOffset);
            wire.addResponses(e);
        }
        return wire.build();
    }

    static ActorWireOracle oracle(RemoteProto.ActorWireAssertion wire) {
        var responses = new ArrayList<ActorWireOracle.Expected>();
        for (var e : wire.getResponsesList()) {
            var match = switch (e.getMatch()) {
                case ACTOR_WIRE_MATCH_EXACT -> ActorWireOracle.Match.EXACT;
                case ACTOR_WIRE_MATCH_NONZERO -> ActorWireOracle.Match.NONZERO;
                case ACTOR_WIRE_MATCH_ANY -> ActorWireOracle.Match.ANY;
                default -> throw new IllegalArgumentException("the wire response match is not stated");
            };
            List<Integer> errors = e.getErrorCodesList();
            responses.add(new ActorWireOracle.Expected(e.getActionOrdinal(), kind(e.getKind()), match, errors,
                    e.hasOffset() ? OptionalLong.of(e.getOffset()) : OptionalLong.empty()));
        }
        return new ActorWireOracle(responses);
    }
}
