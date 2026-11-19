package studio.goodlabs.kafka.kestrel.host.internal;

import java.util.Optional;
import studio.goodlabs.kafka.kestrel.application.port.in.FaultState;
import studio.goodlabs.kafka.kestrel.domain.fault.FaultRule;
import studio.goodlabs.kafka.kestrel.domain.fault.Occurrence;
import studio.goodlabs.kafka.kestrel.domain.fault.OccurrenceScope;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestPhase;
import studio.goodlabs.kafka.kestrel.domain.fault.RequestSelector;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleAction;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The mapping between the remote fault messages and the domain's {@link FaultRule} and {@link FaultState} (B5, Proposed).
 * No semantics live here beyond the representation rules of the schema: nothing is defaulted, a rule that does not say what
 * it means is refused {@code INVALID_ARGUMENT} before anything changes, and a wire value this mapping does not know is
 * refused, never read as another one.
 */
final class RemoteFaults {

    private RemoteFaults() {}

    /** The domain rule, or a refusal for anything that does not state a complete rule. */
    static FaultRule toDomain(RemoteProto.FaultRuleSpec spec) {
        try {
            return new FaultRule(
                    new RuleId(spec.getRuleId()), selector(spec.getSelector()), phase(spec.getPhase()), action(spec.getAction(), spec.getPhase()));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid(String.valueOf(bad.getMessage()));
        }
    }

    private static io.grpc.StatusRuntimeException invalid(String hint) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, hint);
    }

    private static RequestSelector selector(RemoteProto.FaultSelector wire) {
        Optional<String> topic = wire.hasTopic() ? Optional.of(wire.getTopic()) : Optional.empty();
        Optional<Integer> partition = wire.hasPartition() ? Optional.of(wire.getPartition()) : Optional.empty();
        return new RequestSelector(
                KafkaApiKey.of(wire.getApiKey()), topic, partition, new Occurrence(wire.getOccurrence(), scope(wire.getScope())));
    }

    private static OccurrenceScope scope(RemoteProto.OccurrenceScope wire) {
        switch (wire) {
            case OCCURRENCE_SCOPE_CLUSTER:
                return OccurrenceScope.CLUSTER;
            case OCCURRENCE_SCOPE_BROKER:
                return OccurrenceScope.BROKER;
            case OCCURRENCE_SCOPE_TOPIC_PARTITION:
                return OccurrenceScope.TOPIC_PARTITION;
            default:
                throw new IllegalArgumentException("the selector must state the scope its occurrence counts in (got " + wire + ")");
        }
    }

    private static RequestPhase phase(RemoteProto.RequestPhase wire) {
        switch (wire) {
            case REQUEST_PHASE_BEFORE_APPLY:
                return RequestPhase.BEFORE_APPLY;
            case REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE:
                return RequestPhase.AFTER_APPLY_BEFORE_RESPONSE;
            case REQUEST_PHASE_BEFORE_SEND:
                return RequestPhase.BEFORE_SEND;
            default:
                throw new IllegalArgumentException("the rule must state the phase its action executes at (got " + wire + ")");
        }
    }

    private static RuleAction action(RemoteProto.FaultAction wire, RemoteProto.RequestPhase phase) {
        switch (wire.getKindCase()) {
            case RETURN_ERROR:
                return new RuleAction.ReturnError(KafkaErrorCode.of(wire.getReturnError().getErrorCode()));
            case DISCONNECT_CONNECTION:
                return new RuleAction.DisconnectConnection();
            case OBSERVE:
                return new RuleAction.Observe();
            default:
                throw new IllegalArgumentException("the rule must state an action this host knows");
        }
    }

    static RemoteProto.FaultState toWire(FaultState state) {
        switch (state) {
            case ARMED:
                return RemoteProto.FaultState.FAULT_STATE_ARMED;
            case MATCHED:
                return RemoteProto.FaultState.FAULT_STATE_MATCHED;
            case APPLIED:
                return RemoteProto.FaultState.FAULT_STATE_APPLIED;
            case DISARMED:
                return RemoteProto.FaultState.FAULT_STATE_DISARMED;
            default:
                throw new IllegalStateException("unmapped fault state " + state);
        }
    }
}
