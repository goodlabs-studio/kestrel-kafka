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
 * No semantics live here beyond the representation rules of the schema: nothing is defaulted (an api key or an error code
 * that is not set is refused, because 0 is a real value), a rule that does not say what it means is refused
 * {@code INVALID_ARGUMENT} before anything changes, and a value this host does not know (a phase or a scope newer than
 * this schema) is refused {@code UNSUPPORTED}, never read as another one.
 */
final class RemoteFaults {

    private RemoteFaults() {}

    /** The domain rule, or a refusal for anything that does not state a complete rule this host knows. */
    static FaultRule toDomain(RemoteProto.FaultRuleSpec spec) {
        try {
            if (!spec.hasSelector()) {
                throw new IllegalArgumentException("the rule must state its selector");
            }
            RequestPhase phase = phase(spec.getPhase(), spec.getPhaseValue());
            return new FaultRule(new RuleId(spec.getRuleId()), selector(spec.getSelector()), phase, action(spec.getAction(), phase));
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw invalid(String.valueOf(bad.getMessage()));
        }
    }

    private static io.grpc.StatusRuntimeException invalid(String hint) {
        return RemoteErrors.refusal(RemoteProto.ErrorKind.ERROR_KIND_INVALID_ARGUMENT, hint);
    }

    private static RequestSelector selector(RemoteProto.FaultSelector wire) {
        if (!wire.hasApiKey()) {
            throw new IllegalArgumentException("the selector must state its api key (0 is Produce, so not set is not 0)");
        }
        Optional<String> topic = wire.hasTopic() ? Optional.of(wire.getTopic()) : Optional.empty();
        Optional<Integer> partition = wire.hasPartition() ? Optional.of(wire.getPartition()) : Optional.empty();
        return new RequestSelector(
                KafkaApiKey.of(wire.getApiKey()), topic, partition,
                new Occurrence(wire.getOccurrence(), scope(wire.getScope(), wire.getScopeValue())));
    }

    private static OccurrenceScope scope(RemoteProto.OccurrenceScope wire, int number) {
        switch (wire) {
            case OCCURRENCE_SCOPE_CLUSTER:
                return OccurrenceScope.CLUSTER;
            case OCCURRENCE_SCOPE_BROKER:
                return OccurrenceScope.BROKER;
            case OCCURRENCE_SCOPE_TOPIC_PARTITION:
                return OccurrenceScope.TOPIC_PARTITION;
            case UNRECOGNIZED:
                throw RemoteErrors.unsupportedFeatures(java.util.List.of("fault.selector.scope." + number));
            default:
                throw new IllegalArgumentException("the selector must state the scope its occurrence counts in");
        }
    }

    private static RequestPhase phase(RemoteProto.RequestPhase wire, int number) {
        switch (wire) {
            case REQUEST_PHASE_BEFORE_APPLY:
                return RequestPhase.BEFORE_APPLY;
            case REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE:
                return RequestPhase.AFTER_APPLY_BEFORE_RESPONSE;
            case REQUEST_PHASE_BEFORE_SEND:
                return RequestPhase.BEFORE_SEND;
            case UNRECOGNIZED:
                throw RemoteErrors.unsupportedFeatures(java.util.List.of("fault.phase." + number));
            default:
                throw new IllegalArgumentException("the rule must state the phase its action executes at");
        }
    }

    private static RuleAction action(RemoteProto.FaultAction wire, RequestPhase phase) {
        switch (wire.getKindCase()) {
            case RETURN_ERROR:
                if (!wire.getReturnError().hasErrorCode()) {
                    throw new IllegalArgumentException("an error action must state its error code (0 is a real code, so not set is not 0)");
                }
                return new RuleAction.ReturnError(KafkaErrorCode.of(wire.getReturnError().getErrorCode()));
            case DISCONNECT_CONNECTION:
                return new RuleAction.DisconnectConnection();
            case OBSERVE:
                if (phase != RequestPhase.BEFORE_APPLY) {
                    throw new IllegalArgumentException("an observe rule counts a match as the request arrives: its phase is before apply");
                }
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
