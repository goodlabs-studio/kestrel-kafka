// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.definition.internal;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.OptionalInt;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.OptionalLong;
import java.util.function.UnaryOperator;
import studio.goodlabs.kafka.kestrel.domain.assertion.Assertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.KeyedLogOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.AssertionResult;
import studio.goodlabs.kafka.kestrel.domain.assertion.Comparison;
import studio.goodlabs.kafka.kestrel.domain.assertion.KafkaWorkloadReport;
import studio.goodlabs.kafka.kestrel.domain.assertion.WorkloadObservations;
import studio.goodlabs.kafka.kestrel.domain.assertion.CountOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultApplicationWindowOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.EvidenceAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultEffectivenessOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NeverObservedOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoLossOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.NoUnjustifiedDuplicatesOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.ObservedOrderOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.RecoveryOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.RetryIdentityOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariant;
import studio.goodlabs.kafka.kestrel.domain.assertion.StateInvariantOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.TransactionVisibilityOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupRecoveryOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupChurnOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.LogValuesOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupTrafficOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupMembershipOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.GroupBindingOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.CoordinatorPlacementOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.TransactionRequestOracle;
import studio.goodlabs.kafka.kestrel.domain.assertion.PartitionRequestWindowOracle;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterMutation;
import studio.goodlabs.kafka.kestrel.domain.cluster.TopicSpec;
import studio.goodlabs.kafka.kestrel.domain.kafka.BrokerId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaErrorCode;
import studio.goodlabs.kafka.kestrel.domain.assertion.FaultAppliedAssertion;
import studio.goodlabs.kafka.kestrel.domain.assertion.RequestObservedAssertion;
import studio.goodlabs.kafka.kestrel.domain.capability.CapabilityId;
import studio.goodlabs.kafka.kestrel.domain.cluster.ClusterSpecification;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ApiVersionRange;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProfile;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ClientProtocolMode;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirement;
import studio.goodlabs.kafka.kestrel.domain.compatibility.CompatibilityRequirements;
import studio.goodlabs.kafka.kestrel.domain.compatibility.FeatureId;
import studio.goodlabs.kafka.kestrel.domain.compatibility.RuntimePremise;
import studio.goodlabs.kafka.kestrel.domain.compatibility.ScenarioCompatibility;
import studio.goodlabs.kafka.kestrel.domain.scenario.ScenarioVariant;
import studio.goodlabs.kafka.kestrel.domain.fault.RuleId;
import studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey;
import studio.goodlabs.kafka.kestrel.domain.outcome.ScenarioOutcome;
import studio.goodlabs.kafka.kestrel.domain.kafka.TopicPartition;
import studio.goodlabs.kafka.kestrel.domain.outcome.StepResult;
import studio.goodlabs.kafka.kestrel.domain.scenario.Condition;
import studio.goodlabs.kafka.kestrel.domain.scenario.ActorWorkload;
import studio.goodlabs.kafka.kestrel.domain.scenario.PortableScenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Fragment;
import studio.goodlabs.kafka.kestrel.domain.scenario.Scenario;
import studio.goodlabs.kafka.kestrel.domain.scenario.Steps;
import studio.goodlabs.kafka.kestrel.domain.state.StateQuery;
import studio.goodlabs.kafka.kestrel.domain.state.StateRequest;
import studio.goodlabs.kafka.kestrel.domain.scenario.Step;
import studio.goodlabs.kafka.kestrel.host.wire.RemoteProto;

/**
 * The cluster mutation a wire mutation step states, shared by the host (an {@code ExecuteMutation} call or a scenario step) and the
 * canonical definition digest, which reads a step by what it means. A malformed step is an {@link IllegalArgumentException} whose
 * message names the step.
 */
public final class MutationCodec {
    private MutationCodec() {}

    /**
     * The mutation a step states. A step that carries a secret (a SCRAM password, a TLS private key) is decoded only when {@code secrets}
     * is true, which is the direct {@code ExecuteMutation} call: a portable scenario definition never carries one (#205), and the text of
     * the refusal names neither the user nor the value.
     */
    public static ClusterMutation decode(String label, RemoteProto.MutateStep wire, boolean secrets) {
        try {
            switch (wire.getMutationCase()) {
                case CREATE_TOPIC: {
                    RemoteProto.CreateTopicMutation create = wire.getCreateTopic();
                    if (!create.hasTopic()) {
                        throw new IllegalArgumentException("it must state the topic");
                    }
                    RemoteProto.TopicSpec topic = create.getTopic();
                    return new ClusterMutation.CreateTopic(new TopicSpec(topic.getName(), topic.getPartitions(), topic.getConfigsMap()));
                }
                case DELETE_TOPIC:
                    return new ClusterMutation.DeleteTopic(wire.getDeleteTopic().getTopic());
                case EXPAND_PARTITIONS: {
                    RemoteProto.ExpandPartitionsMutation expand = wire.getExpandPartitions();
                    if (!expand.hasPartitions()) {
                        throw new IllegalArgumentException("partitions must be stated");
                    }
                    return new ClusterMutation.ExpandPartitions(expand.getTopic(), expand.getPartitions());
                }
                case ADD_BROKER:
                    return new ClusterMutation.AddBroker(
                            wire.getAddBroker().hasBrokerId() ? java.util.OptionalInt.of(wire.getAddBroker().getBrokerId()) : java.util.OptionalInt.empty(),
                            wire.getAddBroker().getNewEndpoint());
                case REMOVE_BROKER:
                    if (!wire.getRemoveBroker().hasBrokerId()) {
                        throw new IllegalArgumentException("broker_id must be stated");
                    }
                    return new ClusterMutation.RemoveBroker(new BrokerId(wire.getRemoveBroker().getBrokerId()));
                case MOVE_LEADER: {
                    RemoteProto.MoveLeaderMutation move = wire.getMoveLeader();
                    if (!move.hasNewLeader()) {
                        throw new IllegalArgumentException("new_leader must be stated");
                    }
                    return new ClusterMutation.MoveLeader(partitionOf(move.hasPartition(), move.getPartition(), text -> text), new BrokerId(move.getNewLeader()));
                }
                case ADVANCE_LOG_START: {
                    RemoteProto.AdvanceLogStartMutation advance = wire.getAdvanceLogStart();
                    if (!advance.hasOffset()) {
                        throw new IllegalArgumentException("offset must be stated (0 is a real claim, so not set is not 0)");
                    }
                    return new ClusterMutation.AdvanceLogStart(partitionOf(advance.hasPartition(), advance.getPartition(), text -> text), advance.getOffset());
                }
                case REHASH_COORDINATORS:
                    return new ClusterMutation.RehashCoordinators();
                case SET_FOLLOWERS: {
                    RemoteProto.SetFollowersMutation set = wire.getSetFollowers();
                    return new ClusterMutation.SetFollowers(
                            partitionOf(set.hasPartition(), set.getPartition(), text -> text),
                            set.getFollowerIdsList().stream().map(BrokerId::new).toList());
                }
                case COMPACT_LOGS:
                    return new ClusterMutation.CompactLogs();
                case ACQUIRE_RESPONSE_SNAPSHOT: {
                    RemoteProto.AcquireResponseSnapshotMutation acquire = wire.getAcquireResponseSnapshot();
                    if (!acquire.hasSnapshot() || acquire.getSnapshot().isBlank()) {
                        throw new IllegalArgumentException("a snapshot must be named");
                    }
                    switch (acquire.getSourceCase()) {
                        case METADATA:
                            if (!acquire.getMetadata().hasTopic() || acquire.getMetadata().getTopic().isBlank()) {
                                throw new IllegalArgumentException("the topic of a Metadata snapshot must be stated");
                            }
                            return new ClusterMutation.AcquireResponseSnapshot(acquire.getSnapshot(),
                                    new ClusterMutation.AcquireResponseSnapshot.Source.MetadataOf(acquire.getMetadata().getTopic()));
                        case COORDINATOR:
                            if (!acquire.getCoordinator().hasGroup() || acquire.getCoordinator().getGroup().isBlank()) {
                                throw new IllegalArgumentException("the group of a FindCoordinator snapshot must be stated");
                            }
                            return new ClusterMutation.AcquireResponseSnapshot(acquire.getSnapshot(),
                                    new ClusterMutation.AcquireResponseSnapshot.Source.CoordinatorOf(acquire.getCoordinator().getGroup()));
                        default:
                            throw new IllegalArgumentException("a snapshot names the answer it keeps: a Metadata answer or a FindCoordinator answer");
                    }
                }
                case CHANGE_SCRAM_CREDENTIAL: {
                    if (!secrets) {
                        throw new IllegalArgumentException(
                                "a scenario definition carries no secret: a credential change is made through ExecuteMutation, not in a definition");
                    }
                    RemoteProto.ChangeScramCredentialMutation change = wire.getChangeScramCredential();
                    if (!change.hasMechanism() || !change.hasUser() || !change.hasPassword()) {
                        throw new IllegalArgumentException("mechanism, user and password must be stated");
                    }
                    return new ClusterMutation.ChangeScramCredential(
                            AssertionWireCodec.saslMechanism(change.getMechanism()), change.getUser(), change.getPassword());
                }
                case REPLACE_TLS_CERTIFICATE: {
                    if (!secrets) {
                        throw new IllegalArgumentException(
                                "a scenario definition carries no secret: a certificate is replaced through ExecuteMutation, not in a definition");
                    }
                    RemoteProto.ReplaceTlsCertificateMutation swap = wire.getReplaceTlsCertificate();
                    if (!swap.hasCertificateChainPem() || !swap.hasPrivateKeyPem()) {
                        throw new IllegalArgumentException("the certificate chain and the private key must be stated");
                    }
                    return new ClusterMutation.ReplaceTlsCertificate(swap.getCertificateChainPem(), swap.getPrivateKeyPem());
                }
                case SET_CONTROLLER_FORWARDING: {
                    if (!wire.getSetControllerForwarding().hasEnabled()) {
                        throw new IllegalArgumentException("enabled must be stated (not set is not off)");
                    }
                    return new ClusterMutation.SetControllerForwarding(wire.getSetControllerForwarding().getEnabled());
                }
                case SET_CONTROLLER: {
                    if (!wire.getSetController().hasBrokerId()) {
                        throw new IllegalArgumentException("broker_id must be stated (0 is a real broker, so not set is not 0)");
                    }
                    return new ClusterMutation.SetController(new BrokerId(wire.getSetController().getBrokerId()));
                }
                case SET_ADVERTISED_HOST: {
                    RemoteProto.SetAdvertisedHostMutation set = wire.getSetAdvertisedHost();
                    if (!set.hasBrokerId()) {
                        throw new IllegalArgumentException("broker_id must be stated (0 is a real broker, so not set is not 0)");
                    }
                    if (set.hasHost() && set.getHost().isBlank()) {
                        throw new IllegalArgumentException("host must not be empty (not set restores the advertised host)");
                    }
                    return new ClusterMutation.SetAdvertisedHost(
                            new BrokerId(set.getBrokerId()), set.hasHost() ? java.util.Optional.of(set.getHost()) : java.util.Optional.empty());
                }
                case SET_API_VERSION_CEILING: {
                    RemoteProto.SetApiVersionCeilingMutation set = wire.getSetApiVersionCeiling();
                    if (!set.hasApiKey()) {
                        throw new IllegalArgumentException("api_key must be stated (0 is a real API key, so not set is not 0)");
                    }
                    return new ClusterMutation.SetApiVersionCeiling(
                            set.hasBrokerId() ? java.util.Optional.of(new BrokerId(set.getBrokerId())) : java.util.Optional.empty(),
                            studio.goodlabs.kafka.kestrel.domain.kafka.KafkaApiKey.of(set.getApiKey()),
                            set.hasMaxVersion() ? java.util.OptionalInt.of(set.getMaxVersion()) : java.util.OptionalInt.empty());
                }
                case SET_BROKER_AVAILABILITY: {
                    RemoteProto.SetBrokerAvailabilityMutation set = wire.getSetBrokerAvailability();
                    if (!set.hasBrokerId()) {
                        throw new IllegalArgumentException("broker_id must be stated");
                    }
                    studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability availability;
                    switch (set.getAvailability()) {
                        case BROKER_AVAILABILITY_AVAILABLE:
                            availability = studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.AVAILABLE;
                            break;
                        case BROKER_AVAILABILITY_UNAVAILABLE:
                            availability = studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.UNAVAILABLE;
                            break;
                        case BROKER_AVAILABILITY_CRASHED:
                            availability = studio.goodlabs.kafka.kestrel.domain.cluster.BrokerAvailability.CRASHED;
                            break;
                        default:
                            throw new IllegalArgumentException("availability must state AVAILABLE, UNAVAILABLE or CRASHED (got "
                                    + set.getAvailability() + ")");
                    }
                    return new ClusterMutation.SetBrokerAvailability(new BrokerId(set.getBrokerId()), availability);
                }
                case MOVE_GROUP_COORDINATOR: {
                    RemoteProto.MoveGroupCoordinatorMutation move = wire.getMoveGroupCoordinator();
                    if (!move.hasGroup() || move.getGroup().isBlank()) {
                        throw new IllegalArgumentException("group must be stated");
                    }
                    return new ClusterMutation.MoveGroupCoordinator(move.getGroup(),
                            move.hasBrokerId() ? java.util.Optional.of(new BrokerId(move.getBrokerId())) : java.util.Optional.empty());
                }
                case MOVE_TRANSACTION_COORDINATOR: {
                    RemoteProto.MoveTransactionCoordinatorMutation move = wire.getMoveTransactionCoordinator();
                    if (!move.hasTransactionalId() || move.getTransactionalId().isBlank()) {
                        throw new IllegalArgumentException("transactional_id must be stated");
                    }
                    return new ClusterMutation.MoveTransactionCoordinator(move.getTransactionalId(),
                            move.hasBrokerId() ? java.util.Optional.of(new BrokerId(move.getBrokerId())) : java.util.Optional.empty());
                }
                case CLOSE_BROKER_CONNECTIONS:
                    if (!wire.getCloseBrokerConnections().hasBrokerId()) {
                        throw new IllegalArgumentException("broker_id must be stated");
                    }
                    return new ClusterMutation.CloseBrokerConnections(new BrokerId(wire.getCloseBrokerConnections().getBrokerId()));
                default:
                    throw new IllegalArgumentException("it states no mutation kind");
            }
        } catch (IllegalArgumentException | NullPointerException bad) {
            throw new IllegalArgumentException(label + ": " + bad.getMessage());
        }
    }

    public static TopicPartition partitionOf(boolean set, RemoteProto.TopicPartitionRef ref, UnaryOperator<String> binding) {
        if (!set) {
            throw new IllegalArgumentException("the invariant must name its partition");
        }
        if (ref.getPartition() < 0) {
            throw new IllegalArgumentException("partition index out of range: " + Integer.toUnsignedString(ref.getPartition()));
        }
        return new TopicPartition(binding.apply(ref.getTopic()), ref.getPartition());
    }
}
