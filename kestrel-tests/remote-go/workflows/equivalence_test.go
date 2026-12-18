// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The equivalence of the two bindings (consolidation design 8.9): the same experiment bound locally, to a Java OperationBinding, and remotely, to
// this Go reference binding, yields the same definition digest, the same verdict, the same assertions judged, the same story of the engine's lane
// and the same receipts once the transport is left out. A defective implementation fails identically in both.
//
// The two sides meet in a fixture both must produce: contracts/equivalence/<experiment>.shape. The Java side (kestrel-tests/kfake-backend,
// RemoteBindingEquivalenceTest) runs the experiment with the Java binding and compares its shape to the file; this side runs it with the Go
// binding over the remote host and compares its shape to the same file. Neither can drift without the other failing, and neither writes the file
// outside an explicit update (KESTREL_UPDATE_EQUIVALENCE=1), which is how a reviewed change of the experiment or the product is recorded.

type equivalent struct {
	file      string
	ref       reference
	resilient bool
	// unreported is the consumer's defect of answering a repeated exact Metadata request from its own cache and reporting nothing of it.
	unreported bool
	// expectedToFail names a send the definition states is expected to fail instead of be acknowledged (empty: the catalogue's own statement, every send acknowledged).
	expectedToFail string
	// impatient is the defect of not observing a quiet interval and reporting the whole of it, which the engine, measuring the time, must refuse.
	impatient bool
}

var equivalents = []equivalent{
	{"idempotent-produce", idempotentProduce, true, false, "", false},
	{"held-head-pipeline", heldHead, true, false, "", false},
	// Elapsed time is the engine's (S16): the same experiment bound to a publisher that returns at once from its quiet interval is Invalid.
	{"held-head-pipeline-impatient", heldHead, true, false, "", true},
	{"unknown-producer-recovery", unknownProducer, true, false, "", false},
	{"existing-client-leader-move", leaderMove, true, false, "", false},
	{"idempotent-produce-defective", idempotentProduce, false, false, "", false},
	{"lost-acknowledgement-retry", lostAcknowledgement, true, false, "", false},
	{"lost-acknowledgement-retry-defective", lostAcknowledgement, false, false, "", false},
	{"lost-acknowledgement-retry-defective-failure-expected", lostAcknowledgement, false, false, "produce-2", false},
	{"leader-move-retry", leaderMoveRetry, true, false, "", false},
	{"metadata-isolation", metadataIsolation, true, false, "", false},
	{"metadata-isolation-unreported", metadataIsolation, true, true, "", false},
	// The remaining successors of the legacy phase recipes, performed by the order publisher (consumer-bound qualification, S7c): the honest publisher passes and the
	// defective one, which does not retry, is judged on the same evidence.
	{"acknowledged-durability", durability, true, false, "", false},
	{"metadata-produce-fetch-roundtrip", roundTrip, true, false, "", false},
	{"request-triggered-leader-move", triggeredLeader, true, false, "", false},
	{"after-apply-timeout-retry", appliedTimeout, true, false, "", false},
	{"after-apply-timeout-retry-defective", appliedTimeout, false, false, "", false},
}

// unreportedEquivalents are recipes performed by a publisher that performs every operation and reports none: the negative control every successor shares.
var unreportedEquivalents = []groupEquivalent{
	{"acknowledged-durability-unreported", durability, rb.GroupHonest},
	{"metadata-produce-fetch-roundtrip-unreported", roundTrip, rb.GroupHonest},
	{"request-triggered-leader-move-unreported", triggeredLeader, rb.GroupHonest},
	{"leader-move-retry-unreported", leaderMoveRetry, rb.GroupHonest},
}

// ledgerEquivalent is the transaction recipe performed by the team's ledger: the honest one and the one that begins inside its first write and says nothing of it.
type ledgerEquivalent struct {
	file  string
	ref   reference
	lazy  bool
}

var ledgerEquivalents = []ledgerEquivalent{
	{"transaction-commit-abort", transactionRecipe, false},
	{"transaction-commit-abort-begins-lazily", transactionRecipe, true},
}

func refText(ref *remotev1.ActionRef) string {
	return ref.GetId()
}

// shapeOf is what an outcome is, left of its transport: nothing in it is a timing, an address, a run id or a host's word for a session.
// branchNeutral names the experiments whose passing branch after the fault is the client's and the timing's own, and which the definition passes either way (the commit, or the abort and
// the replacement): the shape states the outcome and the judged assertions and not the acknowledgements, reads, resolution or recovery, which would differ between runs and platforms.
var branchNeutral = map[string]bool{"transaction.leader-crash-atomicity": true, "transaction.coordinator-restart-atomicity": true}

func withoutBranchLines(shape string) string {
	var kept []string
	for _, line := range strings.Split(shape, "\n") {
		if strings.HasPrefix(line, "read ") || strings.HasPrefix(line, "sent ") || strings.HasPrefix(line, "resolution ") || strings.HasPrefix(line, "recovery ") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

func shapeOf(experiment reference, run *remotev1.Run, events []*remotev1.RunEvent, lanes bool, derivation string) string {
	var out strings.Builder
	fmt.Fprintf(&out, "experiment %s %s\n", experiment.id, experiment.revision)
	if derivation != "" {
		fmt.Fprintf(&out, "derived %s\n", derivation)
	}
	fmt.Fprintf(&out, "digest %s\n", run.GetProvenance().GetDigest())
	fmt.Fprintf(&out, "outcome %s\n", strings.TrimPrefix(run.GetOutcome().GetKind().String(), "RUN_OUTCOME_KIND_"))
	assertions := run.GetOutcome().GetAssertions()
	sort.SliceStable(assertions, func(i, j int) bool { return assertions[i].GetName() < assertions[j].GetName() })
	for _, a := range assertions {
		fmt.Fprintf(&out, "assertion %s %t\n", a.GetName(), a.GetPassed())
	}
	for _, event := range events {
		if !lanes {
			break
		}
		switch body := event.GetBody().(type) {
		case *remotev1.RunEvent_WorkloadCheckpointChanged:
			if body.WorkloadCheckpointChanged.GetResumed() {
				fmt.Fprintf(&out, "lane resumed:%s\n", body.WorkloadCheckpointChanged.GetName())
			} else {
				fmt.Fprintf(&out, "lane arrived:%s\n", body.WorkloadCheckpointChanged.GetName())
			}
		case *remotev1.RunEvent_InterventionRecorded:
			fmt.Fprintf(&out, "lane intervention:%s\n", body.InterventionRecorded.GetCheckpoint())
		}
	}
	report := run.GetActorReport()
	for _, actor := range report.GetActors() {
		for _, m := range actor.GetWireMetadata() {
			var partitions []string
			for _, p := range m.GetPartitions() {
				partitions = append(partitions, fmt.Sprintf("%d:%d", p.GetPartition(), p.GetErrorCode()))
			}
			sort.Strings(partitions) // a backend lists a topic's partitions in no promised order
			fmt.Fprintf(&out, "metadata %s %s error=%d partitions=[%s] brokers=%d\n", refText(m.GetAction()), m.GetTopic(), m.GetTopicError(), strings.Join(partitions, " "), len(m.GetBrokers()))
		}
	}
	// The exact-wire group answers, the coordinator lookups and the multi-partition offset answers the client reports (sorted: the order of the families is not part of the shape).
	var answers []string
	for _, response := range report.GetWireResponses() {
		offset := "none"
		if response.Offset != nil {
			offset = fmt.Sprintf("%d", response.GetOffset())
		}
		var codes []string
		for _, c := range response.GetErrorCodes() {
			codes = append(codes, fmt.Sprintf("%d", c))
		}
		answers = append(answers, fmt.Sprintf("wire %s %s errors=[%s] offset=%s", refText(response.GetAction()), strings.TrimPrefix(response.GetKind().String(), "ACTOR_WIRE_KIND_"),
			strings.Join(codes, ", "), offset))
	}
	for _, actor := range report.GetActors() {
		for _, lookup := range actor.GetCoordinatorLookups() {
			var keys, preceding []string
			for _, k := range lookup.GetKeys() {
				keys = append(keys, fmt.Sprintf("%s:%d@%d", k.GetKey(), k.GetErrorCode(), k.GetNode()))
			}
			for _, e := range lookup.GetPrecedingErrors() {
				preceding = append(preceding, fmt.Sprintf("%d", e))
			}
			answers = append(answers, fmt.Sprintf("lookup %s %s v%d attempts=%d preceding=[%s] keys=[%s]", refText(lookup.GetAction()),
				strings.TrimPrefix(lookup.GetKind().String(), "COORDINATOR_KIND_"), lookup.GetVersion(), lookup.GetAttempts(), strings.Join(preceding, ", "), strings.Join(keys, ", ")))
		}
		// what the probes report: the throttle one exact Produce carried and the ranges one ApiVersions request advertised (operation-family qualification, S21)
		for _, receipt := range actor.GetThrottleProbes() {
			answers = append(answers, fmt.Sprintf("throttle %s millis=%d", refText(receipt.GetAction()), receipt.GetMillis()))
		}
		// the legs of a paired protocol probe, by the fields that are the same on every run (a producer id, a digest, a topic id and an endpoint are the cluster's)
		for _, receipt := range actor.GetProtocolProbeReceipts() {
			for _, leg := range []*remotev1.ProtocolProbeLeg{receipt.GetPlain(), receipt.GetTagged()} {
				join := func(codes []int32) string {
					var parts []string
					for _, c := range codes {
						parts = append(parts, fmt.Sprintf("%d", c))
					}
					return strings.Join(parts, ", ")
				}
				tag := "none"
				if leg.GetTag() != nil {
					tag = fmt.Sprintf("%d", leg.GetTag().GetId())
				}
				answers = append(answers, fmt.Sprintf("probe %s %s api=%d v%d tag=%s commit=[%s] enrol=[%s] response=[%s]", refText(receipt.GetAction()), leg.GetTopic(), leg.GetApi(), leg.GetVersion(),
					tag, join(leg.GetCommitCodes()), join(leg.GetEnrolCodes()), join(leg.GetResponseCodes())))
			}
		}
		for _, receipt := range actor.GetApiVersions() {
			var ranges []string
			for _, r := range receipt.GetRanges() {
				ranges = append(ranges, fmt.Sprintf("%d:%d-%d", r.GetApi(), r.GetMinimum(), r.GetMaximum()))
			}
			answers = append(answers, fmt.Sprintf("apiversions %s [%s]", refText(receipt.GetAction()), strings.Join(ranges, ", ")))
		}
		// the Fetch addressed by topic id and the native offset lookup (S24c), by what is the same on every run: the identity is the cluster's, the extent is the experiment's
		for _, receipt := range actor.GetWireFetches() {
			extent := ""
			if receipt.HighWatermark != nil {
				extent = fmt.Sprintf(" hwm=%d records=%t values=[%s]", receipt.GetHighWatermark(), receipt.GetRecordBytes() > 0, strings.Join(receipt.GetRecordValues(), ", "))
				if experiment == topicIncarnation {
					// which records the recreated topic holds is the backend's (kfake keeps the first incarnation's log on one platform and not on another) and the recipe makes no claim about it: the count is the shape
					extent = fmt.Sprintf(" hwm=%d records=%t values=%d", receipt.GetHighWatermark(), receipt.GetRecordBytes() > 0, len(receipt.GetRecordValues()))
				}
			}
			answers = append(answers, fmt.Sprintf("topicfetch %s p%d error=%d%s", refText(receipt.GetAction()), receipt.GetPartition(), receipt.GetErrorCode(), extent))
		}
		for _, receipt := range actor.GetNativeListOffsets() {
			answers = append(answers, fmt.Sprintf("listed %s p%d=%d", refText(receipt.GetAction()), receipt.GetPartition(), receipt.GetOffset()))
		}
		// the keyed Produce (S24g), record by record in the order it was sent: the partition the key reached, the offset the broker named and the value
		for _, receipt := range actor.GetKeyedBatches() {
			var sent []string
			for _, r := range receipt.GetRecords() {
				sent = append(sent, fmt.Sprintf("%d@%d=%s", r.GetPartition(), r.GetOffset(), r.GetValue()))
			}
			answers = append(answers, fmt.Sprintf("keyed %s [%s]", refText(receipt.GetAction()), strings.Join(sent, " ")))
		}
		// the initializations joined and the probes of the identity an older one was issued (S24c): the identity is the cluster's, the answer is the experiment's
		for _, receipt := range actor.GetTransactionInitReceipts() {
			answers = append(answers, fmt.Sprintf("init %s %s start=%s error=%d issued=%t", refText(receipt.GetAction()), actor.GetActor(), refText(receipt.GetStart()), receipt.GetErrorCode(), receipt.ProducerId != nil))
		}
		for _, receipt := range actor.GetSupersededTransactionReceipts() {
			codes := []string{}
			for _, c := range receipt.GetCodes() {
				codes = append(codes, fmt.Sprintf("%d", c))
			}
			answers = append(answers, fmt.Sprintf("superseded %s %s codes=[%s]", refText(receipt.GetAction()), actor.GetActor(), strings.Join(codes, ", ")))
		}
		// the staged transactional offset and the stable offset fetches (S24c): the producer identity is the cluster's, the answers are the experiment's
		for _, receipt := range actor.GetStagedOffsets() {
			answers = append(answers, fmt.Sprintf("staged %s %s group=%s add=%d commit=%d", refText(receipt.GetAction()), actor.GetActor(), receipt.GetGroupActor(), receipt.GetAddOffsetsError(), receipt.GetTxnOffsetCommitError()))
		}
		for _, receipt := range actor.GetStableOffsets() {
			offset := "none"
			if receipt.Offset != nil {
				offset = fmt.Sprintf("%d", receipt.GetOffset())
			}
			answers = append(answers, fmt.Sprintf("stable %s top=%d partition=%d offset=%s", refText(receipt.GetAction()), receipt.GetTopError(), receipt.GetPartitionError(), offset))
		}
		for _, receipt := range actor.GetTopicAdminObservations() {
			var verdicts []string
			for _, v := range receipt.GetVerdicts() {
				text := fmt.Sprintf("%s:%d", v.GetTopic(), v.GetErrorCode())
				if v.ConfigValue != nil {
					text += "=" + v.GetConfigValue()
				}
				verdicts = append(verdicts, text)
			}
			route := strings.TrimPrefix(receipt.GetRoute().String(), "ADMIN_ROUTE_")
			if receipt.GetRoute() == remotev1.AdminRoute_ADMIN_ROUTE_UNSPECIFIED {
				route = "NATIVE" // the unspecified route is the native client's
			}
			answers = append(answers, fmt.Sprintf("admin %s route=%s version=%d [%s]", refText(receipt.GetAction()), route, receipt.GetWireVersion(), strings.Join(verdicts, ", ")))
		}
		for _, receipt := range actor.GetPartitionedOffsets() {
			var results []string
			for _, r := range receipt.GetResults() {
				if r.GetAbsent() {
					results = append(results, fmt.Sprintf("%d:%d@absent", r.GetPartition(), r.GetError()))
				} else {
					results = append(results, fmt.Sprintf("%d:%d@%d", r.GetPartition(), r.GetError(), r.GetOffset()))
				}
			}
			answers = append(answers, fmt.Sprintf("offsets %s [%s]", refText(receipt.GetAction()), strings.Join(results, ", ")))
		}
	}
	sort.Strings(answers)
	for _, line := range answers {
		fmt.Fprintln(&out, line)
	}
	for _, read := range report.GetReads() {
		var records []string
		for _, r := range read.GetRecords() {
			records = append(records, fmt.Sprintf("%d@%d=%s", r.GetPartition(), r.GetOffset(), r.GetValue()))
		}
		sort.Strings(records) // a read across partitions promises no order between them
		fmt.Fprintf(&out, "read %s %s %s [%s]\n", refText(read.GetAction()), strings.TrimPrefix(read.GetKind().String(), "ACTOR_READ_KIND_"),
			strings.TrimPrefix(read.GetIsolation().String(), "READ_ISOLATION_"), strings.Join(records, " "))
	}
	// What the client reports it sent, record by record: where each was acknowledged, or that it failed (the text of an error is the client's own).
	for _, receipt := range report.GetOperationReceipts() {
		var sent []string
		if produced := receipt.GetProduce(); produced != nil {
			for _, r := range produced.GetRecords() {
				sent = append(sent, sentText(r))
			}
		} else if seeded := receipt.GetSeed(); seeded != nil {
			sent = append(sent, sentText(seeded.GetRecord()))
		} else if begun := receipt.GetBegin(); begun != nil {
			fmt.Fprintf(&out, "began %s completed=%t\n", refText(receipt.GetAction()), begun.GetError() == "")
			continue
		} else if ended := receipt.GetEnd(); ended != nil {
			fmt.Fprintf(&out, "ended %s commit=%t completed=%t\n", refText(receipt.GetAction()), ended.GetCommit(), ended.GetError() == "")
			continue
		} else if abandoned := receipt.GetAbandon(); abandoned != nil {
			// the abort is an attempt: whether it was tried is the same on every run; the text of an abort error is the client's own
			fmt.Fprintf(&out, "abandoned %s abortAttempted=%t abortRefused=%t\n", refText(receipt.GetAction()), abandoned.GetAbortAttempted(), abandoned.GetAbortError() != "")
			continue
		}
		fmt.Fprintf(&out, "sent %s [%s]\n", refText(receipt.GetAction()), strings.Join(sent, " "))
	}
	for _, receipt := range report.GetControlReceipts() {
		switch o := receipt.GetObservation().(type) {
		case *remotev1.ActorControlReceipt_Quiet:
			fmt.Fprintf(&out, "quiet %s completions=%d\n", refText(receipt.GetAction()), o.Quiet.GetCompletions())
		case *remotev1.ActorControlReceipt_Values:
			// a member of a group that consumes two partitions is promised no order between them
			values := append([]string(nil), o.Values.GetValues()...)
			sort.Strings(values)
			fmt.Fprintf(&out, "values %s [%s] errors=%d\n", refText(receipt.GetAction()), strings.Join(values, " "), len(o.Values.GetErrors()))
		case *remotev1.ActorControlReceipt_Assignment:
			var members []string
			for _, m := range o.Assignment.GetMembers() {
				members = append(members, fmt.Sprintf("%s=%v", m.GetActor(), m.GetPartitions()))
			}
			fmt.Fprintf(&out, "assignment %s [%s]\n", refText(receipt.GetAction()), strings.Join(members, " "))
		case *remotev1.ActorControlReceipt_PartitionBinding:
			fmt.Fprintf(&out, "bound %s %s as %s owning %v\n", refText(receipt.GetAction()), o.PartitionBinding.GetActor(), o.PartitionBinding.GetName(), o.PartitionBinding.GetOwned())
		case *remotev1.ActorControlReceipt_Revocations:
			var events []string
			for _, e := range o.Revocations.GetEvents() {
				events = append(events, fmt.Sprintf("%v", e.GetPartitions()))
			}
			fmt.Fprintf(&out, "revocations %s %s [%s]\n", refText(receipt.GetAction()), o.Revocations.GetActor(), strings.Join(events, " "))
		case *remotev1.ActorControlReceipt_Processed:
			p := o.Processed
			fmt.Fprintf(&out, "processed %s %s %s %d@%d=%s -> %s %d@%d=%s\n", refText(receipt.GetAction()), p.GetActor(), p.GetInputTopic(), p.GetInput().GetPartition(), p.GetInput().GetOffset(), p.GetInput().GetValue(),
				p.GetOutputTopic(), p.GetOutput().GetPartition(), p.GetOutput().GetOffset(), p.GetOutput().GetValue())
		}
	}
	// The resolution a transactional group client made and the recovery of it, by what is the same on every run (the text of an error is the client's own).
	for _, actor := range report.GetActors() {
		for _, r := range actor.GetTransactionResolutions() {
			fmt.Fprintf(&out, "resolution %s %s produced=%t commitAttempted=%t committed=%t commitRefused=%t abortAttempted=%t\n", refText(r.GetAction()), actor.GetActor(), r.GetProduced(), r.GetCommitAttempted(),
				r.GetCommitted(), r.GetCommitError() != "", r.GetAbortAttempted())
		}
		for _, r := range actor.GetTransactionRecoveries() {
			consumed := "none"
			if r.Consumed != nil {
				consumed = "'" + r.GetConsumed() + "'"
			}
			fmt.Fprintf(&out, "recovery %s %s prior=%s skipped=%t committed=%t consumed=%s\n", refText(r.GetAction()), actor.GetActor(), refText(r.GetPrior()), r.GetSkipped(), r.GetCommitted(), consumed)
		}
	}
	// What the consumer reports it polled and committed, record by record (a read across partitions promises no order between them).
	var consumed []string
	for _, actor := range report.GetActors() {
		for _, poll := range actor.GetNativePolls() {
			var records []string
			for _, r := range poll.GetRecords() {
				if experiment == topicIncarnation {
					records = append(records, fmt.Sprintf("%d@%d", r.GetPartition(), r.GetOffset())) // the value is the backend's, as above
					continue
				}
				records = append(records, fmt.Sprintf("%d@%d=%s", r.GetPartition(), r.GetOffset(), r.GetValue()))
			}
			sort.Strings(records)
			var codes []string
			for _, c := range poll.GetKafkaErrorCodes() {
				codes = append(codes, fmt.Sprintf("%d", c))
			}
			consumed = append(consumed, fmt.Sprintf("poll %s [%s] errors=[%s]", refText(poll.GetAction()), strings.Join(records, " "), strings.Join(codes, ", ")))
		}
		for _, commit := range actor.GetCompletedCommit() {
			consumed = append(consumed, fmt.Sprintf("commit %s", refText(commit)))
		}
	}
	sort.Strings(consumed)
	for _, line := range consumed {
		fmt.Fprintln(&out, line)
	}
	if branchNeutral[experiment.id] {
		return withoutBranchLines(out.String())
	}
	return out.String()
}

// sentText is one sent record: partition@offset=value, or partition@failed=value when the client saw an error.
func sentText(r *remotev1.ActorSentRecord) string {
	if r.Offset == nil {
		return fmt.Sprintf("%d@failed=%s", r.GetPartition(), r.GetValue())
	}
	return fmt.Sprintf("%d@%d=%s", r.GetPartition(), r.GetOffset(), r.GetValue())
}

// groupEquivalent is a group recipe performed by the Go group tool (consumer-bound qualification of the S7c successors): the tool's honest form and its
// negative controls, each held to the fixture the Java group tool produces.
type groupEquivalent struct {
	file   string
	ref    reference
	defect rb.GroupDefect
}

var groupEquivalents = []groupEquivalent{
	{"offset-commit-retry", offsetCommitRetry, rb.GroupHonest},
	{"offset-commit-retry-coordinator-move", offsetCommitMove, rb.GroupHonest},
	{"offset-commit-retry-accepts-every-commit", offsetCommitRetry, rb.ReportsEveryCommitAsAccepted},
	{"offset-commit-retry-coordinator-move-another-offset", offsetCommitMove, rb.CommitsAnotherOffset},
	{"coordinator-discovery", coordinatorDiscovery, rb.GroupHonest},
	{"coordinator-discovery-wrong-coordinator", coordinatorDiscovery, rb.NamesTheWrongCoordinator},
	{"coordinator-discovery-unreported", coordinatorDiscovery, rb.ForgetsToReport},
	{"partial-offset-commit", partialOffsetCommit, rb.GroupHonest},
	{"partial-offset-commit-another-offset", partialOffsetCommit, rb.CommitsAnotherOffset},
}

// consumerEquivalent is a recipe of the read, poll and commit families performed by the Go consumer application: the honest consumer, its negative controls and
// the consumer that performs everything and reports nothing.
type consumerEquivalent struct {
	file       string
	ref        reference
	defect     rb.ConsumerDefect
	unreported bool
}

var consumerEquivalents = []consumerEquivalent{
	{"direct-consumer-retention", directRetention, rb.ConsumerHonest, false},
	{"direct-consumer-retention-unreported", directRetention, rb.ConsumerHonest, true},
	{"direct-consumer-retention-skips-the-poll", directRetention, rb.SkipsThePoll, false},
	{"direct-consumer-retention-shifted-offsets", directRetention, rb.ReportsShiftedOffsets, false},
	{"group-member-lifecycle", groupMemberLifecycle, rb.ConsumerHonest, false},
	{"group-member-lifecycle-unreported", groupMemberLifecycle, rb.ConsumerHonest, true},
	// the exact Produce request over raw protocol frames, beside the application's own publisher and a read of the log
	{"wire-produce-replica-shortfall", replicaShortfall, rb.ConsumerHonest, false},
	{"wire-produce-replica-shortfall-unreported", replicaShortfall, rb.ConsumerHonest, true},
	{"wire-produce-duplicate-sequence", duplicateSequence, rb.ConsumerHonest, false},
	{"wire-produce-duplicate-sequence-unreported", duplicateSequence, rb.ConsumerHonest, true},
	{"wire-produce-replica-shortfall-accepts-every-produce", replicaShortfall, rb.AcceptsEveryProduce, false},
	{"wire-produce-duplicate-sequence-accepts-every-produce", duplicateSequence, rb.AcceptsEveryProduce, false},
	// the exact name-addressed Fetch and ListOffsets with a stale and a future leader epoch
	{"partition-read-fenced-epoch", fencedEpoch, rb.ConsumerHonest, false},
	{"partition-read-fenced-epoch-unreported", fencedEpoch, rb.ConsumerHonest, true},
	{"partition-read-fenced-epoch-accepts-every-read", fencedEpoch, rb.AcceptsEveryRead, false},
	{"partition-read-future-epoch", futureEpoch, rb.ConsumerHonest, false},
	{"partition-read-future-epoch-unreported", futureEpoch, rb.ConsumerHonest, true},
	{"partition-read-future-epoch-accepts-every-read", futureEpoch, rb.AcceptsEveryRead, false},
	// the native administration client: a multi-resource DeleteTopics, a CreatePartitions with an IncrementalAlterConfigs
	{"topic-admin-delete", deleteTopics, rb.ConsumerHonest, false},
	{"topic-admin-delete-unreported", deleteTopics, rb.ConsumerHonest, true},
	{"topic-admin-delete-accepts-every-request", deleteTopics, rb.AcceptsEveryAdminRequest, false},
	{"topic-admin-delete-sends-nothing", deleteTopics, rb.SkipsTheAdminRequest, false},
	{"topic-admin-expand", expandTopic, rb.ConsumerHonest, false},
	{"topic-admin-expand-unreported", expandTopic, rb.ConsumerHonest, true},
	{"topic-admin-expand-sends-nothing", expandTopic, rb.SkipsTheAdminRequest, false},
	// two members of one consumer group: the cooperative rebalance that revokes one partition of one member, and the explicit leave
	{"group-members-cooperative-churn", cooperativeChurn, rb.ConsumerHonest, false},
	{"group-members-cooperative-churn-unreported", cooperativeChurn, rb.ConsumerHonest, true},
	{"group-members-cooperative-churn-claims-every-partition", cooperativeChurn, rb.ClaimsEveryPartition, false},
	{"group-members-cooperative-churn-hides-the-revocations", cooperativeChurn, rb.HidesTheRevocations, false},
	{"group-members-explicit-leave", memberLeave, rb.ConsumerHonest, false},
	{"group-members-explicit-leave-unreported", memberLeave, rb.ConsumerHonest, true},
	{"group-members-explicit-leave-claims-every-partition", memberLeave, rb.ClaimsEveryPartition, false},

	// a classic transactional writer that speaks the transaction protocol itself: the honest writer, the writer that reports nothing, the one that says every exchange was
	// accepted and the one that sends nothing
	{"transaction-wire-continuity", txnContinuity, rb.ConsumerHonest, false},
	{"transaction-wire-continuity-unreported", txnContinuity, rb.ConsumerHonest, true},
	{"transaction-wire-repeated-abort", txnRepeatedAbort, rb.ConsumerHonest, false},
	{"transaction-wire-repeated-abort-unreported", txnRepeatedAbort, rb.ConsumerHonest, true},
	{"transaction-wire-competing-sockets", txnCompeting, rb.ConsumerHonest, false},
	{"transaction-wire-competing-sockets-unreported", txnCompeting, rb.ConsumerHonest, true},
	{"transaction-wire-unknown-producer-reinit", txnReinit, rb.ConsumerHonest, false},
	{"transaction-wire-unknown-producer-reinit-unreported", txnReinit, rb.ConsumerHonest, true},
	{"transaction-wire-wrong-epoch-recovery", txnWrongEpoch, rb.ConsumerHonest, false},
	{"transaction-wire-wrong-epoch-recovery-unreported", txnWrongEpoch, rb.ConsumerHonest, true},
	{"transaction-wire-fenced-end-relay", txnFencedEnd, rb.ConsumerHonest, false},
	{"transaction-wire-fenced-end-relay-unreported", txnFencedEnd, rb.ConsumerHonest, true},
	{"transaction-wire-competing-sockets-accepts-every-request", txnCompeting, rb.AcceptsEveryTransactionRequest, false},
	{"transaction-wire-unknown-producer-reinit-accepts-every-request", txnReinit, rb.AcceptsEveryTransactionRequest, false},
	{"transaction-wire-wrong-epoch-recovery-accepts-every-request", txnWrongEpoch, rb.AcceptsEveryTransactionRequest, false},
	{"transaction-wire-fenced-end-relay-accepts-every-request", txnFencedEnd, rb.AcceptsEveryTransactionRequest, false},
	{"transaction-wire-continuity-sends-nothing", txnContinuity, rb.SkipsTheTransactionRequest, false},
	{"transaction-wire-unknown-producer-reinit-sends-nothing", txnReinit, rb.SkipsTheTransactionRequest, false},
}

// The transactional group client (S24b). The recipe commits on kfake (the client retries its offset commit at the coordinator that took the group over), so the recovery is never
// reached there; the experiment derived with the offset commit of the original refused is the one whose recovery reprocesses the input, where the consumed value is judged.
var groupTransactionEquivalents = []consumerEquivalent{
	{"group-transaction-coordinator-move", groupTransaction, rb.ConsumerHonest, false},
	{"group-transaction-coordinator-move-unreported", groupTransaction, rb.ConsumerHonest, true},
	{"group-transaction-coordinator-move-resolves-nothing", groupTransaction, rb.ResolvesNothing, false},
}

// The transactional producer (S24d): a native producer under a transactional id begins, sends inside the transaction (one record at a time, or queued and awaited), resolves it
// within the budgets it is given, settles what it could not commit and is recovered by a fresh producer. The honest application passes; the one that reports nothing is INVALID; the
// ones that claim a commit they never made, a recovery that sent nothing or a commit of what they were told to abort are FAILED on the independent logs.
var producerTransactionEquivalents = []consumerEquivalent{
	{"producer-transaction-leader-crash", leaderCrashAtomicity, rb.ConsumerHonest, false},
	{"producer-transaction-leader-crash-unreported", leaderCrashAtomicity, rb.ConsumerHonest, true},
	{"producer-transaction-leader-crash-reports-a-commit-it-aborted", leaderCrashAtomicity, rb.AbortsWhatItReportsCommitted, false},
	{"producer-transaction-coordinator-restart", coordinatorRestartAtomic, rb.ConsumerHonest, false},
	{"producer-transaction-coordinator-restart-unreported", coordinatorRestartAtomic, rb.ConsumerHonest, true},
	{"producer-transaction-coordinator-restart-abort", coordinatorRestartAbort, rb.ConsumerHonest, false},
	{"producer-transaction-coordinator-restart-abort-unreported", coordinatorRestartAbort, rb.ConsumerHonest, true},
	{"producer-transaction-coordinator-restart-abort-commits-what-it-was-told-to-abort", coordinatorRestartAbort, rb.CommitsWhatItWasToldToAbort, false},
}

var refusedCommitEquivalents = []consumerEquivalent{
	{"group-transaction-refused-commit", groupTransaction, rb.ConsumerHonest, false},
	{"group-transaction-refused-commit-unreported", groupTransaction, rb.ConsumerHonest, true},
	{"group-transaction-refused-commit-resolves-nothing", groupTransaction, rb.ResolvesNothing, false},
	{"group-transaction-refused-commit-wrong-consumed", groupTransaction, rb.ReportsAWrongConsumedValue, false},
	{"group-transaction-refused-commit-empty-consumed", groupTransaction, rb.ReportsAnEmptyConsumedValue, false},
	{"group-transaction-refused-commit-omits-consumed", groupTransaction, rb.OmitsTheConsumedValue, false},
}

// refusedCommitDerivation and refusedOffsetCommitCode are what the Java side derives the same experiment with.
const (
	refusedCommitDerivation = "the offset commit of the original transaction is refused (INVALID_PRODUCER_EPOCH) instead of the coordinator moved"
	refusedOffsetCommitCode = 47
)

// refusedOffsetCommit replaces the fault that moves the group's coordinator on the first offset commit by one that answers that commit with the error code, and drops the
// assertion that the coordinator moved; everything else is as it was. The result is a derived definition, as the Java side authors it.
func refusedOffsetCommit(t *testing.T, d *remotev1.ScenarioDefinition) {
	t.Helper()
	d.Revision, d.Parameters, d.Arguments = "", nil, nil
	replaced := 0
	for _, step := range d.GetSteps() {
		if arm := step.GetArm(); arm != nil {
			arm.Rule.Action = &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: proto.Int32(refusedOffsetCommitCode)}}}
			replaced++
		}
	}
	if replaced != 1 {
		t.Fatalf("the definition arms %d faults, not one", replaced)
	}
	kept := d.Assertions[:0]
	for _, a := range d.GetAssertions() {
		if a.GetGroupMoveTrigger() == nil {
			kept = append(kept, a)
		}
	}
	d.Assertions = kept
}

// producedAt is a recipe of the consumer application derived by its own test with every exact Produce sent at one version (the derived definition has no revision and
// its own digest; the Java side derives the same experiment).
type producedAt struct {
	file       string
	ref        reference
	defect     rb.ConsumerDefect
	unreported bool
	version    uint32
}

var producedAtEquivalents = []producedAt{
	{"wire-produce-v10-replica-shortfall", replicaShortfall, rb.ConsumerHonest, false, 10},
	{"wire-produce-v10-replica-shortfall-unreported", replicaShortfall, rb.ConsumerHonest, true, 10},
	{"wire-produce-v10-replica-shortfall-accepts-every-produce", replicaShortfall, rb.AcceptsEveryProduce, false, 10},
}

// exactProduceAt changes the version of every exact Produce of the plan and nothing else; the result is a derived definition, as the Java side authors it.
func exactProduceAt(t *testing.T, d *remotev1.ScenarioDefinition, version uint32) {
	t.Helper()
	d.Revision, d.Parameters, d.Arguments = "", nil, nil
	changed := 0
	for _, action := range d.GetWorkload().GetActorPlan().GetActions() {
		if produce := action.GetWireProduce(); produce != nil {
			produce.Version = version
			changed++
		}
	}
	if changed == 0 {
		t.Fatalf("the definition has no exact Produce")
	}
}

// observedOnlyEquivalents are the experiments an observed-only statement derives from a revision: every answer the definition states becomes the explicit statement
// that the answer is observed only, and every receipt is still required (owner review of S21).
var observedOnlyEquivalents = []struct {
	file       string
	ref        reference
	unreported bool
}{
	{"group-member-lifecycle-observed-only", groupMemberLifecycle, false},
	{"group-member-lifecycle-observed-only-unreported", groupMemberLifecycle, true},
	{"direct-consumer-retention-observed-only", directRetention, false},
	{"direct-consumer-retention-observed-only-unreported", directRetention, true},
}

// observedOnly turns every answer the definition states into the statement that the answer is observed only; the result is a derived definition, as the Java side authors it.
func observedOnly(t *testing.T, d *remotev1.ScenarioDefinition) {
	t.Helper()
	d.Revision, d.Parameters, d.Arguments = "", nil, nil
	changed := 0
	for _, assertion := range d.GetAssertions() {
		if statement := assertion.GetActionAnswer(); statement != nil {
			for _, answer := range statement.GetAnswers() {
				answer.Answer = &remotev1.ActionAnswer_ObservedOnly{ObservedOnly: &remotev1.ObservedOnlyAnswer{}}
				changed++
			}
		}
	}
	if changed == 0 {
		t.Fatalf("the definition states no answer")
	}
}

func TestEquivalence_TheGoRemoteBindingIsJudgedLikeTheJavaLocalBinding(t *testing.T) {
	equivalence(t, func(file string) bool { return !strings.HasPrefix(file, "producer-transaction-") })
}

// The transactional producer's experiments run in a session of their own: a session lives four minutes, and the leader crash and coordinator restart recipes take long enough
// that they would not fit in the one the other experiments use.
func TestEquivalence_TheGoRemoteTransactionalProducerAfterALeaderCrashIsJudgedLikeTheJavaLocalBinding(t *testing.T) {
	t.Parallel() // a host of its own, so it runs beside the other transactional producer experiments instead of after them
	equivalence(t, func(file string) bool {
		return strings.HasPrefix(file, "producer-transaction-leader-crash")
	})
}

func TestEquivalence_TheGoRemoteTransactionalProducerAfterACoordinatorRestartIsJudgedLikeTheJavaLocalBinding(t *testing.T) {
	t.Parallel()
	equivalence(t, func(file string) bool { return strings.HasPrefix(file, "producer-transaction-coordinator-restart") })
}

func equivalence(t *testing.T, selected func(file string) bool) {
	s := connect(t)
	update := os.Getenv("KESTREL_UPDATE_EQUIVALENCE") != ""
	type bound struct {
		file           string
		ref            reference
		binding        *bs.Binding
		declaration    string
		expectedToFail string
		produceVersion uint32
		observedOnly   bool
		refusedCommit  bool
	}
	var cases []bound
	for _, experiment := range equivalents {
		publisher := rb.NewOrderPublisher(experiment.resilient)
		if experiment.unreported {
			publisher.CacheMetadata()
		}
		if experiment.impatient {
			publisher.Impatient()
		}
		cases = append(cases, bound{experiment.file, experiment.ref, publisher.Binding(), "order-publisher", experiment.expectedToFail, 0, false, false})
	}
	for _, experiment := range ledgerEquivalents {
		ledger := rb.NewLedgerWriter()
		if experiment.lazy {
			ledger.BeginsLazily()
		}
		cases = append(cases, bound{experiment.file, experiment.ref, ledger.Binding(), "ledger-writer", "", 0, false, false})
	}
	for _, experiment := range unreportedEquivalents {
		cases = append(cases, bound{experiment.file, experiment.ref, rb.Unreported(rb.NewOrderPublisher(true).Binding()), "order-publisher", "", 0, false, false})
	}
	for _, experiment := range groupEquivalents {
		cases = append(cases, bound{experiment.file, experiment.ref, rb.NewGroupClient(experiment.defect).Binding(), "group-client", "", 0, false, false})
	}
	for _, experiment := range consumerEquivalents {
		binding := rb.NewConsumerClient(experiment.defect).Binding()
		if experiment.unreported {
			binding = rb.Unreported(binding)
		}
		cases = append(cases, bound{experiment.file, experiment.ref, binding, "consumer-client", "", 0, false, false})
	}
	for _, experiment := range topicIncarnationEquivalents {
		binding := rb.NewConsumerClient(experiment.defect).Binding()
		if experiment.unreported {
			binding = rb.Unreported(binding)
		}
		cases = append(cases, bound{experiment.file, experiment.ref, binding, "consumer-client", "", 0, false, false})
	}
	for _, experiment := range overlappingInitEquivalents {
		binding := rb.NewConsumerClient(experiment.defect).Binding()
		if experiment.unreported {
			binding = rb.Unreported(binding)
		}
		cases = append(cases, bound{experiment.file, experiment.ref, binding, "consumer-client", "", 0, false, false})
	}
	for _, experiment := range transactionalOffsetEquivalents {
		binding := rb.NewConsumerClient(experiment.defect).Binding()
		if experiment.unreported {
			binding = rb.Unreported(binding)
		}
		cases = append(cases, bound{experiment.file, experiment.ref, binding, "consumer-client", "", 0, false, false})
	}
	for _, experiment := range producedAtEquivalents {
		binding := rb.NewConsumerClient(experiment.defect).Binding()
		if experiment.unreported {
			binding = rb.Unreported(binding)
		}
		cases = append(cases, bound{experiment.file, experiment.ref, binding, "consumer-client", "", experiment.version, false, false})
	}
	for _, experiment := range observedOnlyEquivalents {
		binding := rb.NewConsumerClient(rb.ConsumerHonest).Binding()
		if experiment.unreported {
			binding = rb.Unreported(binding)
		}
		cases = append(cases, bound{experiment.file, experiment.ref, binding, "consumer-client", "", 0, true, false})
	}
	for _, experiment := range producerTransactionEquivalents {
		binding := rb.NewConsumerClient(experiment.defect).Binding()
		if experiment.unreported {
			binding = rb.Unreported(binding)
		}
		cases = append(cases, bound{experiment.file, experiment.ref, binding, "consumer-client", "", 0, false, false})
	}
	for _, experiment := range append(append([]consumerEquivalent(nil), groupTransactionEquivalents...), refusedCommitEquivalents...) {
		binding := rb.NewConsumerClient(experiment.defect).Binding()
		if experiment.unreported {
			binding = rb.Unreported(binding)
		}
		cases = append(cases, bound{experiment.file, experiment.ref, binding, "consumer-client", "", 0, false, strings.Contains(experiment.file, "refused-commit")})
	}
	// a developer narrows a run to the fixtures whose name contains this text; the full set is what a build runs
	only := os.Getenv("KESTREL_EQUIVALENCE_ONLY")
	for i, experiment := range cases {
		if !selected(experiment.file) {
			continue
		}
		if only != "" && !strings.Contains(experiment.file, only) {
			continue
		}
		binding := experiment.binding
		d := s.instantiate(t, experiment.ref)
		if experiment.refusedCommit {
			refusedOffsetCommit(t, d)
		}
		if experiment.expectedToFail != "" {
			expectFailure(t, d, experiment.expectedToFail)
		}
		if experiment.produceVersion != 0 {
			exactProduceAt(t, d, experiment.produceVersion)
		}
		if experiment.observedOnly {
			observedOnly(t, d)
		}
		run := s.createBound(t, fmt.Sprintf("equivalence-%d", i), d, binding.Declaration(experiment.declaration, "1.0.0", interventionsOf(experiment.ref)...))
		ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
		result, events := s.finish(t, run.ID)
		if err := <-ended; err != nil {
			t.Fatalf("%s: %v", experiment.file, err)
		}
		// A receipt the tool never reported ends the run at the invocation that lacks it on both surfaces (the host admits each remote receipt as it arrives and the engine
		// admits each local binding's claims as its invocation returns), so the lane story before the same INVALID verdict is compared as well.
		derivation := ""
		if experiment.produceVersion != 0 {
			derivation = fmt.Sprintf("every exact Produce at v%d", experiment.produceVersion)
		}
		if experiment.observedOnly {
			derivation = "every answer observed only"
		}
		if experiment.refusedCommit {
			derivation = refusedCommitDerivation
		}
		got := shapeOf(experiment.ref, result, events, true, derivation)
		path := filepath.Join("..", "contracts", "equivalence", experiment.file+".shape")
		if update {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%s: the fixture both sides must produce is missing (%v); record it with KESTREL_UPDATE_EQUIVALENCE=1", experiment.file, err)
		}
		if string(want) != got {
			// the detail is not part of the shape, but a mismatch that is an infrastructure error must say which one
			t.Fatalf("%s: the remote binding's outcome is not the one the Java local binding's is (outcome detail: %q).\nfixture:\n%s\nremote:\n%s",
				experiment.file, result.GetOutcome().GetDetail(), want, got)
		}
	}
}

// expectFailure changes the outcome the definition requires of one named send from acknowledged to failed, leaving everything else as it was. The result
// is a derived definition and no longer the catalogue's revision, so it carries no revision, parameters or arguments: the form the Java side authors.
func expectFailure(t *testing.T, d *remotev1.ScenarioDefinition, send string) {
	t.Helper()
	d.Revision, d.Parameters, d.Arguments = "", nil, nil
	for _, a := range d.GetAssertions() {
		if sends := a.GetClientOperation(); sends != nil {
			for _, e := range sends.GetOperations() {
				if refText(e.GetAction()) == send {
					e.Outcome = remotev1.ClientOperationOutcome_CLIENT_OPERATION_OUTCOME_FAILED
					return
				}
			}
		}
	}
	t.Fatalf("the definition has no client operation expectation for %s", send)
}

// topicIncarnationEquivalents is the topic incarnation client (S24c): the honest application passes, and the ones that misreport, never send the Fetch or report nothing do not.
var topicIncarnationEquivalents = []consumerEquivalent{
	{"topic-incarnation", topicIncarnation, rb.ConsumerHonest, false},
	{"topic-incarnation-unreported", topicIncarnation, rb.ConsumerHonest, true},
	{"topic-incarnation-accepts-every-read", topicIncarnation, rb.AcceptsEveryRead, false},
	{"topic-incarnation-fetches-nothing", topicIncarnation, rb.FetchesNothing, false},
	{"topic-incarnation-reports-the-current-topic-id", topicIncarnation, rb.ReportsTheCurrentTopicID, false},
}

// interventionsOf is the explicit choice of a product action at each checkpoint a plan declares as an intervention: only the incarnation recipe declares any.
func interventionsOf(ref reference) []*remotev1.InterventionBinding {
	if ref == topicIncarnation {
		return pointerChoices()
	}
	return nil
}

// overlappingInitEquivalents is the overlapping initialization client (S24c): the honest application passes, and the ones that report nothing or send nothing do not.
var overlappingInitEquivalents = []consumerEquivalent{
	{"overlapping-init", overlappingInit, rb.ConsumerHonest, false},
	{"overlapping-init-unreported", overlappingInit, rb.ConsumerHonest, true},
	{"overlapping-init-transaction-sends-nothing", overlappingInit, rb.SkipsTheTransactionRequest, false},
}

// transactionalOffsetEquivalents is the transactional offset client (S24c): the honest application passes, and the ones that report nothing, report a pending offset as stable or never
// stage the offset do not.
var transactionalOffsetEquivalents = []consumerEquivalent{
	{"transactional-offset", transactionalOffset, rb.ConsumerHonest, false},
	{"transactional-offset-unreported", transactionalOffset, rb.ConsumerHonest, true},
	{"transactional-offset-reports-a-pending-offset-as-stable", transactionalOffset, rb.ReportsAPendingOffsetAsStable, false},
	{"transactional-offset-stages-nothing", transactionalOffset, rb.StagesNothing, false},
}
