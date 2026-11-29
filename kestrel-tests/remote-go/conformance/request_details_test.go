// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The typed details of a request (ADR-0006, amendment of #56): each is one optional member
// of RequestObserved.details, set only when the session reported it, never defaulted.

var requestDetailCapabilities = []string{
	"observation.field.request-observed.coordinator-keys",
	"observation.field.request-observed.groups",
	"observation.field.request-observed.topics",
	"observation.field.request-observed.produce-acks",
	"observation.field.request-observed.produce-compression",
	"observation.field.request-observed.end-txn-commit",
}

// requestsOf returns the request-observed bodies of a trace, in order.
func requestsOf(events []*remotev1.ObservedEvent) []*remotev1.ObservedEvent_RequestObserved {
	var out []*remotev1.ObservedEvent_RequestObserved
	for _, e := range events {
		if r := e.GetRequestObserved(); r != nil {
			out = append(out, r)
		}
	}
	return out
}

func TestC169_theTypedDetailsOfRequestsReachTheRemoteConsumerExactlyAsTheWireCarriedThemAndAreNotSetForOtherRequests(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	for _, capability := range requestDetailCapabilities {
		if !contains(opened.GetCapabilityIds(), capability) {
			t.Fatalf("the session advertises %s: %v", capability, opened.GetCapabilityIds())
		}
	}

	// An unmodified producer: acks=1 and a compressed batch.
	compressed, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.DefaultProduceTopic("t"), kgo.RequiredAcks(kgo.LeaderAck()),
		kgo.DisableIdempotentWrite(), kgo.ProducerBatchCompression(kgo.GzipCompression()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := compressed.ProduceSync(ctx, &kgo.Record{Value: bytes.Repeat([]byte("kestrel"), 500)}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	compressed.Close()

	// An unmodified transactional producer: one commit and one abort.
	txn, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.DefaultProduceTopic("t"), kgo.TransactionalID("detail-txn"))
	if err != nil {
		t.Fatal(err)
	}
	for _, end := range []kgo.TransactionEndTry{kgo.TryCommit, kgo.TryAbort} {
		if err := txn.BeginTransaction(); err != nil {
			t.Fatalf("begin: %v", err)
		}
		if err := txn.ProduceSync(ctx, &kgo.Record{Value: []byte("in a transaction")}).FirstErr(); err != nil {
			t.Fatalf("produce in a transaction: %v", err)
		}
		if err := txn.EndTransaction(ctx, end); err != nil {
			t.Fatalf("end: %v", err)
		}
	}
	txn.Close()

	// An unmodified group consumer: it looks up its coordinator, asks for its offsets, and leaves.
	group, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.ConsumerGroup("detail-group"), kgo.ConsumeTopics("t"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	for got := 0; got == 0; {
		got = group.PollFetches(ctx).NumRecords()
		if ctx.Err() != nil {
			t.Fatal("the group member never fetched")
		}
	}
	group.Close()

	events := eventsOf(t, f.finish(t, id, "f"))
	requests := requestsOf(events)

	var acksOne, gzip, commits, aborts, groupLookups, txnLookups, fetches, leaves, metadata int
	for _, r := range requests {
		d := r.GetDetails()
		set := func() bool { return d != nil }
		switch r.GetApiKey() {
		case 0: // Produce
			if r.ProduceAcks == nil {
				t.Fatalf("every Produce carries its acks, 0 included, as the typed member and not in its details: %v", r)
			}
			if set() && d.GetProduceCompression() != nil && r.GetProduceAcks() == 1 {
				for _, b := range d.GetProduceCompression().GetBatches() {
					if b.GetCodec() == 1 {
						gzip++
					}
				}
				acksOne++
			}
		case 26: // EndTxn
			if !set() || d.EndTxnCommit == nil {
				t.Fatalf("every EndTxn carries its commit flag, an abort included: %v", r)
			}
			if d.GetEndTxnCommit() {
				commits++
			} else {
				aborts++
			}
		case 10: // FindCoordinator
			keys := d.GetCoordinatorKeys()
			if keys == nil || keys.GetTruncated() {
				t.Fatalf("a lookup names its keys: %v", r)
			}
			for _, key := range keys.GetKeys() {
				switch {
				case key == "detail-group" && keys.KeyType != nil && keys.GetKeyType() == 0:
					groupLookups++
				case key == "detail-txn" && keys.KeyType != nil && keys.GetKeyType() == 1:
					txnLookups++
				}
			}
		case 9: // OffsetFetch
			for _, g := range d.GetGroups().GetGroups() {
				if g == "detail-group" {
					fetches++
				}
			}
		case 13: // LeaveGroup
			if groups := d.GetGroups().GetGroups(); len(groups) == 1 && groups[0] == "detail-group" {
				leaves++
			}
		case 2: // ListOffsets names topics and partitions too
			if d.GetTopics() == nil {
				t.Fatalf("a ListOffsets names its topics: %v", r)
			}
		case 3: // Metadata
			for _, target := range d.GetTopics().GetTargets() {
				if target.GetTopicName() == "t" && target.Partition == nil {
					metadata++
				}
			}
		default:
			if set() && (d.GetCoordinatorKeys() != nil || d.GetGroups() != nil || d.GetTopics() != nil ||
				d.GetProduceCompression() != nil || d.EndTxnCommit != nil) {
				t.Fatalf("api %d carries none of these details, and none must be set for it: %v", r.GetApiKey(), d)
			}
		}
		if set() && r.GetApiKey() != 26 && d.EndTxnCommit != nil {
			t.Fatalf("a detail of another API on api %d: %v", r.GetApiKey(), d)
		}
	}
	for name, n := range map[string]int{
		"a Produce with acks 1 and a gzip batch": gzip, "a Produce with acks 1": acksOne, "an EndTxn that commits": commits,
		"an EndTxn that aborts": aborts, "a lookup of the consumer group": groupLookups, "a lookup of the transactional id": txnLookups,
		"an OffsetFetch of the group": fetches, "a LeaveGroup of the group": leaves, "a Metadata that names the topic": metadata,
	} {
		if n == 0 {
			t.Fatalf("the finished trace holds no request of the kind %q: %d requests observed", name, len(requests))
		}
	}
}

// detailReading is how a remote reader of RequestDetails reads what it is given, as the contract says.
type keyTypeReading int

const (
	keyTypeNotReported keyTypeReading = iota // not set: the version has no key type
	keyTypeGroup
	keyTypeTransaction
	keyTypeShare
	keyTypeUnrecognised // a value of a newer schema: kept as a number, never read as a group
)

func readKeyType(k *remotev1.CoordinatorKeys) keyTypeReading {
	if k.KeyType == nil {
		return keyTypeNotReported
	}
	switch k.GetKeyType() {
	case 0:
		return keyTypeGroup
	case 1:
		return keyTypeTransaction
	case 2:
		return keyTypeShare
	}
	return keyTypeUnrecognised
}

// readComplete is whether a reader may conclude a request did not name an entity: only when its list is whole.
func readComplete(truncated bool) bool { return !truncated }

func TestC170_aReaderNeverReadsAnUnsetDetailAsAValueACutListAsCompleteOrAnUnknownKeyTypeAsAGroup(t *testing.T) {
	var none *remotev1.RequestDetails
	if none.GetCoordinatorKeys() != nil || none.GetGroups() != nil || none.GetTopics() != nil || none.GetProduceCompression() != nil {
		t.Fatal("an event with no details reports none of them")
	}
	empty := &remotev1.RequestDetails{}
	if empty.EndTxnCommit != nil || empty.GetCoordinatorKeys() != nil {
		t.Fatal("members that are not set are not zero, false or empty: they are not reported")
	}

	zero, one := int32(0), int32(1)
	acks := &remotev1.RequestDetails{EndTxnCommit: new(bool)}
	if acks.EndTxnCommit == nil || acks.GetEndTxnCommit() {
		t.Fatal("a commit flag of false is a carried value, distinct from not reported")
	}

	if readKeyType(&remotev1.CoordinatorKeys{}) != keyTypeNotReported {
		t.Fatal("a version that has no key type is read as not reported, never as a group")
	}
	if readKeyType(&remotev1.CoordinatorKeys{KeyType: &zero}) != keyTypeGroup || readKeyType(&remotev1.CoordinatorKeys{KeyType: &one}) != keyTypeTransaction {
		t.Fatal("0 is a group and 1 a transactional id")
	}
	newer := int32(77)
	if got := readKeyType(&remotev1.CoordinatorKeys{KeyType: &newer}); got != keyTypeUnrecognised {
		t.Fatalf("a key type of a newer schema stays unrecognised and is never read as a group: %v", got)
	}

	cut := &remotev1.RequestTopics{Targets: []*remotev1.RequestTopics_Target{{Topic: &remotev1.RequestTopics_Target_TopicName{TopicName: "a"}}}, Truncated: true}
	if readComplete(cut.GetTruncated()) {
		t.Fatalf("a cut list is a prefix: a reader never concludes from it that a topic was not named (%d kept)", len(cut.GetTargets()))
	}
	if !readComplete((&remotev1.RequestGroups{Groups: []string{"g"}}).GetTruncated()) {
		t.Fatal("a list that was not cut is whole")
	}
}
