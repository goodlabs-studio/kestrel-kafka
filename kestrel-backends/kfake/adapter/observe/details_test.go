// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package observe_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// observedOf sends req through a real client and returns the RequestObserved event recorded for the request of its API (the
// last one, the client may have asked for the cluster's metadata before).
func observedOf(t *testing.T, h *harness, cl *kgo.Client, req kmsg.Request) recorder.Event {
	t.Helper()
	rctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, _ = cl.Request(rctx, req) // the answer may be an error: what the request carried is what is observed
	s, err := h.rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var found *recorder.Event
	end := h.rec.Latest()
	for s.Position() <= end {
		ev := read(t, s, 1)[0]
		if ev.Kind == recorder.KindRequestObserved && ev.API == req.Key() {
			e := ev
			found = &e
		}
	}
	if found == nil {
		t.Fatalf("no request of api %d was observed", req.Key())
	}
	return *found
}

// sameKeys compares as a set: the client library orders the keys of a multi-key FindCoordinator itself (from a map), so the order
// the wire carries is the library's, not the test's. The recorder reports the order the wire carries.
func sameKeys(got []string, want ...string) bool {
	if len(got) != len(want) {
		return false
	}
	seen := map[string]bool{}
	for _, k := range got {
		seen[k] = true
	}
	for _, k := range want {
		if !seen[k] {
			return false
		}
	}
	return true
}

func TestRequestDetailsAreRecordedFromTheWireForTheRequestKindThatCarriesThem(t *testing.T) {
	h := newHarness(t)
	cl := h.client(t)

	fc := kmsg.NewPtrFindCoordinatorRequest()
	fc.Version, fc.CoordinatorType, fc.CoordinatorKeys = 4, 1, []string{"txn-1", "txn-2"}
	d := observedOf(t, h, cl, fc).Details
	if d == nil || d.CoordinatorKeys == nil || *d.CoordinatorKeys.KeyType != 1 || !sameKeys(d.CoordinatorKeys.Keys, "txn-1", "txn-2") || d.CoordinatorKeys.Truncated {
		t.Fatalf("a transaction lookup of two keys: %+v", d)
	}
	if d.Groups != nil || d.Topics != nil || d.ProduceCompression != nil || d.EndTxnCommit != nil {
		t.Fatalf("nothing else is reported for a FindCoordinator: %+v", d)
	}

	for _, commit := range []bool{true, false} {
		et := kmsg.NewPtrEndTxnRequest()
		et.Version, et.TransactionalID, et.ProducerID, et.Commit = 3, "txn", 1, commit
		d := observedOf(t, h, cl, et).Details
		if d == nil || d.EndTxnCommit == nil || *d.EndTxnCommit != commit {
			t.Fatalf("EndTxn commit=%v: %+v", commit, d)
		}
	}

	md := kmsg.NewPtrMetadataRequest()
	md.Version = 12
	byID := kmsg.NewMetadataRequestTopic()
	byID.TopicID = h.cluster.TopicInfo(topic).TopicID
	md.Topics = []kmsg.MetadataRequestTopic{byID}
	d = observedOf(t, h, cl, md).Details
	if d == nil || d.Topics == nil || len(d.Topics.Targets) != 1 || d.Topics.Targets[0].Topic.Name != topic || d.Topics.Targets[0].Topic.UnresolvedID != "" {
		t.Fatalf("a Metadata naming a topic by id reports the name the cluster knows it by: %+v", d)
	}
}

func TestAProducerClientsAcksAndCodecAreReadFromItsRequests(t *testing.T) {
	h := newHarness(t)
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(h.cluster.ListenAddrs()...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.LeaderAck()),
		kgo.DisableIdempotentWrite(),
		kgo.ProducerBatchCompression(kgo.GzipCompression()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	// A value a compressor can shrink: the client keeps the codec only when it pays.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: bytes.Repeat([]byte("kestrel"), 500)}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	s, err := h.rec.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	end := h.rec.Latest()
	for s.Position() <= end {
		ev := read(t, s, 1)[0]
		if ev.Kind != recorder.KindRequestObserved || ev.API != produceAPI {
			continue
		}
		d := ev.Details
		if ev.ProduceAcks == nil || *ev.ProduceAcks != 1 {
			t.Fatalf("acks=1 as the client configured them, in the typed member and not in the details: %v", ev.ProduceAcks)
		}
		if d == nil {
			t.Fatal("a Produce reports its compression")
		}
		if d.ProduceCompression == nil || len(d.ProduceCompression.Batches) != 1 || d.ProduceCompression.Batches[0].Codec != 1 ||
			d.ProduceCompression.Batches[0].Partition.Topic.Name != topic {
			t.Fatalf("one gzip batch for the topic's partition: %+v", d.ProduceCompression)
		}
		return
	}
	t.Fatal("the Produce was not observed")
}

func TestARequestOfAnotherKindIsRecordedWithNoDetails(t *testing.T) {
	h := newHarness(t)
	cl := h.client(t)
	hb := kmsg.NewPtrHeartbeatRequest()
	hb.Group, hb.MemberID = "g", "m"
	if ev := observedOf(t, h, cl, hb); ev.Details != nil {
		t.Fatalf("a Heartbeat has none of these details, and none is not an empty set: %+v", ev.Details)
	}
}

func TestAListThatDoesNotFitTheEventBoundIsCutByWholeEntriesAndMarked(t *testing.T) {
	h := newHarness(t, recorder.WithMaxEventBytes(200))
	cl := h.client(t)

	md := kmsg.NewPtrMetadataRequest()
	md.Version = 9
	var named []string
	for i := 0; i < 200; i++ {
		name := fmt.Sprintf("topic-%03d", i)
		named = append(named, name)
		mt := kmsg.NewMetadataRequestTopic()
		mt.Topic = &name
		md.Topics = append(md.Topics, mt)
	}
	topics := observedOf(t, h, cl, md).Details.Topics

	if !topics.Truncated || topics.Omitted <= 0 || len(topics.Targets) == 0 || len(topics.Targets)+topics.Omitted != 200 {
		t.Fatalf("a cut list says so and accounts for every topic: kept %d omitted %d truncated %v", len(topics.Targets), topics.Omitted, topics.Truncated)
	}
	for i, target := range topics.Targets {
		if target.Topic.Name != named[i] {
			t.Fatalf("what is kept is a prefix, none shortened or reordered: %q at %d", target.Topic.Name, i)
		}
	}
	if topics.AllTopics {
		t.Fatal("a request that names topics is not a request for every topic, cut or not")
	}
}
