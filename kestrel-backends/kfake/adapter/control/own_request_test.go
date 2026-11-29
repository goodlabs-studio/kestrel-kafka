// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func transactionQuery(id string) *wire.StateQuery {
	return &wire.StateQuery{Query: &wire.StateQuery_TransactionState{TransactionState: &wire.TransactionStateQuery{TransactionalId: id}}}
}

func (h *harness) transactionState(t *testing.T, id string) *wire.TransactionStateValue {
	t.Helper()
	snap, err, _ := h.readState("s1", transactionQuery(id), wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED)
	if err != nil {
		t.Fatal(err)
	}
	return snap.GetPresent().GetTransactionState()
}

func transactionalClient(t *testing.T, addrs []string, id string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.TransactionalID(id), kgo.TransactionTimeout(45*time.Second),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// Given a producer with a transaction open, when the transaction state of its id is read, then the cluster's own answer says
// it is ongoing with the partition added and the timeout asked for; after the commit nothing is open, and an id the cluster
// never saw does not exist, which is not an empty transaction.
func TestTheTransactionStateOfAnIdIsTheClustersOwnAnswerAndAnUnknownIdDoesNotExist(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	cl := transactionalClient(t, started.BootstrapAddresses, "tx-1")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, &kgo.Record{Partition: 0, Value: []byte("in-flight")}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	open := h.transactionState(t, "tx-1")
	if !open.GetExists() || open.GetState() != "Ongoing" || open.GetTimeoutMs() != 45000 || open.GetProducerId() < 0 || open.StartMs == nil {
		t.Fatalf("a transaction is open: %v", open)
	}
	if got := open.GetPartitions(); len(got) != 1 || got[0].GetTopic() != "t" || got[0].GetPartition() != 0 {
		t.Fatalf("the partition the transaction added: %v", got)
	}

	if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	closed := h.transactionState(t, "tx-1")
	if !closed.GetExists() || closed.GetState() != "Empty" || closed.StartMs != nil || len(closed.GetPartitions()) != 0 {
		t.Fatalf("nothing is open after the commit, and no start is invented: %v", closed)
	}
	if never := h.transactionState(t, "never-used"); never.GetExists() || never.GetState() != "" || never.GetProducerId() != 0 {
		t.Fatalf("an id the cluster never saw does not exist: %v", never)
	}
}

// Given a session whose trace and connection accounting are watched, when the transaction state is read many times, then the
// backend's own requests leave no trace of themselves: no request is observed for DescribeTransactions, no connection is
// accepted or closed in the accounting or the stream, and the requests of the system under test are attributed as before. The
// origin of a request is established by the backend: a client that sends the same request over a socket is observed.
func TestTheBackendsOwnRequestsAreNeverObservedCountedOrAccounted(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	cl := transactionalClient(t, started.BootstrapAddresses, "tx-1")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, &kgo.Record{Partition: 0, Value: []byte("v")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	before := []counts{h.connectionStats(t, 0), h.connectionStats(t, 1), h.connectionStats(t, 2)}

	events := h.closeAndCollect("s1", func() {
		for i := 0; i < 10; i++ {
			if got := h.transactionState(t, "tx-1"); got.GetState() != "Ongoing" {
				t.Fatalf("read %d: %v", i, got)
			}
		}
		after := []counts{h.connectionStats(t, 0), h.connectionStats(t, 1), h.connectionStats(t, 2)}
		for i := range before {
			if after[i] != before[i] {
				t.Fatalf("broker %d: reading the state changed the connection accounting, %+v then %+v", i, before[i], after[i])
			}
		}
		// The system under test goes on and is observed as it was, and the very same request sent by a client over a
		// socket is the system under test's, observed like any other.
		describe := kmsg.NewPtrDescribeTransactionsRequest()
		describe.TransactionalIDs = []string{"tx-1"}
		if _, err := cl.Request(ctx, describe); err != nil {
			t.Fatal(err)
		}
		if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
			t.Fatal(err)
		}
	})

	const describeTransactions = 65
	endTxn, describes := 0, 0
	for _, ev := range events {
		if ro := ev.GetRequestObserved(); ro != nil {
			if ro.ApiKey == describeTransactions {
				describes++
			}
			if ro.ApiKey == 26 {
				endTxn++
			}
		}
	}
	if describes != 1 {
		t.Fatalf("only the client's own DescribeTransactions is observed (ten reads of the backend's were not): %d", describes)
	}
	if endTxn != 1 {
		t.Fatalf("the client's own EndTxn is observed once: %d", endTxn)
	}
}
