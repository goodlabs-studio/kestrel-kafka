package cluster

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// What a client does when the membership of the cluster changes under it (#94), with franz-go as the client:
// the same witness as the Java suite's ClientRecoveryTest, from an independent client implementation. A
// producer and a consumer that are in the middle of working keep working, and nothing the producer was told
// was stored is missing from the log.
//
// It synchronises on what the clients have done, never on sleeping: the change is made once both have made
// progress, and the run goes on once records sent after the change have been acknowledged and read. The bound
// is the limit on failure, not the means of waiting. kfake reassigns every partition leader on every change
// (ADR-0011), so the topic has a partition per broker and the producer writes to all of them.

const (
	recoveryTopic      = "recovery-topic"
	recoveryPartitions = 6
	recoveryBrokers    = 3
	recoveryProgress   = 100
	recoveryBound      = 60 * time.Second
)

// recoveryWork is a producer and a consumer running for the length of a test. The value of every record is
// its sequence number, so what was sent, acknowledged and read are told apart without trusting a client.
type recoveryWork struct {
	t        *testing.T
	producer *kgo.Client
	consumer *kgo.Client

	next            atomic.Int64
	firstAfter      atomic.Int64
	producing       atomic.Bool
	producerStopped chan struct{}
	stopConsumer    context.CancelFunc
	consumerStopped chan struct{}

	mu           sync.Mutex
	acknowledged map[int64]bool
	read         map[int64]bool
	failures     []error
}

func startRecovery(t *testing.T, c *Cluster) *recoveryWork {
	t.Helper()
	seeds := kgo.SeedBrokers(c.Addrs()...)
	producer, err := kgo.NewClient(seeds,
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordRetries(1000),
		kgo.RecordDeliveryTimeout(30*time.Second),
		kgo.ProduceRequestTimeout(5*time.Second),
		kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }),
	)
	if err != nil {
		t.Fatal(err)
	}
	partitions := map[int32]kgo.Offset{}
	for p := int32(0); p < recoveryPartitions; p++ {
		partitions[p] = kgo.NewOffset().AtStart()
	}
	consumer, err := kgo.NewClient(seeds,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{recoveryTopic: partitions}),
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	if err != nil {
		producer.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &recoveryWork{
		t: t, producer: producer, consumer: consumer, stopConsumer: cancel,
		consumerStopped: make(chan struct{}),
		producerStopped: make(chan struct{}),
		acknowledged:    map[int64]bool{}, read: map[int64]bool{},
	}
	w.firstAfter.Store(-1)
	w.producing.Store(true)
	t.Cleanup(w.close)
	go w.produce()
	go w.consume(ctx)
	return w
}

func (w *recoveryWork) fail(err error) {
	w.mu.Lock()
	w.failures = append(w.failures, err)
	w.mu.Unlock()
}

func sequenceValue(n int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }

func (w *recoveryWork) produce() {
	defer close(w.producerStopped)
	inFlight := make(chan struct{}, 50)
	for w.producing.Load() {
		select {
		case inFlight <- struct{}{}:
		case <-time.After(100 * time.Millisecond):
			continue
		}
		time.Sleep(time.Millisecond) // a steady load, not a flood of events
		n := w.next.Add(1) - 1
		record := &kgo.Record{Topic: recoveryTopic, Partition: int32(n % recoveryPartitions), Value: sequenceValue(n)}
		w.producer.Produce(context.Background(), record, func(_ *kgo.Record, err error) {
			<-inFlight
			if err != nil {
				w.fail(fmt.Errorf("record %d was not delivered: %w", n, err))
				return
			}
			w.mu.Lock()
			w.acknowledged[n] = true
			w.mu.Unlock()
		})
	}
}

func (w *recoveryWork) consume(ctx context.Context) {
	defer close(w.consumerStopped)
	for ctx.Err() == nil {
		fetches := w.consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			// A fetch that fails while the cluster changes is retried by the client; it is an error here
			// only if the client never recovers, which the progress check reports.
			_ = topic
			_ = partition
			_ = err
		})
		fetches.EachRecord(func(r *kgo.Record) {
			w.mu.Lock()
			w.read[int64(binary.BigEndian.Uint64(r.Value))] = true
			w.mu.Unlock()
		})
	}
}

func (w *recoveryWork) markTheChange() { w.firstAfter.Store(w.next.Load()) }

func countFrom(set map[int64]bool, from int64) int {
	n := 0
	for s := range set {
		if s >= from {
			n++
		}
	}
	return n
}

func (w *recoveryWork) describe() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return fmt.Sprintf("sent %d, acknowledged %d, read %d, failures %v", w.next.Load(), len(w.acknowledged), len(w.read), w.failures)
}

func (w *recoveryWork) await(done func() bool, message func() string) {
	w.t.Helper()
	deadline := time.Now().Add(recoveryBound)
	for !done() {
		w.mu.Lock()
		failed := len(w.failures) > 0
		w.mu.Unlock()
		if failed {
			w.t.Fatalf("a client failed: %s", w.describe())
		}
		if time.Now().After(deadline) {
			w.t.Fatal(message())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (w *recoveryWork) awaitProgress(when string) {
	w.t.Helper()
	w.await(func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return len(w.acknowledged) >= recoveryProgress && len(w.read) >= recoveryProgress
	}, func() string { return "no progress " + when + ": " + w.describe() })
}

func (w *recoveryWork) awaitProgressSinceTheChange(when string) {
	w.t.Helper()
	from := w.firstAfter.Load()
	w.await(func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return countFrom(w.acknowledged, from) >= recoveryProgress && countFrom(w.read, from) >= recoveryProgress
	}, func() string {
		overall := w.describe()
		w.mu.Lock()
		defer w.mu.Unlock()
		return fmt.Sprintf("the clients did not recover %s: %s, acknowledged since the change %d, read since the change %d",
			when, overall, countFrom(w.acknowledged, from), countFrom(w.read, from))
	})
}

// finish stops the producer, waits until everything it sent is acknowledged and the consumer has read all of
// it, then reads the log with a fresh client: the independent check that nothing acknowledged is missing and
// that no record is in the log twice.
func (w *recoveryWork) finish(c *Cluster) {
	w.t.Helper()
	w.producing.Store(false)
	<-w.producerStopped // nothing is sent from here on, so what is flushed and counted is all of it
	flush, cancel := context.WithTimeout(context.Background(), recoveryBound)
	defer cancel()
	if err := w.producer.Flush(flush); err != nil {
		w.t.Fatalf("the producer could not flush: %v (%s)", err, w.describe())
	}
	sent := w.next.Load()
	w.await(func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return int64(len(w.acknowledged)+len(w.failures)) >= sent
	}, func() string { return "records were never acknowledged or failed: " + w.describe() })
	w.mu.Lock()
	if len(w.failures) > 0 || int64(len(w.acknowledged)) != sent {
		w.mu.Unlock()
		w.t.Fatalf("a send failed even though the client could retry: %s", w.describe())
	}
	acknowledged := make(map[int64]bool, len(w.acknowledged))
	for n := range w.acknowledged {
		acknowledged[n] = true
	}
	w.mu.Unlock()

	copies := w.readLog(c)
	for n := range acknowledged {
		if copies[n] == 0 {
			w.t.Errorf("record %d was acknowledged and is not in the log", n)
		}
	}
	for n, copiesOfIt := range copies {
		if copiesOfIt != 1 {
			w.t.Errorf("record %d is in the log %d times: an idempotent producer's retries never duplicate a record", n, copiesOfIt)
		}
	}
	w.await(func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		for n := range acknowledged {
			if !w.read[n] {
				return false
			}
		}
		return true
	}, func() string { return "the consumer never read every record the log holds: " + w.describe() })
}

// readLog reads every partition from its start to the end it had when reading began.
func (w *recoveryWork) readLog(c *Cluster) map[int64]int {
	w.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()...))
	if err != nil {
		w.t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), recoveryBound)
	defer cancel()
	list := kmsg.NewPtrListOffsetsRequest()
	list.ReplicaID = -1
	topic := kmsg.NewListOffsetsRequestTopic()
	topic.Topic = recoveryTopic
	for p := int32(0); p < recoveryPartitions; p++ {
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition = p
		part.Timestamp = -1 // the end of the log
		topic.Partitions = append(topic.Partitions, part)
	}
	list.Topics = append(list.Topics, topic)
	resp, err := list.RequestWith(ctx, cl)
	if err != nil {
		cl.Close()
		w.t.Fatalf("could not read the ends of the log: %v", err)
	}
	cl.Close()
	ends := map[int32]int64{}
	for _, tp := range resp.Topics {
		for _, p := range tp.Partitions {
			if p.ErrorCode != 0 {
				w.t.Fatalf("the end of partition %d: error code %d", p.Partition, p.ErrorCode)
			}
			ends[p.Partition] = p.Offset
		}
	}

	start := map[int32]kgo.Offset{}
	for p := int32(0); p < recoveryPartitions; p++ {
		start[p] = kgo.NewOffset().AtStart()
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{recoveryTopic: start}))
	if err != nil {
		w.t.Fatal(err)
	}
	defer reader.Close()
	copies := map[int64]int{}
	at := map[int32]int64{}
	for {
		done := true
		for p, end := range ends {
			if at[p] < end {
				done = false
			}
		}
		if done {
			return copies
		}
		fetches := reader.PollFetches(ctx)
		if ctx.Err() != nil {
			w.t.Fatalf("the log could not be read to its end: %v", ends)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			copies[int64(binary.BigEndian.Uint64(r.Value))]++
			at[r.Partition] = r.Offset + 1
		})
	}
}

func (w *recoveryWork) close() {
	w.producing.Store(false)
	<-w.producerStopped
	w.stopConsumer()
	<-w.consumerStopped
	w.producer.Close()
	w.consumer.Close()
}

// leaderOf is the leader of one partition of the topic, as a client reads it from Metadata.
func leaderOf(t *testing.T, c *Cluster, partition int32) int32 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), recoveryBound)
	defer cancel()
	req := kmsg.NewPtrMetadataRequest()
	topic := kmsg.NewMetadataRequestTopic()
	name := recoveryTopic
	topic.Topic = &name
	req.Topics = append(req.Topics, topic)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	for _, tp := range resp.Topics {
		for _, p := range tp.Partitions {
			if p.Partition == partition {
				return p.Leader
			}
		}
	}
	t.Fatalf("Metadata does not list partition %d of %s", partition, recoveryTopic)
	return -1
}

// placeALeaderOffTheController makes a broker other than the controller the leader of partition 0 and returns
// it. kfake gives every partition a random leader, so whether any partition is led by a broker other than the
// controller is chance (none is with probability (1/brokers)^partitions); the precondition of the removal is
// therefore set with the cluster's own control instead of hoped for, and then checked as a client sees it.
func placeALeaderOffTheController(t *testing.T, c *Cluster) int32 {
	t.Helper()
	target := int32(-1)
	for _, id := range ids(metadataBrokers(t, c.Addrs()[0])) {
		if id != c.Controller() {
			target = id
			break
		}
	}
	if target < 0 {
		t.Fatal("the cluster has no broker other than the controller")
	}
	if err := c.MoveLeader(recoveryTopic, 0, target); err != nil {
		t.Fatalf("could not move the leader of partition 0 to broker %d: %v", target, err)
	}
	if got := leaderOf(t, c, 0); got != target || got == c.Controller() {
		t.Fatalf("partition 0 is led by broker %d, want broker %d, which is not the controller %d", got, target, c.Controller())
	}
	return target
}

// The placement does not depend on where kfake happened to put the leaders: with the controller leading every
// partition, which kfake's random choice can produce, a broker other than the controller still ends up
// leading one.
func TestAnotherBrokerCanBeMadeToLeadWhenTheControllerLeadsEverything(t *testing.T) {
	c := startRecoveryCluster(t)
	for p := int32(0); p < recoveryPartitions; p++ {
		if err := c.MoveLeader(recoveryTopic, p, c.Controller()); err != nil {
			t.Fatal(err)
		}
	}
	if got := placeALeaderOffTheController(t, c); got == c.Controller() {
		t.Fatalf("broker %d is the controller", got)
	}
}

func startRecoveryCluster(t *testing.T) *Cluster {
	t.Helper()
	c, err := Start(Spec{
		Brokers: recoveryBrokers, Major: 3, Minor: 7,
		Topics: []Topic{{Name: recoveryTopic, Partitions: recoveryPartitions}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestAFranzGoProducerAndConsumerKeepWorkingWhenABrokerIsAdded(t *testing.T) {
	c := startRecoveryCluster(t)
	w := startRecovery(t, c)
	w.awaitProgress("before the broker was added")

	if _, err := c.AddBroker(-1); err != nil {
		t.Fatal(err)
	}
	w.markTheChange()
	if got := ids(metadataBrokers(t, c.Addrs()[0])); len(got) != recoveryBrokers+1 {
		t.Fatalf("the broker is part of the cluster: %v", got)
	}

	w.awaitProgressSinceTheChange("after a broker was added")
	w.finish(c)
}

func TestAFranzGoProducerAndConsumerKeepWorkingWhenABrokerTheyAreConnectedToIsRemoved(t *testing.T) {
	c := startRecoveryCluster(t)
	var closes struct {
		sync.Mutex
		reasons []CloseReason
	}
	c.Transport().Observe(closeRecorder(func(r CloseReason) {
		closes.Lock()
		closes.reasons = append(closes.reasons, r)
		closes.Unlock()
	}))
	// A broker that leads a partition the producer writes to, so the clients hold a connection to it and
	// are using it; never the controller, which kfake cannot replace (ADR-0011). The placement is set before
	// the clients connect, because kfake's own is random and may leave the controller leading everything.
	removed := placeALeaderOffTheController(t, c)
	w := startRecovery(t, c)
	w.awaitProgress("before the broker was removed")
	if err := c.RemoveBroker(removed); err != nil {
		t.Fatal(err)
	}
	w.markTheChange()

	if got := ids(metadataBrokers(t, c.Addrs()[0])); len(got) != recoveryBrokers-1 {
		t.Fatalf("the broker is gone for clients: %v", got)
	}
	closes.Lock()
	ended := false
	for _, r := range closes.reasons {
		ended = ended || r == CloseBrokerRemoved
	}
	closes.Unlock()
	if !ended {
		t.Fatalf("the connections of the removed broker were not ended")
	}

	w.awaitProgressSinceTheChange(fmt.Sprintf("after broker %d was removed", removed))
	w.finish(c)
}
