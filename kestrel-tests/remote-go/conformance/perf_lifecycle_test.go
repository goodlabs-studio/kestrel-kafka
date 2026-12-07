// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// What a consumer pays for a KESTREL host and for the clusters it opens, measured the way a consumer meets it: over the remote API, with
// an unmodified Kafka client, against the real host and sidecar. These are benchmarks, not tests: they run only when asked for
// (go test -run '^$' -bench Lifecycle, or :kestrel-tests:remote-go:goBench), print what they measured, and fail only when the host
// misbehaves. Wall-clock numbers depend on the machine and on what else runs on it, so no budget is asserted here; the structural
// guarantees that make the numbers what they are (one sidecar per host, isolated sessions, a bounded number of runs) are tests, and
// docs/development/performance.md says how to read these numbers and which of them a consumer should hold itself to.
//
// The questions they answer, in the order a consumer meets them:
//
//	BenchmarkLifecycleColdHost            a host of its own: JVM launch, the first cluster (which starts the sidecar), finish, clean exit
//	BenchmarkLifecycleWarmSession         one more cluster on a host that is already up: create, finish
//	BenchmarkLifecycleConcurrentSessions  the same, from N consumers at once (N is capped at four: the cost, not a stress test)
//	BenchmarkLifecycleWorkload            what one fixed Kafka workload costs through a KESTREL-managed cluster; the same workload on a
//	                                      kfake cluster created directly is BenchmarkDirectWorkload in kestrel-backends/kfake/adapter/cluster
//
// Run them on a quiet machine, with -benchtime Nx (a few repetitions: a cold host is seconds), and compare like with like.

// benchWorkloadRecords and benchWorkloadBytes define the fixed workload. They are repeated, with the same values, in the direct
// benchmark (kestrel-backends/kfake/adapter/cluster/perf_direct_bench_test.go): change both or neither.
const (
	benchWorkloadRecords = 500
	benchWorkloadBytes   = 100
)

// benchOpen opens one single-broker, single-partition cluster on h and returns its session and bootstrap address.
func benchOpen(ctx context.Context, h *host, key, sess string) (id, bootstrap string, err error) {
	op, err := remotev1.NewSessionsClient(h.conn).CreateSession(h.principal(), createRequest(key, sess))
	if err != nil {
		return "", "", err
	}
	opened := op.GetCreateSession().GetOpened()
	if op.GetState() != remotev1.OperationState_SUCCEEDED || opened == nil || len(opened.GetBootstrapServers()) != 1 {
		return "", "", fmt.Errorf("the cluster did not open: %v", op)
	}
	return opened.GetSessionId(), opened.GetBootstrapServers()[0], nil
}

// benchFinish ends the session with its own credential.
func benchFinish(ctx context.Context, h *host, id, key, sess string) error {
	op, err := remotev1.NewSessionsClient(h.conn).FinishSession(withCredential(ctx, sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: key})
	if err != nil {
		return err
	}
	if op.GetState() != remotev1.OperationState_SUCCEEDED {
		return fmt.Errorf("the session did not finish: %v", op)
	}
	return nil
}

// benchHost starts a host that belongs to the benchmark, and stops it (requiring a clean exit) when the benchmark ends.
func benchHost(b *testing.B) *host {
	b.Helper()
	h, err := launchHost(b, secret())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(h.stop)
	return h
}

func perOp(b *testing.B, total time.Duration, unit string) {
	b.ReportMetric(float64(total.Milliseconds())/float64(b.N), unit)
}

func BenchmarkLifecycleColdHost(b *testing.B) {
	ctx := context.Background()
	var start, open, finish, stop time.Duration
	for i := 0; i < b.N; i++ {
		sess := secret()
		t0 := time.Now()
		h, err := launchHost(b, secret())
		if err != nil {
			b.Fatal(err)
		}
		t1 := time.Now()
		id, _, err := benchOpen(ctx, h, "cold-open", sess)
		if err != nil {
			h.stop()
			b.Fatal(err)
		}
		t2 := time.Now()
		if err := benchFinish(ctx, h, id, "cold-finish", sess); err != nil {
			h.stop()
			b.Fatal(err)
		}
		t3 := time.Now()
		h.stop()
		t4 := time.Now()
		start, open, finish, stop = start+t1.Sub(t0), open+t2.Sub(t1), finish+t3.Sub(t2), stop+t4.Sub(t3)
	}
	perOp(b, start, "host-start-ms/op")
	perOp(b, open, "first-open-ms/op")
	perOp(b, finish, "finish-ms/op")
	perOp(b, stop, "host-exit-ms/op")
}

func BenchmarkLifecycleWarmSession(b *testing.B) {
	ctx := context.Background()
	h := benchHost(b)
	// The first cluster starts the sidecar: that is the cold host's cost, not the warm session's.
	sess := secret()
	id, _, err := benchOpen(ctx, h, "prime-open", sess)
	if err != nil {
		b.Fatal(err)
	}
	if err := benchFinish(ctx, h, id, "prime-finish", sess); err != nil {
		b.Fatal(err)
	}
	var open, finish time.Duration
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sess := secret()
		t0 := time.Now()
		id, _, err := benchOpen(ctx, h, fmt.Sprintf("warm-open-%d", i), sess)
		if err != nil {
			b.Fatal(err)
		}
		t1 := time.Now()
		if err := benchFinish(ctx, h, id, fmt.Sprintf("warm-finish-%d", i), sess); err != nil {
			b.Fatal(err)
		}
		open, finish = open+t1.Sub(t0), finish+time.Since(t1)
	}
	b.StopTimer()
	b.ReportMetric(float64(open.Microseconds())/1000/float64(b.N), "open-ms/op")
	b.ReportMetric(float64(finish.Microseconds())/1000/float64(b.N), "finish-ms/op")
}

func BenchmarkLifecycleConcurrentSessions(b *testing.B) {
	for _, n := range []int{1, 2, 4} { // capped at four: this measures a cost, it is not a stress test
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			ctx := context.Background()
			h := benchHost(b)
			sess := secret()
			id, _, err := benchOpen(ctx, h, "prime-open", sess)
			if err != nil {
				b.Fatal(err)
			}
			if err := benchFinish(ctx, h, id, "prime-finish", sess); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			began := time.Now()
			for i := 0; i < b.N; i++ {
				var wg sync.WaitGroup
				errs := make(chan error, n)
				for c := 0; c < n; c++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						sess := secret()
						id, _, err := benchOpen(ctx, h, fmt.Sprintf("conc-open-%d-%d", i, c), sess)
						if err == nil {
							err = benchFinish(ctx, h, id, fmt.Sprintf("conc-finish-%d-%d", i, c), sess)
						}
						errs <- err
					}()
				}
				wg.Wait()
				close(errs)
				for err := range errs {
					if err != nil {
						b.Fatal(err)
					}
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(n*b.N)/time.Since(began).Seconds(), "sessions/s")
		})
	}
}

// benchWorkload is the fixed workload: benchWorkloadRecords records of benchWorkloadBytes bytes produced with acks=all and idempotence
// to one partition, every acknowledgment awaited, then every record read back by a consumer of its own. It returns what each half cost.
func benchWorkload(ctx context.Context, bootstrap string) (produce, consume time.Duration, err error) {
	value := make([]byte, benchWorkloadBytes)
	producer, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return 0, 0, err
	}
	defer producer.Close()
	began := time.Now()
	records := make([]*kgo.Record, benchWorkloadRecords)
	for i := range records {
		records[i] = &kgo.Record{Value: value}
	}
	if err := producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return 0, 0, err
	}
	produce = time.Since(began)

	consumer, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"t": {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		return 0, 0, err
	}
	defer consumer.Close()
	began = time.Now()
	for read := 0; read < benchWorkloadRecords; {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return 0, 0, err
		}
		read += fetches.NumRecords()
	}
	return produce, time.Since(began), nil
}

func BenchmarkLifecycleWorkload(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	h := benchHost(b)
	// The first cluster starts the sidecar: that is the cold host's cost (BenchmarkLifecycleColdHost), not the workload's.
	primed := secret()
	primeID, _, err := benchOpen(ctx, h, "prime-open", primed)
	if err != nil {
		b.Fatal(err)
	}
	if err := benchFinish(ctx, h, primeID, "prime-finish", primed); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	var open, produce, consume, finish time.Duration
	for i := 0; i < b.N; i++ {
		sess := secret()
		t0 := time.Now()
		id, bootstrap, err := benchOpen(ctx, h, fmt.Sprintf("work-open-%d", i), sess)
		if err != nil {
			b.Fatal(err)
		}
		open += time.Since(t0)
		p, c, err := benchWorkload(ctx, bootstrap)
		if err != nil {
			b.Fatal(err)
		}
		produce, consume = produce+p, consume+c
		t1 := time.Now()
		if err := benchFinish(ctx, h, id, fmt.Sprintf("work-finish-%d", i), sess); err != nil {
			b.Fatal(err)
		}
		finish += time.Since(t1)
	}
	// finish ends the session and returns its evidence: after a workload that is every request and response the cluster saw, so it
	// grows with the workload and has no counterpart in a direct cluster.
	b.ReportMetric(float64(open.Microseconds())/1000/float64(b.N), "open-ms/op")
	b.ReportMetric(float64(produce.Microseconds())/1000/float64(b.N), "produce-ms/op")
	b.ReportMetric(float64(consume.Microseconds())/1000/float64(b.N), "consume-ms/op")
	b.ReportMetric(float64(finish.Microseconds())/1000/float64(b.N), "finish-ms/op")
}
