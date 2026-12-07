// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The baselines against which a KESTREL-managed cluster is judged: the same cluster and the same workload with no host, no remote API
// and no JVM in between. The managed counterparts are the BenchmarkLifecycle* benchmarks of kestrel-tests/remote-go/conformance
// (perf_lifecycle_test.go), which define the workload; the constants below repeat its values and must change together with them.
//
//	BenchmarkDirectKfakeCluster   a kfake cluster started and closed in process: the floor of any simulated cluster
//	BenchmarkDirectAdapterCluster the cluster the sidecar creates for a session (kfake plus KESTREL's transport, recorder and fault
//	                              engine), started and closed in process: what a session costs once the host's own overhead is removed
//	BenchmarkDirectWorkload       the fixed workload against that cluster, directly
//
// They are benchmarks: they run only with -bench, and assert nothing about time.
const (
	directWorkloadRecords = 500
	directWorkloadBytes   = 100
)

func BenchmarkDirectKfakeCluster(b *testing.B) {
	for i := 0; i < b.N; i++ {
		c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "t"))
		if err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
}

func BenchmarkDirectAdapterCluster(b *testing.B) {
	for i := 0; i < b.N; i++ {
		c, err := Start(Spec{Brokers: 1, Topics: []Topic{{Name: "t", Partitions: 1}}, Major: 3, Minor: 7})
		if err != nil {
			b.Fatal(err)
		}
		c.Close()
	}
}

// directWorkload is the same workload as benchWorkload in the managed benchmark: directWorkloadRecords records of directWorkloadBytes
// bytes produced with acks=all to one partition, every acknowledgment awaited, then every record read back by a consumer of its own.
func directWorkload(ctx context.Context, bootstrap string) (produce, consume time.Duration, err error) {
	value := make([]byte, directWorkloadBytes)
	producer, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return 0, 0, err
	}
	defer producer.Close()
	began := time.Now()
	records := make([]*kgo.Record, directWorkloadRecords)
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
	for read := 0; read < directWorkloadRecords; {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return 0, 0, err
		}
		read += fetches.NumRecords()
	}
	return produce, time.Since(began), nil
}

func BenchmarkDirectWorkload(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	var produce, consume time.Duration
	for i := 0; i < b.N; i++ {
		c, err := Start(Spec{Brokers: 1, Topics: []Topic{{Name: "t", Partitions: 1}}, Major: 3, Minor: 7})
		if err != nil {
			b.Fatal(err)
		}
		p, cn, err := directWorkload(ctx, c.Addrs()[0])
		c.Close()
		if err != nil {
			b.Fatal(err)
		}
		produce, consume = produce+p, consume+cn
	}
	b.ReportMetric(float64(produce.Microseconds())/1000/float64(b.N), "produce-ms/op")
	b.ReportMetric(float64(consume.Microseconds())/1000/float64(b.N), "consume-ms/op")
}
