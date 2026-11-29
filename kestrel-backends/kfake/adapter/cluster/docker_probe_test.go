// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The franz-go half of the Docker-network reachability witness (#55). It is not a test of this package: the
// Java witness (kestrel-tests/kfake-backend, DockerReachabilityWitness) compiles this package's test binary for
// Linux and runs it inside a container on a Docker network, where an unmodified franz-go client has to reach
// the brokers at the addresses they advertise. It does nothing unless the witness has set the variables below,
// so an ordinary `go test` is unaffected.
const (
	probeBootstrapEnv = "KESTREL_DOCKER_PROBE_BOOTSTRAP"
	probeHostEnv      = "KESTREL_DOCKER_PROBE_ADVERTISED_HOST"
	probeTopicEnv     = "KESTREL_DOCKER_PROBE_TOPIC"
	probePartitions   = "KESTREL_DOCKER_PROBE_PARTITIONS"
)

func TestFranzGoReachesTheAdvertisedBrokersFromInsideAContainerNetwork(t *testing.T) {
	bootstrap := os.Getenv(probeBootstrapEnv)
	if bootstrap == "" {
		t.Skipf("%s is not set: this is the container half of the Docker witness, run by it", probeBootstrapEnv)
	}
	host := os.Getenv(probeHostEnv)
	topic := os.Getenv(probeTopicEnv)
	var partitions int
	if _, err := fmt.Sscanf(os.Getenv(probePartitions), "%d", &partitions); err != nil || host == "" || topic == "" || partitions < 1 {
		t.Fatalf("the witness set the probe incompletely: host %q topic %q partitions %q", host, topic, os.Getenv(probePartitions))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	seeds := strings.Split(bootstrap, ",")

	producer, err := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	// Every broker is discovered through Metadata and is advertised at the host the harness asked for.
	metadata, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, producer)
	if err != nil {
		t.Fatalf("Metadata through %v: %v", seeds, err)
	}
	var advertised []string
	for _, b := range metadata.Brokers {
		advertised = append(advertised, fmt.Sprintf("%d=%s:%d", b.NodeID, b.Host, b.Port))
		if b.Host != host {
			t.Errorf("broker %d is advertised as %s, not at %s", b.NodeID, b.Host, host)
		}
	}
	sort.Strings(advertised)

	// And it is the advertised address that works: a record to every partition (the leaders are the brokers
	// the client has to connect to) and every record read back by an independent consumer.
	for p := 0; p < partitions; p++ {
		res := producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: int32(p), Value: []byte(fmt.Sprintf("p%d", p))})
		if err := res.FirstErr(); err != nil {
			t.Fatalf("produce to partition %d: %v", p, err)
		}
	}
	offsets := map[int32]kgo.Offset{}
	for p := 0; p < partitions; p++ {
		offsets[int32(p)] = kgo.NewOffset().AtStart()
	}
	consumer, err := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	read := 0
	for read < partitions {
		fetches := consumer.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			t.Fatalf("read %d of %d records: %v", read, partitions, err)
		}
		fetches.EachError(func(topic string, p int32, err error) { t.Errorf("fetch %s/%d: %v", topic, p, err) })
		read += fetches.NumRecords()
	}
	if t.Failed() {
		return
	}
	// The marker the witness looks for: what was seen, from the client's side.
	fmt.Printf("PROBE-OK client=franz-go brokers=%d advertised=%s produced=%d consumed=%d\n",
		len(metadata.Brokers), strings.Join(advertised, ","), partitions, read)
}
