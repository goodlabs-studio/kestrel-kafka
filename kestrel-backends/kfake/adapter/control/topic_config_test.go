// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// Given a topic created with max.message.bytes=200, when a client produces a record of 1000 bytes and then one of 50, then the
// first is refused with MESSAGE_TOO_LARGE by the broker itself (no fault is armed) and the second is acknowledged: a topic
// configuration is honoured, not merely stored.
func TestATopicConfigurationOfTheMaximumMessageSizeIsEnforcedByTheBroker(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", &wire.ClusterSpec{
		Brokers:      1,
		Topics:       []*wire.TopicSpec{{Name: "t", Partitions: 1, Configs: map[string]string{"max.message.bytes": "200"}}},
		KafkaRelease: &wire.KafkaRelease{Major: 3, Minor: 7}})
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.DefaultProduceTopic("t"),
		kgo.DisableIdempotentWrite(), kgo.RecordRetries(0), kgo.ProducerBatchMaxBytes(1_000_000), kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	err = cl.ProduceSync(ctx, &kgo.Record{Value: bytes.Repeat([]byte("x"), 1000)}).FirstErr()
	if !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("a record over the topic's maximum is refused by the broker: %v", err)
	}
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: bytes.Repeat([]byte("x"), 50)}).FirstErr(); err != nil {
		t.Fatalf("a record within it is acknowledged: %v", err)
	}
}
