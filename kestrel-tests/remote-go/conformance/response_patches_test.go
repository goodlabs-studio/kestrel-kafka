// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// C200 and C201 (#56, G12 and G13): the Metadata, Fetch, Produce and administrative response patches over the remote
// protocol, against the real sidecar and with requests written by hand, so no client interprets, retries or corrects an answer.
// These two rows are the slice's own range (C200 and up), apart from the rows other changes add in the C16x range.

func strPtr(s string) *string { return &s }
func int32Ptr(v int32) *int32 { return &v }
func int64Ptr(v int64) *int64 { return &v }

func topicErrorPatch(topic *string, code *int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetTopicError{
		SetTopicError: &remotev1.SetTopicErrorPatch{Topic: topic, ErrorCode: code}}}
}

func leaderEpochPatch(topic *string, partition, epoch *int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetLeaderEpoch{
		SetLeaderEpoch: &remotev1.SetLeaderEpochPatch{Topic: topic, Partition: partition, Epoch: epoch}}}
}

func appendReplicasPatch(topic *string, partition *int32, replicas ...int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_AppendPartitionReplicas{
		AppendPartitionReplicas: &remotev1.AppendPartitionReplicasPatch{Topic: topic, Partition: partition, Replicas: replicas}}}
}

func offlineReplicasPatch(topic *string, partition *int32, replicas ...int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetOfflineReplicas{
		SetOfflineReplicas: &remotev1.SetOfflineReplicasPatch{Topic: topic, Partition: partition, Replicas: replicas}}}
}

func logStartPatch(topic *string, partition *int32, offset *int64) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetLogStartOffset{
		SetLogStartOffset: &remotev1.SetLogStartOffsetPatch{Topic: topic, Partition: partition, Offset: offset}}}
}

func stripRecordsPatch(topic *string, partition *int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_StripRecords{
		StripRecords: &remotev1.StripRecordsPatch{Topic: topic, Partition: partition}}}
}

func partitionErrorPatch(topic *string, partition, code *int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetPartitionError{
		SetPartitionError: &remotev1.SetPartitionErrorPatch{Topic: topic, Partition: partition, ErrorCode: code}}}
}

func throttlePatch(millis *int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetThrottle{
		SetThrottle: &remotev1.SetThrottlePatch{Millis: millis}}}
}

// onTopic narrows a rule to the requests that name a topic, and optionally makes it fire for every answer (times -1).
func onTopic(rule *remotev1.FaultRuleSpec, topic string, times *int32) *remotev1.FaultRuleSpec {
	rule.Selector.Topic = &topic
	rule.Selector.OccurrenceTimes = times
	return rule
}

func joinInt32s(v []int32) string {
	parts := make([]string, len(v))
	for i, x := range v {
		parts[i] = fmt.Sprint(x)
	}
	return strings.Join(parts, ",")
}

// metadataReports is what the answer to one Metadata request (version 7) that names topics reports for topic, partition 0. A nil
// names is a request for every topic.
func metadataReports(t *testing.T, addr, topic string, names []string) map[string]string {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(7)
	if names != nil {
		for _, n := range names {
			rt := kmsg.NewMetadataRequestTopic()
			n := n
			rt.Topic = &n
			req.Topics = append(req.Topics, rt)
		}
	}
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(7)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 7)); err != nil {
		t.Fatal(err)
	}
	m := map[string]string{"throttle": fmt.Sprint(resp.ThrottleMillis)}
	for _, tp := range resp.Topics {
		if tp.Topic == nil || *tp.Topic != topic {
			continue
		}
		m["topicError"] = fmt.Sprint(tp.ErrorCode)
		m["partitionCount"] = fmt.Sprint(len(tp.Partitions))
		for _, p := range tp.Partitions {
			if p.Partition == 0 {
				m["leader"], m["leaderEpoch"] = fmt.Sprint(p.Leader), fmt.Sprint(p.LeaderEpoch)
				m["replicas"], m["isr"], m["offline"] = joinInt32s(p.Replicas), joinInt32s(p.ISR), joinInt32s(p.OfflineReplicas)
			}
		}
	}
	if _, ok := m["topicError"]; !ok {
		t.Fatalf("the answer does not mention %s: %+v", topic, resp.Topics)
	}
	return m
}

func equalMaps(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func withFields(m map[string]string, kv ...string) map[string]string {
	out := map[string]string{}
	for k, v := range m {
		out[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = kv[i+1]
	}
	return out
}

// createTopicRaw is one CreateTopics (version 5) of a one-partition topic, and the error and throttle time it was answered with.
func createTopicRaw(t *testing.T, addr, topic string) (code int16, throttle int32) {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.SetVersion(4)
	req.TimeoutMillis = 5000
	ct := kmsg.NewCreateTopicsRequestTopic()
	ct.Topic, ct.NumPartitions, ct.ReplicationFactor = topic, 1, 1
	req.Topics = append(req.Topics, ct)
	resp := kmsg.NewPtrCreateTopicsResponse()
	resp.SetVersion(4)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 4)); err != nil {
		t.Fatal(err)
	}
	return resp.Topics[0].ErrorCode, resp.ThrottleMillis
}

// fetchReports is what the answer to one Fetch (version 11) of topic-0 from offset 0 reports.
func fetchReports(t *testing.T, addr, topic string) map[string]string {
	t.Helper()
	req := kmsg.NewPtrFetchRequest()
	req.SetVersion(11)
	req.ReplicaID = -1
	req.MaxWaitMillis = 100
	req.MinBytes = 1
	req.MaxBytes = 1 << 20
	rt := kmsg.NewFetchRequestTopic()
	rt.Topic = topic
	rp := kmsg.NewFetchRequestTopicPartition()
	rp.CurrentLeaderEpoch, rp.LastFetchedEpoch, rp.LogStartOffset, rp.PartitionMaxBytes = -1, -1, -1, 1<<20
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	resp := kmsg.NewPtrFetchResponse()
	resp.SetVersion(11)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 11)); err != nil {
		t.Fatal(err)
	}
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("the answer has the one partition asked for: %+v", resp.Topics)
	}
	p := resp.Topics[0].Partitions[0]
	return map[string]string{
		"partitionError": fmt.Sprint(p.ErrorCode), "hwm": fmt.Sprint(p.HighWatermark), "lso": fmt.Sprint(p.LastStableOffset),
		"logStart": fmt.Sprint(p.LogStartOffset), "hasRecords": fmt.Sprint(len(p.RecordBatches) > 0), "throttle": fmt.Sprint(resp.ThrottleMillis),
	}
}

// oneRecordBatch is a v2 record batch of one record, with its length and checksum.
func oneRecordBatch(value string) []byte {
	rec := kmsg.Record{Value: []byte(value)}
	enc := rec.AppendTo(nil)
	rec.Length = int32(len(enc) - 1)
	enc = rec.AppendTo(nil)
	now := time.Now().UnixMilli()
	b := kmsg.RecordBatch{PartitionLeaderEpoch: -1, Magic: 2, FirstTimestamp: now, MaxTimestamp: now, ProducerID: -1, ProducerEpoch: -1,
		FirstSequence: -1, NumRecords: 1, Records: enc}
	b.Length = int32(len(b.AppendTo(nil)) - 12)
	raw := b.AppendTo(nil)
	b.CRC = int32(crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)))
	out := b.AppendTo(nil)
	_ = binary.BigEndian
	return out
}

// produceRaw sends ONE Produce (version 7, acks 1) of one record to each of topics, in that order, and reports the error code of
// each topic's partition 0 as the broker answered it.
func produceRaw(t *testing.T, addr string, topics ...string) map[string]int16 {
	t.Helper()
	req := kmsg.NewPtrProduceRequest()
	req.SetVersion(7)
	req.Acks = 1
	req.TimeoutMillis = 10000
	for _, name := range topics {
		rt := kmsg.NewProduceRequestTopic()
		rt.Topic = name
		rp := kmsg.NewProduceRequestTopicPartition()
		rp.Records = oneRecordBatch("raw")
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
	}
	resp := kmsg.NewPtrProduceResponse()
	resp.SetVersion(7)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 7)); err != nil {
		t.Fatal(err)
	}
	got := map[string]int16{}
	for _, tp := range resp.Topics {
		got[tp.Topic] = tp.Partitions[0].ErrorCode
	}
	return got
}

func TestC200_theMetadataPatchesChangeOnlyWhatOneAnswerReportsAMetadataRuleThatNamesATopicIsMatchedOnlyByTheRequestsThatNameItAndAPersistentPatchChangesEveryAnswerUntilDisarmed(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	const topic = "t"
	zero, three, epoch := int32(0), int32(3), int32(77)
	topicName := topic

	// Every field is stated (0 is a real code, epoch and partition): an unstated one is refused before any record.
	for key, rule := range map[string]*remotev1.FaultRuleSpec{
		"a1": patchRuleOn(3, "p1", topicErrorPatch(nil, &three)),
		"a2": patchRuleOn(3, "p2", topicErrorPatch(&topicName, nil)),
		"a3": patchRuleOn(3, "p3", leaderEpochPatch(&topicName, &zero, nil)),
		"a4": patchRuleOn(3, "p4", appendReplicasPatch(&topicName, &zero)),
	} {
		_, err := f.armRaw(id, key, rule)
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		f.assertNoRecord(t, id, key)
	}
	// A cell of another API is refused naming its id, never ignored.
	_, err := f.armRaw(id, "a5", patchRuleOn(3, "p5", stripRecordsPatch(&topicName, &zero)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-send.patch.api-3.strip-records") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "a5")
	// A Metadata request names no partition and is never counted per partition.
	partitioned := onTopic(patchRuleOn(3, "p6", topicErrorPatch(&topicName, &three)), topic, nil)
	zeroU := uint32(0)
	partitioned.Selector.Partition = &zeroU
	refusedByTheBackend, err := f.armRaw(id, "a6", partitioned)
	if err != nil || refusedByTheBackend.GetState() != remotev1.OperationState_FAILED ||
		refusedByTheBackend.GetError().GetKind() != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("the backend refuses a rule that names a partition of a Metadata request, and nothing is armed: %v %v", refusedByTheBackend, err)
	}

	// The five fields of one answer, in one rule: only what the answer reports changes.
	genuine := metadataReports(t, addr, topic, []string{topic})
	if genuine["topicError"] != "0" || genuine["partitionCount"] != "1" || genuine["offline"] != "" {
		t.Fatalf("the cluster's own answer: %v", genuine)
	}
	f.arm(t, id, "b1", patchRuleOn(3, "fields", leaderEpochPatch(&topicName, &zero, &epoch), appendReplicasPatch(&topicName, &zero, 7),
		offlineReplicasPatch(&topicName, &zero, 7), throttlePatch(int32Ptr(250))))
	want := withFields(genuine, "leaderEpoch", "77", "replicas", genuine["replicas"]+",7", "offline", "7", "throttle", "250")
	if got := metadataReports(t, addr, topic, []string{topic}); !equalMaps(got, want) {
		t.Fatalf("the patched answer reports the epoch, the appended replica (the cluster's own kept), the offline replica and the throttle: %v, want %v", got, want)
	}
	if got := metadataReports(t, addr, topic, []string{topic}); !equalMaps(got, genuine) {
		t.Fatalf("the rule fired once and the topology is the cluster's own: %v, want %v", got, genuine)
	}
	f.waitFault(t, id, "fields", waitFired, 20000)

	// A rule that names a topic is matched by the requests that name it, once however many topics a request names.
	if code, _ := createTopicRaw(t, addr, "u"); code != 0 {
		t.Fatalf("a second topic: %d", code)
	}
	genuineU := metadataReports(t, addr, "u", []string{"u"})
	f.arm(t, id, "b2", onTopic(patchRuleOn(3, "named", topicErrorPatch(&topicName, &three)), topic, nil))
	if got := metadataReports(t, addr, "u", []string{"u"}); !equalMaps(got, genuineU) {
		t.Fatalf("a request that names another topic is not matched: %v", got)
	}
	if got := metadataReports(t, addr, topic, nil); got["topicError"] != "0" {
		t.Fatalf("a request for every topic names none, so it is not matched: %v", got)
	}
	got := metadataReports(t, addr, topic, []string{"u", topic})
	if got["topicError"] != "3" || got["partitionCount"] != "0" || got["leader"] != "" {
		t.Fatalf("the request that names the topic is answered with the topic error and no partitions: %v", got)
	}
	if got := metadataReports(t, addr, topic, []string{topic}); !equalMaps(got, genuine) {
		t.Fatalf("a rule that fires once is spent after one request that named two topics: %v", got)
	}
	f.waitFault(t, id, "named", waitFired, 20000)

	// A patch on every answer, until it is disarmed.
	f.arm(t, id, "b3", onTopic(patchRuleOn(3, "every", topicErrorPatch(&topicName, &three)), topic, int32Ptr(-1)))
	for i := 0; i < 3; i++ {
		if got := metadataReports(t, addr, topic, []string{topic}); got["topicError"] != "3" {
			t.Fatalf("answer %d while the rule is armed: %v", i+1, got)
		}
	}
	cleaned := f.disarmAll(t, id, "x1")
	if got := metadataReports(t, addr, topic, []string{topic}); !equalMaps(got, genuine) {
		t.Fatalf("once disarmed the answer is the cluster's own: %v", got)
	}
	finished := f.finish(t, id, "f")
	if n := len(lifeOf(eventsOf(t, finished), "every").applied); n != 3 {
		t.Fatalf("the persistent rule was applied to exactly the three answers it was armed for: %d", n)
	}
	for _, rule := range []string{"fields", "named"} {
		life := lifeOf(eventsOf(t, finished), rule)
		if len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 {
			t.Fatalf("the trace shows %s armed, matched and applied once: %+v", rule, life)
		}
	}
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("nothing stays armed: %v", cleaned)
	}
}

func TestC201_theFetchProduceAndAdminPatchesChangeOnlyWhatOneAnswerReportsATruncatingElectionIsOneAnswerAndOneProduceEntityIsRewritten(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	const topic = "t"
	zero, one, nineteen := int32(0), int32(1), int32(19)
	topicName := topic

	for key, rule := range map[string]*remotev1.FaultRuleSpec{
		"a1": patchRuleOn(1, "p1", partitionErrorPatch(&topicName, &zero, nil)),
		"a2": patchRuleOn(1, "p2", logStartPatch(&topicName, &zero, nil)),
		"a3": patchRuleOn(1, "p3", stripRecordsPatch(&topicName, nil)),
		"a4": patchRuleOn(19, "p4", throttlePatch(nil)),
	} {
		_, err := f.armRaw(id, key, rule)
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		f.assertNoRecord(t, id, key)
	}
	_, err := f.armRaw(id, "a5", patchRuleOn(1, "p5", topicErrorPatch(&topicName, &one)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-send.patch.api-1.set-topic-error") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "a5")

	// A truncating election, as ONE answer: the error, both watermarks, the log start and no records.
	produce(t, addr)
	produce(t, addr)
	genuine := fetchReports(t, addr, topic)
	if genuine["hwm"] != "2" || genuine["partitionError"] != "0" || genuine["hasRecords"] != "true" {
		t.Fatalf("the cluster's own answer: %v", genuine)
	}
	f.arm(t, id, "b1", patchRuleOn(1, "election", partitionErrorPatch(&topicName, &zero, &one), highWatermarkPatch(&topicName, &zero, int64Ptr(1)),
		lastStableOffsetPatch(&topicName, &zero, int64Ptr(1)), logStartPatch(&topicName, &zero, int64Ptr(0)), stripRecordsPatch(&topicName, &zero), throttlePatch(int32Ptr(40))))
	want := withFields(genuine, "partitionError", "1", "hwm", "1", "lso", "1", "logStart", "0", "hasRecords", "false", "throttle", "40")
	if got := fetchReports(t, addr, topic); !equalMaps(got, want) {
		t.Fatalf("one answer carries the error, both watermarks, the log start, no records and the throttle: %v, want %v", got, want)
	}
	if got := fetchReports(t, addr, topic); !equalMaps(got, genuine) {
		t.Fatalf("the log was never touched: the next answer is the genuine one: %v, want %v", got, genuine)
	}
	f.waitFault(t, id, "election", waitFired, 20000)

	// One entity of a multi-topic Produce is rewritten; what the cluster stored is not.
	if code, _ := createTopicRaw(t, addr, "u"); code != 0 {
		t.Fatalf("a second topic: %d", code)
	}
	f.arm(t, id, "b2", patchRuleOn(0, "entity", partitionErrorPatch(strPtr("u"), &zero, &nineteen)))
	got := produceRaw(t, addr, topic, "u")
	if got[topic] != 0 || got["u"] != 19 {
		t.Fatalf("only the entity the rule names is rewritten: %v", got)
	}
	f.waitFault(t, id, "entity", waitFired, 20000)
	if u := fetchReports(t, addr, "u"); u["hwm"] != "1" || u["partitionError"] != "0" {
		t.Fatalf("the rewritten entity was stored all the same (the answer is what changed): %v", u)
	}
	if got := produceRaw(t, addr, topic, "u"); got[topic] != 0 || got["u"] != 0 {
		t.Fatalf("the rule fired once: the next answer is the genuine one: %v", got)
	}

	// A throttle time on an administrative answer (CreateTopics of a topic that exists) and on Metadata.
	f.arm(t, id, "b3", patchRuleOn(19, "admin", throttlePatch(int32Ptr(90))))
	code, throttle := createTopicRaw(t, addr, topic)
	if code != 36 || throttle != 90 {
		t.Fatalf("the answer keeps TOPIC_ALREADY_EXISTS and reports the throttle: %d %d", code, throttle)
	}
	if code, throttle = createTopicRaw(t, addr, topic); code != 36 || throttle != 0 {
		t.Fatalf("the rule fired once: %d %d", code, throttle)
	}
	f.waitFault(t, id, "admin", waitFired, 20000)

	cleaned := f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	for _, rule := range []string{"election", "entity", "admin"} {
		life := lifeOf(eventsOf(t, finished), rule)
		if len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 {
			t.Fatalf("the trace shows %s armed, matched and applied once: %+v", rule, life)
		}
	}
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("nothing stays armed: %v", cleaned)
	}
}
