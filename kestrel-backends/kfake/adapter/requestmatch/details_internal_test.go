// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package requestmatch

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// codecBatch is a v2 batch whose attributes carry the codec, as long as the record format says it is.
func codecBatch(codec int16, extra int) []byte {
	b := batch(-1, -1, 0, extra)
	binary.BigEndian.PutUint16(b[recordBatchAttributes:recordBatchAttributes+2], uint16(codec)|0x18) // other attribute bits are set: only the codec is read
	return b
}

func i8(v int8) *int8 { return &v }

func TestFindCoordinatorKeysAreReadFromTheVersionThatCarriesThem(t *testing.T) {
	req := kmsg.NewPtrFindCoordinatorRequest()
	req.CoordinatorKey = "group-a"
	req.CoordinatorKeys = []string{"must-not-be-read"} // not on the wire before v4

	req.Version = 0
	got := detailsOf(nil, req).CoordinatorKeys
	if got.KeyType != nil || len(got.Keys) != 1 || got.Keys[0] != "group-a" {
		t.Fatalf("v0 has one key and no key type, which is not type 0: %+v", got)
	}

	req.Version = 3
	req.CoordinatorType = 1
	got = detailsOf(nil, req).CoordinatorKeys
	if got.KeyType == nil || *got.KeyType != 1 || len(got.Keys) != 1 || got.Keys[0] != "group-a" {
		t.Fatalf("v3 carries one key and its type: %+v", got)
	}

	req.Version = 4
	req.CoordinatorType = 0
	req.CoordinatorKeys = []string{"b", "a", "c"}
	got = detailsOf(nil, req).CoordinatorKeys
	if got.KeyType == nil || *got.KeyType != 0 || fmt.Sprint(got.Keys) != "[b a c]" || got.Omitted != 0 {
		t.Fatalf("v4 carries every key in wire order under type 0 (a real value): %+v", got)
	}
}

func TestAListThatIsTooLongIsCutAtTheBoundAndTheCutIsCounted(t *testing.T) {
	const n = MaxDetailEntries + 77
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("k-%d", i)
	}
	fc := kmsg.NewPtrFindCoordinatorRequest()
	fc.Version, fc.CoordinatorKeys = 4, keys
	got := detailsOf(nil, fc).CoordinatorKeys
	if len(got.Keys) != MaxDetailEntries || got.Omitted != 77 || got.Keys[0] != "k-0" || got.Keys[MaxDetailEntries-1] != fmt.Sprintf("k-%d", MaxDetailEntries-1) {
		t.Fatalf("a prefix of exactly the bound, with the rest counted: kept %d omitted %d", len(got.Keys), got.Omitted)
	}

	of := kmsg.NewPtrOffsetFetchRequest()
	of.Version = 8
	for i := 0; i < n; i++ {
		g := kmsg.NewOffsetFetchRequestGroup()
		g.Group = fmt.Sprintf("g-%d", i)
		of.Groups = append(of.Groups, g)
	}
	groups := detailsOf(nil, of).Groups
	if len(groups.Groups) != MaxDetailEntries || groups.Omitted != 77 {
		t.Fatalf("groups: kept %d omitted %d", len(groups.Groups), groups.Omitted)
	}

	md := kmsg.NewPtrMetadataRequest()
	md.Version = 9
	for i := 0; i < n; i++ {
		topic := fmt.Sprintf("t-%d", i)
		mt := kmsg.NewMetadataRequestTopic()
		mt.Topic = &topic
		md.Topics = append(md.Topics, mt)
	}
	topics := detailsOf(nil, md).Topics
	if len(topics.Targets) != MaxDetailEntries || topics.Omitted != 77 || topics.AllTopics {
		t.Fatalf("topics: kept %d omitted %d", len(topics.Targets), topics.Omitted)
	}

	lo := kmsg.NewPtrListOffsetsRequest()
	lo.Version = 5
	lt := kmsg.NewListOffsetsRequestTopic()
	lt.Topic = "orders"
	for i := 0; i < n; i++ {
		p := kmsg.NewListOffsetsRequestTopicPartition()
		p.Partition = int32(i)
		lt.Partitions = append(lt.Partitions, p)
	}
	lo.Topics = []kmsg.ListOffsetsRequestTopic{lt}
	listed := detailsOf(nil, lo).Topics
	if len(listed.Targets) != MaxDetailEntries || listed.Omitted != 77 || *listed.Targets[MaxDetailEntries-1].Partition != MaxDetailEntries-1 {
		t.Fatalf("list offsets partitions: kept %d omitted %d", len(listed.Targets), listed.Omitted)
	}

	pr := produceOf(map[int32][]byte{0: nil})
	var records []byte
	for i := 0; i < n; i++ {
		records = concat(records, codecBatch(1, 0))
	}
	pr.Topics[0].Partitions[0].Records = records
	compression := detailsOf(nil, pr).ProduceCompression
	if len(compression.Batches) != MaxDetailEntries || compression.Omitted != 77 || compression.Batches[0].Codec != 1 {
		t.Fatalf("batches: kept %d omitted %d", len(compression.Batches), compression.Omitted)
	}
}

func TestLeaveGroupAndOffsetFetchNameTheirGroupsInEveryVersion(t *testing.T) {
	lg := kmsg.NewPtrLeaveGroupRequest()
	lg.Group = "g"
	for _, v := range []int16{0, 2, 3, 5} {
		lg.Version = v
		if g := detailsOf(nil, lg).Groups; g == nil || len(g.Groups) != 1 || g.Groups[0] != "g" {
			t.Fatalf("LeaveGroup v%d names its group: %+v", v, g)
		}
	}

	of := kmsg.NewPtrOffsetFetchRequest()
	of.Group = "single"
	g1, g2 := kmsg.NewOffsetFetchRequestGroup(), kmsg.NewOffsetFetchRequestGroup()
	g1.Group, g2.Group = "x", "y"
	of.Groups = []kmsg.OffsetFetchRequestGroup{g1, g2}
	of.Version = 7
	if g := detailsOf(nil, of).Groups; fmt.Sprint(g.Groups) != "[single]" {
		t.Fatalf("v7 has the one group field and not the list: %+v", g)
	}
	of.Version = 8
	if g := detailsOf(nil, of).Groups; fmt.Sprint(g.Groups) != "[x y]" {
		t.Fatalf("v8 has the list and not the one field: %+v", g)
	}
	of.Groups = nil
	if g := detailsOf(nil, of).Groups; g == nil || len(g.Groups) != 0 {
		t.Fatalf("an OffsetFetch that names no group reports an empty list, not none: %+v", g)
	}
}

func TestMetadataTopicsAllNoneOrNamed(t *testing.T) {
	md := kmsg.NewPtrMetadataRequest()
	name := "orders"
	mt := kmsg.NewMetadataRequestTopic()
	mt.Topic = &name

	md.Version, md.Topics = 9, nil
	if d := detailsOf(nil, md).Topics; !d.AllTopics || len(d.Targets) != 0 {
		t.Fatalf("a null list from v1 asks for every topic: %+v", d)
	}
	md.Topics = []kmsg.MetadataRequestTopic{}
	if d := detailsOf(nil, md).Topics; d.AllTopics || len(d.Targets) != 0 {
		t.Fatalf("an empty list from v1 asks for none: %+v", d)
	}
	md.Version, md.Topics = 0, []kmsg.MetadataRequestTopic{}
	if d := detailsOf(nil, md).Topics; !d.AllTopics {
		t.Fatalf("an empty list in v0 asks for every topic: %+v", d)
	}
	md.Version, md.Topics = 0, []kmsg.MetadataRequestTopic{mt}
	if d := detailsOf(nil, md).Topics; d.AllTopics || len(d.Targets) != 1 || d.Targets[0].Topic != "orders" || d.Targets[0].Partition != nil {
		t.Fatalf("a named topic has no partition: %+v", d)
	}
}

func TestMetadataTopicNamedByIdIsResolvedOnlyThroughTheClustersOwnStateAndOtherwiseReportedAsTheId(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	t.Cleanup(c.Close)
	known := c.TopicInfo("orders").TopicID

	md := kmsg.NewPtrMetadataRequest()
	md.Version = 12
	byID := kmsg.NewMetadataRequestTopic()
	byID.TopicID = known // the client chose to name it by id only
	unknown := kmsg.NewMetadataRequestTopic()
	unknown.TopicID = [16]byte{1, 2, 3}
	both := kmsg.NewMetadataRequestTopic()
	both.TopicID = [16]byte{9}
	named := "named"
	both.Topic = &named
	md.Topics = []kmsg.MetadataRequestTopic{byID, unknown, both}

	got := detailsOf(c, md).Topics.Targets
	if got[0].Topic != "orders" || got[0].UnresolvedTopicID != "" {
		t.Fatalf("an id the cluster knows is resolved from its own state: %+v", got[0])
	}
	if got[1].Topic != "" || got[1].UnresolvedTopicID != "01020300000000000000000000000000" {
		t.Fatalf("an id the cluster does not know is the id, never a name: %+v", got[1])
	}
	if got[2].Topic != "named" || got[2].UnresolvedTopicID != "" {
		t.Fatalf("a topic carried by name and id is reported by its name: %+v", got[2])
	}
}

func TestListOffsetsNamesEveryTopicAndPartitionAndATopicWithNoPartition(t *testing.T) {
	lo := kmsg.NewPtrListOffsetsRequest()
	lo.Version = 5
	a, b := kmsg.NewListOffsetsRequestTopic(), kmsg.NewListOffsetsRequestTopic()
	a.Topic, b.Topic = "a", "b"
	for _, p := range []int32{3, 0} {
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition = p
		a.Partitions = append(a.Partitions, part)
	}
	lo.Topics = []kmsg.ListOffsetsRequestTopic{a, b}

	got := detailsOf(nil, lo).Topics
	if got.AllTopics || len(got.Targets) != 3 {
		t.Fatalf("%+v", got)
	}
	if got.Targets[0].Topic != "a" || *got.Targets[0].Partition != 3 || *got.Targets[1].Partition != 0 {
		t.Fatalf("partitions in wire order: %+v", got.Targets)
	}
	if got.Targets[2].Topic != "b" || got.Targets[2].Partition != nil {
		t.Fatalf("a topic that names no partition is a target with none: %+v", got.Targets[2])
	}
}

func TestAProduceWithNoReadableBatchHasNoCompressionDetail(t *testing.T) {
	// The acknowledgement mode is the typed Request.ProduceAcks (fields_internal_test.go), never a detail.
	for _, acks := range []int16{0, 1, -1, 7} {
		req := kmsg.NewPtrProduceRequest()
		req.Acks = acks
		d := detailsOf(nil, req)
		if d.ProduceCompression != nil {
			t.Fatalf("a Produce with no batch has no readable codec, which is not uncompressed: %+v", d.ProduceCompression)
		}
	}
}

func TestProduceCompressionIsTheCodecOfEachBatchHeaderAndNeverGuessed(t *testing.T) {
	req := produceOf(map[int32][]byte{0: concat(codecBatch(0, 5), codecBatch(1, 9), codecBatch(4, 0))})
	req.Acks = 1
	got := detailsOf(nil, req).ProduceCompression
	if got == nil || len(got.Batches) != 3 || got.Batches[0].Codec != 0 || got.Batches[1].Codec != 1 || got.Batches[2].Codec != 4 {
		t.Fatalf("each batch reports its own codec, an uncompressed one as 0, in wire order: %+v", got)
	}
	if got.Batches[1].Entity.Topic != "orders" || got.Batches[1].Entity.Partition != 0 {
		t.Fatalf("with its partition: %+v", got.Batches[1])
	}

	// A batch that cannot be read makes the whole request unreadable: never a partial claim.
	truncated := concat(codecBatch(1, 3), codecBatch(1, 40)[:30])
	if got := detailsOf(nil, produceOf(map[int32][]byte{0: truncated})).ProduceCompression; got != nil {
		t.Fatalf("a batch whose declared length does not fit reports no codec: %+v", got)
	}
	old := codecBatch(1, 3)
	old[16] = 1 // a message set of the old format
	if got := detailsOf(nil, produceOf(map[int32][]byte{0: old})).ProduceCompression; got != nil {
		t.Fatalf("a batch that is not v2 reports no codec: %+v", got)
	}
}

func TestEndTxnReportsCommitAndAbortAsCarriedValues(t *testing.T) {
	req := kmsg.NewPtrEndTxnRequest()
	req.Commit = true
	if d := detailsOf(nil, req); d.EndTxnCommit == nil || !*d.EndTxnCommit {
		t.Fatalf("a commit: %+v", d.EndTxnCommit)
	}
	req.Commit = false
	if d := detailsOf(nil, req); d.EndTxnCommit == nil || *d.EndTxnCommit {
		t.Fatalf("an abort is false, which is a carried value and not absent: %+v", d.EndTxnCommit)
	}
}

func TestARequestWithNoDetailsHasNone(t *testing.T) {
	for name, req := range map[string]kmsg.Request{
		"Fetch":     kmsg.NewPtrFetchRequest(),
		"Heartbeat": kmsg.NewPtrHeartbeatRequest(),
		"JoinGroup": kmsg.NewPtrJoinGroupRequest(),
		"InitPid":   kmsg.NewPtrInitProducerIDRequest(),
	} {
		if d := detailsOf(nil, req); d != nil {
			t.Fatalf("%s carries none of these details: %+v", name, d)
		}
	}
}

// A DeleteTopics request before v6 names its topics in TopicNames; the client library always sends the negotiated version, so the
// decoder's reading of the older shape is checked on the request itself.
func TestDeleteTopicsBeforeV6NamesItsTopicsInTopicNames(t *testing.T) {
	req := kmsg.NewPtrDeleteTopicsRequest()
	req.Version = 5
	req.TopicNames = []string{"a", "b"}
	got := topicsNamedBy(nil, req)
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("topics = %v, want [a b]", got)
	}
	if !namesTopics(int16(kmsg.DeleteTopics)) || !namesTopics(int16(kmsg.CreateTopics)) || !namesTopics(int16(kmsg.CreatePartitions)) || namesTopics(int16(kmsg.Produce)) {
		t.Fatal("namesTopics must cover exactly Metadata and the administrative topic requests")
	}
}
