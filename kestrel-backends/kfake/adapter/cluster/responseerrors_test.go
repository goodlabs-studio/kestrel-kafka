// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// frameOf encodes resp as a response frame after its size: the correlation id, the header's tagged
// fields where the version has them, and the body.
func frameOf(resp kmsg.Response, headerTags bool) []byte {
	b := binary.BigEndian.AppendUint32(nil, 7)
	if headerTags {
		b = append(b, 0)
	}
	return resp.AppendTo(b)
}

func code(c *int16) int {
	if c == nil {
		return -999
	}
	return int(*c)
}

func TestProduceReportsEveryPartitionAndNoTopLevelCode(t *testing.T) {
	resp := kmsg.NewPtrProduceResponse()
	resp.Version = 9
	top := kmsg.NewProduceResponseTopic()
	top.Topic = "orders"
	for i, c := range []int16{0, 6, 0} {
		p := kmsg.NewProduceResponseTopicPartition()
		p.Partition = int32(i)
		p.ErrorCode = c
		top.Partitions = append(top.Partitions, p)
	}
	resp.Topics = append(resp.Topics, top)

	got, err := decodeResponse(0, 9, frameOf(resp, true), nil)
	if err != nil || got == nil {
		t.Fatalf("got %+v, %v", got, err)
	}
	if got.TopLevel != nil {
		t.Fatalf("a Produce response has no top-level code: %d", code(got.TopLevel))
	}
	if len(got.Entities) != 3 || got.Entities[1].Partition != 1 || got.Entities[1].Code != 6 || got.Entities[0].Code != 0 {
		t.Fatalf("entities = %+v", got.Entities)
	}
	if got.Entities[1].Kind != EntityPartition || got.Entities[1].Topic != "orders" {
		t.Fatalf("entity = %+v", got.Entities[1])
	}
}

func TestATopicIDIsNamedByTheResolverOrReportedUnresolved(t *testing.T) {
	id := [16]byte{1, 2, 3}
	resp := kmsg.NewPtrProduceResponse()
	resp.Version = 13
	top := kmsg.NewProduceResponseTopic()
	top.TopicID = id
	p := kmsg.NewProduceResponseTopicPartition()
	p.Partition = 4
	top.Partitions = append(top.Partitions, p)
	resp.Topics = append(resp.Topics, top)

	resolved, err := decodeResponse(0, 13, frameOf(resp, true), func(got [16]byte) (string, bool) { return "orders", got == id })
	if err != nil || resolved.Entities[0].Topic != "orders" || resolved.Entities[0].UnresolvedTopicID != "" {
		t.Fatalf("resolved = %+v, %v", resolved, err)
	}
	unresolved, err := decodeResponse(0, 13, frameOf(resp, true), nil)
	if err != nil || unresolved.Entities[0].Topic != "" || unresolved.Entities[0].UnresolvedTopicID != "01020300000000000000000000000000" {
		t.Fatalf("unresolved = %+v, %v", unresolved, err)
	}
}

// A retired incarnation's id may still be known to the resolver (it was learned while the topic existed). A partition the backend
// refused with UNKNOWN_TOPIC_ID names no topic, so it stays unresolved; a refusal of another kind is still named.
func TestAnUnknownTopicIDAnswerIsNeverNamedByTheResolver(t *testing.T) {
	id := [16]byte{9, 9, 9}
	named := func(got [16]byte) (string, bool) { return "orders", got == id }
	for _, c := range []struct {
		code     int16
		resolved string
	}{{100, ""}, {1, "orders"}} {
		resp := kmsg.NewPtrFetchResponse()
		resp.Version = 13
		top := kmsg.NewFetchResponseTopic()
		top.TopicID = id
		p := kmsg.NewFetchResponseTopicPartition()
		p.ErrorCode = c.code
		top.Partitions = append(top.Partitions, p)
		resp.Topics = append(resp.Topics, top)
		got, err := decodeResponse(1, 13, frameOf(resp, true), named)
		if err != nil || got.Entities[0].Topic != c.resolved || (c.resolved == "") != (got.Entities[0].UnresolvedTopicID != "") {
			t.Fatalf("code %d: %+v, %v", c.code, got, err)
		}
	}
}

// A top-level Fetch code exists from version 7. Before it the decoded struct holds a zero that was
// never on the wire.
func TestAFetchTopLevelCodeIsOnlyReportedWhereTheVersionCarriesIt(t *testing.T) {
	old := kmsg.NewPtrFetchResponse()
	old.Version = 6
	got, err := decodeResponse(1, 6, frameOf(old, false), nil)
	if err != nil || got == nil || got.TopLevel != nil {
		t.Fatalf("version 6 has no top-level code: %+v, %v", got, err)
	}

	current := kmsg.NewPtrFetchResponse()
	current.Version = 12
	current.ErrorCode = 0
	got, err = decodeResponse(1, 12, frameOf(current, true), nil)
	if err != nil || got == nil || code(got.TopLevel) != 0 {
		t.Fatalf("version 12 carries a top-level code of 0: %+v, %v", got, err)
	}
}

func TestGroupResponsesReportTheirTopLevelCode(t *testing.T) {
	resp := kmsg.NewPtrJoinGroupResponse()
	resp.Version = 9
	resp.ErrorCode = 79 // MEMBER_ID_REQUIRED
	got, err := decodeResponse(11, 9, frameOf(resp, true), nil)
	if err != nil || got == nil || code(got.TopLevel) != 79 || len(got.Entities) != 0 {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestAnApiWithoutAnExtractorReportsNothing(t *testing.T) {
	resp := kmsg.NewPtrDescribeGroupsResponse() // describes groups with a code each, and has no extractor
	resp.Version = 5
	got, err := decodeResponse(15, 5, frameOf(resp, true), nil)
	if err != nil || got != nil {
		t.Fatalf("not reported, got %+v, %v", got, err)
	}
}

func TestABodyThatDoesNotDecodeIsAnErrorNotAnEmptyOutcome(t *testing.T) {
	if got, err := decodeResponse(0, 9, []byte{0, 0, 0, 7, 0, 1}, nil); err == nil {
		t.Fatalf("a truncated body must not be read as no errors, got %+v", got)
	}
}

// ApiVersions answers an unsupported version in version 0, with the plain header.
func TestApiVersionsFallsBackToTheVersionZeroAnswer(t *testing.T) {
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.Version = 0
	resp.ErrorCode = 35
	got, err := decodeResponse(18, 5, frameOf(resp, false), nil)
	if err != nil || got == nil || code(got.TopLevel) != 35 {
		t.Fatalf("got %+v, %v", got, err)
	}

	ok := kmsg.NewPtrApiVersionsResponse()
	ok.Version = 3
	got, err = decodeResponse(18, 3, frameOf(ok, false), nil)
	if err != nil || got == nil || code(got.TopLevel) != 0 {
		t.Fatalf("a supported version is read as it is: %+v, %v", got, err)
	}
}

// Observation must not perturb traffic: the bytes written to the client are the bytes kfake
// produced, and reading them for errors leaves them exactly as they were.
func TestReadingAResponseForItsErrorsNeverAltersTheBytesThatAreWritten(t *testing.T) {
	resp := kmsg.NewPtrFetchResponse()
	resp.Version = 12
	top := kmsg.NewFetchResponseTopic()
	top.Topic = "orders"
	p := kmsg.NewFetchResponseTopicPartition()
	p.Partition = 2
	p.ErrorCode = 6
	p.RecordBatches = []byte{1, 2, 3, 4, 5}
	top.Partitions = append(top.Partitions, p)
	resp.Topics = append(resp.Topics, top)
	frame := frameOf(resp, true)
	before := append([]byte(nil), frame...)

	got, err := decodeResponse(1, 12, frame, nil)

	if err != nil || got == nil || len(got.Entities) != 1 || got.Entities[0].Code != 6 {
		t.Fatalf("got %+v, %v", got, err)
	}
	if string(frame) != string(before) {
		t.Fatal("decoding altered the response bytes")
	}
}

func TestOnlyABoundedPrefixOfEntitiesIsRetainedAndTheRestIsCounted(t *testing.T) {
	const total = MaxEntitiesKept + 300
	resp := kmsg.NewPtrProduceResponse()
	resp.Version = 9
	top := kmsg.NewProduceResponseTopic()
	top.Topic = "orders"
	for i := 0; i < total; i++ {
		p := kmsg.NewProduceResponseTopicPartition()
		p.Partition = int32(i)
		top.Partitions = append(top.Partitions, p)
	}
	resp.Topics = append(resp.Topics, top)

	got, err := decodeResponse(0, 9, frameOf(resp, true), nil)

	if err != nil || got == nil {
		t.Fatalf("got %+v, %v", got, err)
	}
	if len(got.Entities) != MaxEntitiesKept || got.EntitiesOmitted != 300 {
		t.Fatalf("kept %d and omitted %d, want %d and 300", len(got.Entities), got.EntitiesOmitted, MaxEntitiesKept)
	}
	if got.Entities[MaxEntitiesKept-1].Partition != MaxEntitiesKept-1 {
		t.Fatal("what is retained must be the prefix")
	}
}

func offsetFetchGroup(group string, groupCode int16, topic string, id [16]byte, partitionCodes ...int16) kmsg.OffsetFetchResponseGroup {
	g := kmsg.NewOffsetFetchResponseGroup()
	g.Group = group
	g.ErrorCode = groupCode
	t := kmsg.NewOffsetFetchResponseGroupTopic()
	t.Topic = topic
	t.TopicID = id
	for i, c := range partitionCodes {
		p := kmsg.NewOffsetFetchResponseGroupTopicPartition()
		p.Partition = int32(i)
		p.ErrorCode = c
		t.Partitions = append(t.Partitions, p)
	}
	g.Topics = append(g.Topics, t)
	return g
}

// From version 8 an OffsetFetch response is a list of groups, each with its own topics and partitions.
// Every group's error and every partition error under it is reported, tagged with its group, so the
// same partition asked about for two groups stays two entries.
func TestOffsetFetchFromVersion8KeepsGroupAndNestedPartitionErrors(t *testing.T) {
	resp := kmsg.NewPtrOffsetFetchResponse()
	resp.Version = 8
	resp.Groups = []kmsg.OffsetFetchResponseGroup{
		offsetFetchGroup("g1", 0, "orders", [16]byte{}, 0, 6),
		offsetFetchGroup("g2", 15, "orders", [16]byte{}, 3, 0),
	}

	got, err := decodeResponse(9, 8, frameOf(resp, true), nil)
	if err != nil || got == nil {
		t.Fatalf("got %+v, %v", got, err)
	}
	if got.TopLevel != nil {
		t.Fatalf("version 8 has no top-level code, got %d", code(got.TopLevel))
	}
	find := func(group string, kind EntityKind, partition int32) (EntityError, bool) {
		for _, e := range got.Entities {
			if e.Kind == kind && (kind == EntityGroup && e.Key == group || kind == EntityPartition && e.Group == group && e.Partition == partition) {
				return e, true
			}
		}
		return EntityError{}, false
	}
	if e, ok := find("g1", EntityGroup, 0); !ok || e.Code != 0 {
		t.Fatalf("g1's own error is lost: %+v", got.Entities)
	}
	if e, ok := find("g2", EntityGroup, 0); !ok || e.Code != 15 {
		t.Fatalf("g2's own error is lost: %+v", got.Entities)
	}
	for _, want := range []struct {
		group     string
		partition int32
		code      int16
	}{{"g1", 0, 0}, {"g1", 1, 6}, {"g2", 0, 3}, {"g2", 1, 0}} {
		e, ok := find(want.group, EntityPartition, want.partition)
		if !ok || e.Code != want.code || e.Topic != "orders" {
			t.Errorf("%s orders/%d: got %+v (found %v), want code %d", want.group, want.partition, e, ok, want.code)
		}
	}
}

func TestOffsetFetchFromVersion10NamesTopicsByIDOrReportsThemUnresolved(t *testing.T) {
	known := [16]byte{9, 9}
	unknown := [16]byte{7, 7}
	resp := kmsg.NewPtrOffsetFetchResponse()
	resp.Version = 10
	resp.Groups = []kmsg.OffsetFetchResponseGroup{
		offsetFetchGroup("g1", 0, "", known, 6),
		offsetFetchGroup("g2", 0, "", unknown, 3),
	}

	got, err := decodeResponse(9, 10, frameOf(resp, true), func(id [16]byte) (string, bool) { return "orders", id == known })
	if err != nil || got == nil {
		t.Fatalf("got %+v, %v", got, err)
	}
	var g1, g2 *EntityError
	for i, e := range got.Entities {
		if e.Kind == EntityPartition && e.Group == "g1" {
			g1 = &got.Entities[i]
		}
		if e.Kind == EntityPartition && e.Group == "g2" {
			g2 = &got.Entities[i]
		}
	}
	if g1 == nil || g1.Topic != "orders" || g1.UnresolvedTopicID != "" || g1.Code != 6 {
		t.Fatalf("a known topic id is named: %+v", g1)
	}
	if g2 == nil || g2.Topic != "" || g2.UnresolvedTopicID != "07070000000000000000000000000000" || g2.Code != 3 {
		t.Fatalf("an unknown topic id stays unresolved: %+v", g2)
	}
}

func TestOffsetFetchBeforeVersion8StaysOnTheTopLevelTopics(t *testing.T) {
	resp := kmsg.NewPtrOffsetFetchResponse()
	resp.Version = 7
	resp.ErrorCode = 0
	top := kmsg.NewOffsetFetchResponseTopic()
	top.Topic = "orders"
	p := kmsg.NewOffsetFetchResponseTopicPartition()
	p.Partition = 2
	p.ErrorCode = 3
	top.Partitions = append(top.Partitions, p)
	resp.Topics = append(resp.Topics, top)

	got, err := decodeResponse(9, 7, frameOf(resp, true), nil)
	if err != nil || got == nil || code(got.TopLevel) != 0 || len(got.Entities) != 1 || got.Entities[0].Code != 3 || got.Entities[0].Group != "" {
		t.Fatalf("got %+v, %v", got, err)
	}
}

// G05: the four APIs whose answers carried no error identity.

func TestASaslHandshakeReportsItsTopLevelCodeAtEveryVersion(t *testing.T) {
	for _, v := range []int16{0, 1} {
		for _, c := range []int16{0, 33} {
			resp := kmsg.NewPtrSASLHandshakeResponse()
			resp.Version = v
			resp.ErrorCode = c
			resp.SupportedMechanisms = []string{"PLAIN"}
			got, err := decodeResponse(17, v, frameOf(resp, false), nil)
			if err != nil || got == nil || got.TopLevel == nil || *got.TopLevel != c || len(got.Entities) != 0 {
				t.Fatalf("v%d code %d: got %+v, %v", v, c, got, err)
			}
		}
	}
}

func TestAPushTelemetryReportsItsTopLevelCodeAndZeroIsACarriedValue(t *testing.T) {
	for _, c := range []int16{0, 117, 118} {
		resp := kmsg.NewPtrPushTelemetryResponse()
		resp.ErrorCode = c
		got, err := decodeResponse(72, 0, frameOf(resp, true), nil)
		if err != nil || got == nil || got.TopLevel == nil || *got.TopLevel != c || len(got.Entities) != 0 {
			t.Fatalf("code %d: got %+v, %v", c, got, err)
		}
	}
}

func TestADescribeConfigsReportsACodePerResourceWithItsTypeAndNameAndNoTopLevelCode(t *testing.T) {
	for _, v := range []int16{0, 2, 4} {
		resp := kmsg.NewPtrDescribeConfigsResponse()
		resp.Version = v
		for _, r := range []struct {
			name string
			typ  kmsg.ConfigResourceType
			code int16
		}{{"orders", kmsg.ConfigResourceTypeTopic, 0}, {"missing", kmsg.ConfigResourceTypeTopic, 3}, {"1", kmsg.ConfigResourceTypeBroker, 0}} {
			res := kmsg.NewDescribeConfigsResponseResource()
			res.ResourceName, res.ResourceType, res.ErrorCode = r.name, r.typ, r.code
			resp.Resources = append(resp.Resources, res)
		}
		got, err := decodeResponse(32, v, frameOf(resp, v >= 4), nil)
		if err != nil || got == nil {
			t.Fatalf("v%d: got %+v, %v", v, got, err)
		}
		if got.TopLevel != nil {
			t.Fatalf("v%d: a DescribeConfigs response has no top-level code: %d", v, code(got.TopLevel))
		}
		want := []EntityError{
			{Kind: EntityResource, ResourceType: int8(kmsg.ConfigResourceTypeTopic), Key: "orders", Code: 0},
			{Kind: EntityResource, ResourceType: int8(kmsg.ConfigResourceTypeTopic), Key: "missing", Code: 3},
			{Kind: EntityResource, ResourceType: int8(kmsg.ConfigResourceTypeBroker), Key: "1", Code: 0},
		}
		if len(got.Entities) != len(want) {
			t.Fatalf("v%d: entities = %+v", v, got.Entities)
		}
		for i := range want {
			if got.Entities[i] != want[i] {
				t.Fatalf("v%d: entity %d = %+v, want %+v", v, i, got.Entities[i], want[i])
			}
		}
	}
}

func TestAnOffsetForLeaderEpochReportsACodePerPartitionAndNoTopLevelCode(t *testing.T) {
	for _, v := range []int16{0, 3, 4} {
		resp := kmsg.NewPtrOffsetForLeaderEpochResponse()
		resp.Version = v
		topic := kmsg.NewOffsetForLeaderEpochResponseTopic()
		topic.Topic = "orders"
		for i, c := range []int16{0, 3, 74} {
			p := kmsg.NewOffsetForLeaderEpochResponseTopicPartition()
			p.Partition = int32(i)
			p.ErrorCode = c
			topic.Partitions = append(topic.Partitions, p)
		}
		resp.Topics = append(resp.Topics, topic)
		got, err := decodeResponse(23, v, frameOf(resp, v >= 4), nil)
		if err != nil || got == nil || got.TopLevel != nil || len(got.Entities) != 3 {
			t.Fatalf("v%d: got %+v, %v", v, got, err)
		}
		for i, c := range []int16{0, 3, 74} {
			e := got.Entities[i]
			if e.Kind != EntityPartition || e.Topic != "orders" || e.Partition != int32(i) || e.Code != c {
				t.Fatalf("v%d: entity %d = %+v", v, i, e)
			}
		}
	}
}
