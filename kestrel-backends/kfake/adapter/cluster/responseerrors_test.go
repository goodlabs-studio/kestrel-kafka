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
	resp := kmsg.NewPtrDescribeConfigsResponse()
	resp.Version = 4
	got, err := decodeResponse(32, 4, frameOf(resp, true), nil)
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
