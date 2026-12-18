// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The paired exact-version probe (operation-family qualification, #525 S21): the same operation twice, on two independent namespaces, once with an unknown flexible-version
// body tag. Each leg establishes its own transactional identity and group enrolment on a socket of its own (FindCoordinator, InitProducerId, AddPartitionsToTxn,
// AddOffsetsToTxn), sends the measured request once, never retried, on a fresh connection that has made the ordinary ApiVersions handshake (or, for ApiVersions itself, none),
// and ends the transaction. The application reports what it observed on each leg; whether the tag changed the outcome is the engine's judgment, never the application's.

const (
	probeProduceAPI = 0
)

// probeCellProblem is why this application cannot perform a paired probe cell faithfully, empty when it can. Only the cells it builds are performed: Produce v9 to v12 on the
// partition leader and ApiVersions v3 to v4 on a fresh connection, with a tag the codec carries exactly (an id below 2^31-1; neither request defines tagged fields of its own); no
// other cell is approximated and none is run as another operation.
func probeCellProblem(pair *remotev1.ActorProtocolProbePair) string {
	api, version, route := pair.GetApi(), pair.GetVersion(), pair.GetRoute()
	built := api == probeProduceAPI && version >= 9 && version <= 12 && route == remotev1.ProbeRoute_PROBE_ROUTE_LEADER ||
		api == 18 && version >= 3 && version <= 4 && route == remotev1.ProbeRoute_PROBE_ROUTE_CONNECTION_LOCAL
	if !built {
		return fmt.Sprintf("the consumer application performs the ProtocolProbePair cells Produce v9 to v12 on the leader and ApiVersions v3 to v4 on a fresh connection only: API %d v%d via %s is not performed, and is never run as another operation", api, version, route)
	}
	if id := pair.GetTag().GetId(); id >= 1<<31-1 {
		return fmt.Sprintf("the ProtocolProbePair tag %d is not carried as an unknown extension of API %d v%d: the codec cannot carry its id", id, api, version)
	}
	return ""
}

func (c *ConsumerClient) protocolProbePair(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	pair := call.Action.GetProtocolProbePair()
	// a cell this application does not build is refused by name and nothing is sent in its place
	if problem := probeCellProblem(pair); problem != "" {
		return nil, fmt.Errorf("%w: %s", bs.ErrUnsupported, problem)
	}
	plain, err := c.probeLeg(call, pair, pair.GetPlainTopic(), false)
	if err != nil {
		return nil, err
	}
	tagged, err := c.probeLeg(call, pair, pair.GetTaggedTopic(), true)
	if err != nil {
		return nil, err
	}
	if c.defect == ReportsAWrongProbeAnswer {
		// the application claims that the tag changed the outcome of the measured request
		tagged.ResponseCodes = []int32{42}
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: pair.GetActor(),
		ProtocolProbeReceipts: []*remotev1.ActorProtocolProbeReceipt{{Action: call.Ref, Plain: plain, Tagged: tagged}}}}}, nil
}

func (c *ConsumerClient) probeLeg(call *bs.Call, pair *remotev1.ActorProtocolProbePair, topic string, tagged bool) (*remotev1.ProtocolProbeLeg, error) {
	timeout := time.Duration(pair.GetTimeoutMillis()) * time.Millisecond
	bootstrap := strings.Split(call.Opened.BootstrapServers[0], ",")[0]
	leg := &remotev1.ProtocolProbeLeg{Api: proto.Int32(pair.GetApi()), Version: proto.Int32(pair.GetVersion()), Topic: topic}
	if tagged {
		leg.Tag = &remotev1.ProtocolBodyTag{Id: proto.Uint32(pair.GetTag().GetId()), Payload: pair.GetTag().GetPayload()}
	}
	if c.defect == ProbesNothing {
		// nothing is sent: a leg that looks plausible is reported for each side
		base := int64(1000)
		if tagged {
			base = 1001
		}
		digest := sha256.Sum256([]byte(fmt.Sprintf("assumed-%s", topic)))
		leg.TopicId = hex.EncodeToString(digest[:16])
		// a connection-local ApiVersions has no broker (-1), as the real leg reports it
		broker := int32(-1)
		if pair.GetApi() == probeProduceAPI {
			broker = 0
		}
		leg.ProducerId, leg.ProducerEpoch, leg.Broker, leg.Endpoint = proto.Int64(base), proto.Int32(0), proto.Int32(broker), bootstrap
		leg.RequestDigest = hex.EncodeToString(digest[:])
		leg.CommitCodes, leg.EnrolCodes, leg.ResponseCodes = []int32{0}, []int32{0, 0}, []int32{0}
		return leg, nil
	}
	setup, err := dialWire(bootstrap, timeout)
	if err != nil {
		return nil, err
	}
	writer := &txnWriter{transactionalID: topic + "-transaction", topic: topic, coordinator: setup}
	defer writer.close()
	topicID, leader, leaderAddress, err := writer.route(topic, timeout)
	if err != nil {
		return nil, err
	}
	if code, err := writer.discover(timeout); err != nil || code != 0 {
		return nil, fmt.Errorf("the transaction coordinator was not found for %s: %d %v", writer.transactionalID, code, err)
	}
	if code, err := writer.init(3, 60_000, timeout); err != nil || code != 0 {
		return nil, fmt.Errorf("no producer identity was issued for %s: %d %v", writer.transactionalID, code, err)
	}
	enrol, err := writer.enrol(timeout)
	if err != nil {
		return nil, err
	}
	offsets, err := writer.addOffsets(topic+"-group", timeout)
	if err != nil {
		return nil, err
	}
	var request kmsg.Request
	var response int32
	if pair.GetApi() == probeProduceAPI {
		wire, err := dialWire(leaderAddress, timeout)
		if err != nil {
			return nil, err
		}
		defer wire.close()
		handshake := kmsg.NewPtrApiVersionsRequest()
		handshake.SetVersion(3)
		handshake.ClientSoftwareName, handshake.ClientSoftwareVersion = "consumer-client", "1.0.0"
		if answered, err := wire.call(handshake, timeout); err != nil || answered.(*kmsg.ApiVersionsResponse).ErrorCode != 0 {
			return nil, fmt.Errorf("the handshake was not made: %v", err)
		}
		produce := kmsg.NewPtrProduceRequest()
		produce.SetVersion(int16(pair.GetVersion()))
		id := writer.transactionalID
		produce.TransactionID, produce.Acks, produce.TimeoutMillis = &id, -1, int32(timeout/time.Millisecond)
		t := kmsg.NewProduceRequestTopic()
		t.Topic = topic
		p := kmsg.NewProduceRequestTopicPartition()
		p.Partition, p.Records = 0, recordBatchWith("probe-"+topic, writer.producerID, writer.epoch, 0, true)
		t.Partitions = []kmsg.ProduceRequestTopicPartition{p}
		produce.Topics = []kmsg.ProduceRequestTopic{t}
		if tagged {
			produce.UnknownTags.Set(pair.GetTag().GetId(), pair.GetTag().GetPayload())
		}
		request = produce
		answered, err := wire.call(produce, timeout)
		if err != nil {
			return nil, err
		}
		response = -1
		for _, rt := range answered.(*kmsg.ProduceResponse).Topics {
			for _, rp := range rt.Partitions {
				if rt.Topic == topic && rp.Partition == 0 {
					response = int32(rp.ErrorCode)
				}
			}
		}
		if response < 0 {
			return nil, fmt.Errorf("the Produce response does not name partition 0 of %s", topic)
		}
		leg.Broker, leg.Endpoint = proto.Int32(leader), leaderAddress
	} else {
		wire, err := dialWire(bootstrap, timeout)
		if err != nil {
			return nil, err
		}
		defer wire.close()
		versions := kmsg.NewPtrApiVersionsRequest()
		versions.SetVersion(int16(pair.GetVersion()))
		versions.ClientSoftwareName, versions.ClientSoftwareVersion = "consumer-client", "1.0.0"
		if tagged {
			versions.UnknownTags.Set(pair.GetTag().GetId(), pair.GetTag().GetPayload())
		}
		request = versions
		answered, err := wire.call(versions, timeout)
		if err != nil {
			return nil, err
		}
		response = int32(answered.(*kmsg.ApiVersionsResponse).ErrorCode)
		leg.Broker, leg.Endpoint = proto.Int32(-1), bootstrap
	}
	digest := sha256.Sum256(request.AppendTo(nil))
	commit, err := writer.end(true, 0, 3, timeout)
	if err != nil {
		return nil, err
	}
	leg.TopicId = topicID
	leg.ProducerId, leg.ProducerEpoch = proto.Int64(writer.producerID), proto.Int32(int32(writer.epoch))
	leg.RequestDigest = hex.EncodeToString(digest[:])
	leg.CommitCodes, leg.EnrolCodes, leg.ResponseCodes = []int32{int32(commit)}, []int32{int32(enrol), int32(offsets)}, []int32{response}
	return leg, nil
}

// addOffsets sends AddOffsetsToTxn (v3) tying the transaction to a group; it returns the error.
func (t *txnWriter) addOffsets(group string, timeout time.Duration) (int16, error) {
	request := kmsg.NewPtrAddOffsetsToTxnRequest()
	request.SetVersion(3)
	request.TransactionalID, request.ProducerID, request.ProducerEpoch, request.Group = t.transactionalID, t.producerID, t.epoch, group
	response, err := t.coordinator.call(request, timeout)
	if err != nil {
		return 0, err
	}
	return response.(*kmsg.AddOffsetsToTxnResponse).ErrorCode, nil
}

// route asks, on the connection the writer holds, for the topic id of the topic (Metadata v12) and the broker that leads its partition zero.
func (t *txnWriter) route(topic string, timeout time.Duration) (topicID string, leader int32, address string, err error) {
	request := kmsg.NewPtrMetadataRequest()
	request.SetVersion(12)
	asked := kmsg.NewMetadataRequestTopic()
	asked.Topic = &topic
	request.Topics = []kmsg.MetadataRequestTopic{asked}
	response, err := t.coordinator.call(request, timeout)
	if err != nil {
		return "", 0, "", err
	}
	metadata := response.(*kmsg.MetadataResponse)
	leader = -1
	for _, entry := range metadata.Topics {
		if entry.Topic == nil || *entry.Topic != topic {
			continue
		}
		if entry.ErrorCode != 0 {
			return "", 0, "", fmt.Errorf("Metadata for %s answered error %d", topic, entry.ErrorCode)
		}
		topicID = hex.EncodeToString(entry.TopicID[:])
		for _, p := range entry.Partitions {
			if p.Partition == 0 {
				leader = p.Leader
			}
		}
	}
	for _, b := range metadata.Brokers {
		if b.NodeID == leader {
			return topicID, leader, fmt.Sprintf("%s:%d", b.Host, b.Port), nil
		}
	}
	return "", 0, "", fmt.Errorf("the Metadata response does not name the leader %d of %s-0", leader, topic)
}
