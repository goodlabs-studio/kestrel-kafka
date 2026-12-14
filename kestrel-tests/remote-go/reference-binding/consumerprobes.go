// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The probe families (operation-family qualification, #525 S21): an ApiVersions request and one exact Produce at version 7, each on a connection the application opened,
// reporting what the broker answered, exactly as received.

// probeApiVersions sends one ApiVersions request (version 3) and reports the range the broker advertised for each API asked about.
func (c *ConsumerClient) probeApiVersions(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetProbeApiVersions()
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	observed := &remotev1.ActorApiVersionsObservation{Action: call.Ref}
	if c.defect == ProbesNothing {
		// nothing is sent: a range that looks plausible is reported for every API asked about
		for _, api := range action.GetApis() {
			observed.Ranges = append(observed.Ranges, &remotev1.ApiVersionRangeObservation{Api: api, Minimum: proto.Int32(0), Maximum: proto.Int32(3)})
		}
	} else {
		request := kmsg.NewPtrApiVersionsRequest()
		request.SetVersion(3)
		request.ClientSoftwareName, request.ClientSoftwareVersion = "consumer-client", "1.0.0"
		response, err := w.call(request, millis(action.GetTimeoutMillis()))
		if err != nil {
			return nil, err
		}
		answered := response.(*kmsg.ApiVersionsResponse)
		if answered.ErrorCode != 0 {
			return nil, fmt.Errorf("the ApiVersions response is an error: %d", answered.ErrorCode)
		}
		for _, api := range action.GetApis() {
			found := false
			for _, advertised := range answered.ApiKeys {
				if uint32(advertised.ApiKey) != api {
					continue
				}
				found = true
				minimum, maximum := int32(advertised.MinVersion), int32(advertised.MaxVersion)
				if c.defect == ReportsAWrongProbeAnswer {
					minimum, maximum = 0, 0
				}
				observed.Ranges = append(observed.Ranges, &remotev1.ApiVersionRangeObservation{Api: api, Minimum: proto.Int32(minimum), Maximum: proto.Int32(maximum)})
			}
			if !found {
				return nil, fmt.Errorf("the ApiVersions response does not advertise API %d", api)
			}
		}
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(), ApiVersions: []*remotev1.ActorApiVersionsObservation{observed}}}}, nil
}

// wireThrottleProbe sends one exact Produce (version 7) on the connection to the leader and reports the throttle its response carried.
func (c *ConsumerClient) wireThrottleProbe(_ context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetWireThrottleProbe()
	if action.GetApi() != remotev1.ThrottleApi_THROTTLE_API_PRODUCE {
		return nil, fmt.Errorf("the consumer application performs the exact throttle probe for Produce only: the %s probe is not one of its operations", action.GetApi())
	}
	w, err := c.wireOfActor(action.GetActor())
	if err != nil {
		return nil, err
	}
	millis32 := int32(1234) // nothing is sent: the throttle the application assumes
	if c.defect != ProbesNothing {
		request := kmsg.NewPtrProduceRequest()
		request.SetVersion(int16(action.GetVersion()))
		request.Acks, request.TimeoutMillis = -1, int32(action.GetTimeoutMillis())
		t := kmsg.NewProduceRequestTopic()
		t.Topic = call.Opened.Topic
		p := kmsg.NewProduceRequestTopicPartition()
		p.Partition, p.Records = int32(action.GetPartition()), recordBatchOf(action.GetValue())
		t.Partitions = []kmsg.ProduceRequestTopicPartition{p}
		request.Topics = []kmsg.ProduceRequestTopic{t}
		response, err := w.call(request, millis(action.GetTimeoutMillis()))
		if err != nil {
			return nil, err
		}
		millis32 = response.(*kmsg.ProduceResponse).ThrottleMillis
		if c.defect == ReportsAWrongProbeAnswer {
			millis32 = 0
		}
	}
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: action.GetActor(),
		ThrottleProbes: []*remotev1.ActorThrottleObservation{{Action: call.Ref, Millis: proto.Int32(millis32)}}}}}, nil
}
