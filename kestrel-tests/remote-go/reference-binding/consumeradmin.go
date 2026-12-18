// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The consumer application's administration tooling: the native client's topic administration, which sends each request to the controller itself. The request names every
// resource it carries and is never split per topic; each resource's own verdict is what is reported, as the client received it.

// adminOf is the application's administration client for an actor, created on first use.
func (c *ConsumerClient) adminOf(call *bs.Call, actor string) (*kgo.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if client, ok := c.admins[actor]; ok {
		return client, nil
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(call.Opened.BootstrapServers...), kgo.ClientID(call.Opened.ClientIDPrefix+"."+actor))
	if err != nil {
		return nil, err
	}
	c.admins[actor] = client
	return client, nil
}

func verdictOf(topic string, code int16, value *string) *remotev1.ActorTopicVerdict {
	reported := int32(code)
	return &remotev1.ActorTopicVerdict{Topic: topic, ErrorCode: &reported, ConfigValue: value}
}

func (c *ConsumerClient) adminReport(call *bs.Call, actor string, verdicts []*remotev1.ActorTopicVerdict) *remotev1.ActorCompletionReport {
	return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: actor, TopicAdminObservations: []*remotev1.ActorTopicAdminObservation{{Action: call.Ref, Verdicts: verdicts}}}}}
}

// answered is the code the application reports for a resource the broker answered with this one.
func (c *ConsumerClient) answered(code int16) int16 {
	if c.defect == AcceptsEveryAdminRequest {
		return 0
	}
	return code
}

// createTopics sends one multi-resource CreateTopics request.
func (c *ConsumerClient) createTopics(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetCreateTopics()
	var verdicts []*remotev1.ActorTopicVerdict
	if c.defect == SkipsTheAdminRequest {
		for _, t := range action.GetTopics() {
			verdicts = append(verdicts, verdictOf(t.GetTopic(), 0, nil))
		}
		return c.adminReport(call, action.GetActor(), verdicts), nil
	}
	client, err := c.adminOf(call, action.GetActor())
	if err != nil {
		return nil, err
	}
	request := kmsg.NewPtrCreateTopicsRequest()
	request.ValidateOnly, request.TimeoutMillis = action.GetValidateOnly(), int32(action.GetTimeoutMillis())
	for _, t := range action.GetTopics() {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic, topic.NumPartitions, topic.ReplicationFactor = t.GetTopic(), int32(t.GetPartitions()), -1
		request.Topics = append(request.Topics, topic)
	}
	bound, cancel := context.WithTimeout(ctx, millis(action.GetTimeoutMillis()))
	defer cancel()
	response, err := client.Request(bound, request)
	if err != nil {
		return nil, err
	}
	byTopic := map[string]int16{}
	for _, t := range response.(*kmsg.CreateTopicsResponse).Topics {
		byTopic[t.Topic] = t.ErrorCode
	}
	for _, t := range action.GetTopics() {
		code, ok := byTopic[t.GetTopic()]
		if !ok {
			return nil, fmt.Errorf("the CreateTopics response does not name %q", t.GetTopic())
		}
		verdicts = append(verdicts, verdictOf(t.GetTopic(), c.answered(code), nil))
	}
	return c.adminReport(call, action.GetActor(), verdicts), nil
}

// topicAdmin sends one native administration request over every resource it names.
func (c *ConsumerClient) topicAdmin(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
	action := call.Action.GetTopicAdmin()
	if action.GetRoute() != remotev1.AdminRoute_ADMIN_ROUTE_UNSPECIFIED {
		return nil, fmt.Errorf("the consumer application administers topics through its native client only: the exact %s route is a retained exact-wire exchange with the controller, which this application does not perform (and it does not declare the controller endpoint a target may present)", action.GetRoute())
	}
	var verdicts []*remotev1.ActorTopicVerdict
	if c.defect == SkipsTheAdminRequest {
		for _, r := range action.GetResources() {
			var value *string
			if action.GetOperation() == remotev1.TopicAdminKind_TOPIC_ADMIN_KIND_DESCRIBE_CONFIG {
				empty := ""
				value = &empty
			}
			verdicts = append(verdicts, verdictOf(r.GetTopic(), 0, value))
		}
		return c.adminReport(call, action.GetActor(), verdicts), nil
	}
	client, err := c.adminOf(call, action.GetActor())
	if err != nil {
		return nil, err
	}
	timeout := int32(action.GetTimeoutMillis())
	bound, cancel := context.WithTimeout(ctx, millis(action.GetTimeoutMillis()))
	defer cancel()
	byTopic := map[string]int16{}
	described := map[string]string{}
	switch action.GetOperation() {
	case remotev1.TopicAdminKind_TOPIC_ADMIN_KIND_CREATE:
		request := kmsg.NewPtrCreateTopicsRequest()
		request.ValidateOnly, request.TimeoutMillis = action.GetValidateOnly(), timeout
		for _, r := range action.GetResources() {
			topic := kmsg.NewCreateTopicsRequestTopic()
			topic.Topic, topic.NumPartitions, topic.ReplicationFactor = r.GetTopic(), int32(r.GetPartitions()), -1
			request.Topics = append(request.Topics, topic)
		}
		response, err := client.Request(bound, request)
		if err != nil {
			return nil, err
		}
		for _, t := range response.(*kmsg.CreateTopicsResponse).Topics {
			byTopic[t.Topic] = t.ErrorCode
		}
	case remotev1.TopicAdminKind_TOPIC_ADMIN_KIND_DELETE:
		request := kmsg.NewPtrDeleteTopicsRequest()
		request.TimeoutMillis = timeout
		for _, r := range action.GetResources() {
			name := r.GetTopic()
			topic := kmsg.NewDeleteTopicsRequestTopic()
			topic.Topic = &name
			request.Topics = append(request.Topics, topic)
			request.TopicNames = append(request.TopicNames, name)
		}
		response, err := client.Request(bound, request)
		if err != nil {
			return nil, err
		}
		for _, t := range response.(*kmsg.DeleteTopicsResponse).Topics {
			if t.Topic != nil {
				byTopic[*t.Topic] = t.ErrorCode
			}
		}
	case remotev1.TopicAdminKind_TOPIC_ADMIN_KIND_EXPAND:
		request := kmsg.NewPtrCreatePartitionsRequest()
		request.ValidateOnly, request.TimeoutMillis = action.GetValidateOnly(), timeout
		for _, r := range action.GetResources() {
			topic := kmsg.NewCreatePartitionsRequestTopic()
			topic.Topic, topic.Count = r.GetTopic(), int32(r.GetPartitions())
			request.Topics = append(request.Topics, topic)
		}
		response, err := client.Request(bound, request)
		if err != nil {
			return nil, err
		}
		for _, t := range response.(*kmsg.CreatePartitionsResponse).Topics {
			byTopic[t.Topic] = t.ErrorCode
		}
	case remotev1.TopicAdminKind_TOPIC_ADMIN_KIND_SET_CONFIG:
		request := kmsg.NewPtrIncrementalAlterConfigsRequest()
		request.ValidateOnly = action.GetValidateOnly()
		for _, r := range action.GetResources() {
			resource := kmsg.NewIncrementalAlterConfigsRequestResource()
			resource.ResourceType, resource.ResourceName = kmsg.ConfigResourceTypeTopic, r.GetTopic()
			value := r.GetConfigValue()
			config := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
			config.Name, config.Op, config.Value = r.GetConfigKey(), kmsg.IncrementalAlterConfigOpSet, &value
			resource.Configs = append(resource.Configs, config)
			request.Resources = append(request.Resources, resource)
		}
		response, err := client.Request(bound, request)
		if err != nil {
			return nil, err
		}
		for _, r := range response.(*kmsg.IncrementalAlterConfigsResponse).Resources {
			byTopic[r.ResourceName] = r.ErrorCode
		}
	case remotev1.TopicAdminKind_TOPIC_ADMIN_KIND_DESCRIBE_CONFIG:
		request := kmsg.NewPtrDescribeConfigsRequest()
		for _, r := range action.GetResources() {
			resource := kmsg.NewDescribeConfigsRequestResource()
			resource.ResourceType, resource.ResourceName = kmsg.ConfigResourceTypeTopic, r.GetTopic()
			resource.ConfigNames = []string{r.GetConfigKey()}
			request.Resources = append(request.Resources, resource)
		}
		response, err := client.Request(bound, request)
		if err != nil {
			return nil, err
		}
		for _, r := range response.(*kmsg.DescribeConfigsResponse).Resources {
			byTopic[r.ResourceName] = r.ErrorCode
			for _, entry := range r.Configs {
				if entry.Value != nil {
					described[r.ResourceName+"\x00"+entry.Name] = *entry.Value
				}
			}
		}
	default:
		return nil, fmt.Errorf("unsupported topic administration kind %s", action.GetOperation())
	}
	for _, r := range action.GetResources() {
		code, ok := byTopic[r.GetTopic()]
		if !ok {
			return nil, fmt.Errorf("the administration response does not name %q", r.GetTopic())
		}
		var value *string
		if action.GetOperation() == remotev1.TopicAdminKind_TOPIC_ADMIN_KIND_DESCRIBE_CONFIG && code == 0 {
			v := described[r.GetTopic()+"\x00"+r.GetConfigKey()]
			value = &v
		}
		verdicts = append(verdicts, verdictOf(r.GetTopic(), c.answered(code), value))
	}
	return c.adminReport(call, action.GetActor(), verdicts), nil
}
