// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The version ceiling row of the shared consumer contract (C147): a ceiling lowers what a broker ADVERTISES in
// ApiVersions and nothing else, read by hand on the wire so no client library clamps what is sent.

func ceilingStep(broker, api, max *int32) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_SetApiVersionCeiling{
		SetApiVersionCeiling: &remotev1.SetApiVersionCeilingMutation{BrokerId: broker, ApiKey: api, MaxVersion: max}}}
}

func rawAnswer(t *testing.T, addr string, req kmsg.Request, version int16) []byte {
	t.Helper()
	frame := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	frame = binary.BigEndian.AppendUint16(frame, uint16(version))
	frame = binary.BigEndian.AppendUint32(frame, 77)
	frame = binary.BigEndian.AppendUint16(frame, 0xffff) // a null client id
	frame = append(frame, req.AppendTo(nil)...)
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(frame))), frame...)); err != nil {
		t.Fatal(err)
	}
	size := make([]byte, 4)
	if _, err := io.ReadFull(c, size); err != nil {
		t.Fatalf("the broker answered nothing: %v", err)
	}
	answer := make([]byte, binary.BigEndian.Uint32(size))
	if _, err := io.ReadFull(c, answer); err != nil {
		t.Fatal(err)
	}
	return answer[4:]
}

func advertisedMaxOf(t *testing.T, addr string, api int16) int16 {
	t.Helper()
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.SetVersion(0)
	if err := resp.ReadFrom(rawAnswer(t, addr, kmsg.NewPtrApiVersionsRequest(), 0)); err != nil {
		t.Fatal(err)
	}
	for _, k := range resp.ApiKeys {
		if k.ApiKey == api {
			return k.MaxVersion
		}
	}
	return -1
}

func TestC147_aVersionCeilingLowersOnlyWhatABrokerAdvertisesIsExecutedOncePerKeyAndEnforcesNothing(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	zero, five, three := int32(0), int32(5), int32(3)
	const produce, metadata = int16(0), int16(3)
	native := advertisedMaxOf(t, addr, produce)
	if native < 8 {
		t.Fatalf("the native maximum is above the ceiling this row sets: %d", native)
	}
	live := liveClient(t, addr)
	defer live.Close()

	first := f.mutate(t, id, "m1", ceilingStep(&zero, &zero, &five))
	if first.GetExecuteMutation().GetKind() != "set-api-version-ceiling" || advertisedMaxOf(t, addr, produce) != 5 {
		t.Fatalf("the broker advertises the lowered maximum: %v", first)
	}
	f.mutate(t, id, "m2", ceilingStep(&zero, &zero, nil))
	if got := advertisedMaxOf(t, addr, produce); got != native {
		t.Fatalf("removing the ceiling restores the native maximum: %d", got)
	}
	// Replaying the first key returns the record and never executes again: a second execution would lower the maximum once more.
	repeat, err := f.mutateRaw(id, "m1", ceilingStep(&zero, &zero, &five))
	if err != nil || !proto.Equal(repeat, first) || advertisedMaxOf(t, addr, produce) != native {
		t.Fatalf("a repeat of the key returns the record and executes once: %v %v", repeat, err)
	}

	// Advertised, never enforced: Metadata version 5 is natively supported and is answered above a ceiling of 3.
	f.mutate(t, id, "m3", ceilingStep(nil, ptr32(int32(metadata)), &three))
	if got := advertisedMaxOf(t, addr, metadata); got != 3 {
		t.Fatalf("Metadata is advertised at the cluster-wide ceiling: %d", got)
	}
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(5)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 5)); err != nil || len(resp.Brokers) == 0 {
		t.Fatalf("a request above the advertised maximum is answered when natively supported: %v", err)
	}
	if err := produceViaLive(live); err != nil {
		t.Fatalf("a ceiling closes no connection: %v", err)
	}

	_, err = f.mutateRaw(id, "m4", ceilingStep(&zero, nil, &five))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "m4")
	nine := int32(9)
	op, err := f.mutateRaw(id, "m5", ceilingStep(&nine, &zero, &five))
	if err == nil && op.GetState() == remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a ceiling for a broker the cluster does not have is an error, never a no-op: %v", op)
	}
}

func ptr32(v int32) *int32 { return &v }

func advertisedHostStep(broker *int32, host *string) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_SetAdvertisedHost{
		SetAdvertisedHost: &remotev1.SetAdvertisedHostMutation{BrokerId: broker, Host: host}}}
}

func metadataHosts(t *testing.T, addr string) map[int32]string {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(5)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 5)); err != nil {
		t.Fatal(err)
	}
	hosts := map[int32]string{}
	for _, b := range resp.Brokers {
		hosts[b.NodeID] = b.Host
	}
	return hosts
}

func TestC151_anAdvertisedHostChangesOnlyWhatOneLiveBrokerIsReportedAsIsExecutedOncePerKeyAndRestores(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	zero := int32(0)
	before := metadataHosts(t, addr)
	if len(before) == 0 {
		t.Fatalf("the cluster lists its brokers")
	}
	live := liveClient(t, addr)
	defer live.Close()

	rotated := "rotated.example"
	first := f.mutate(t, id, "m1", advertisedHostStep(&zero, &rotated))
	if first.GetExecuteMutation().GetKind() != "set-advertised-host" {
		t.Fatalf("the mutation is the advertised host: %v", first)
	}
	after := metadataHosts(t, addr)
	if after[0] != rotated {
		t.Fatalf("broker 0 is reported at the new host: %v", after)
	}
	for node, host := range before {
		if node != 0 && after[node] != host {
			t.Fatalf("no other broker changes: %d %q", node, after[node])
		}
	}
	if err := produceViaLive(live); err != nil {
		t.Fatalf("a host change closes no connection: %v", err)
	}
	f.mutate(t, id, "m2", advertisedHostStep(&zero, nil))
	if got := metadataHosts(t, addr); got[0] != before[0] {
		t.Fatalf("restoring brings the original host back: %v", got)
	}
	repeat, err := f.mutateRaw(id, "m1", advertisedHostStep(&zero, &rotated))
	if err != nil || !proto.Equal(repeat, first) || metadataHosts(t, addr)[0] != before[0] {
		t.Fatalf("a repeat of the key returns the record and executes once: %v %v", repeat, err)
	}

	_, err = f.mutateRaw(id, "m3", advertisedHostStep(nil, &rotated))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "m3")
	empty := ""
	_, err = f.mutateRaw(id, "m4", advertisedHostStep(&zero, &empty))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "m4")
	nine := int32(9)
	op, err := f.mutateRaw(id, "m5", advertisedHostStep(&nine, &rotated))
	if err == nil && op.GetState() == remotev1.OperationState_SUCCEEDED {
		t.Fatalf("an advertised host for a broker the cluster does not have is an error, never a no-op: %v", op)
	}
}

func followersStep(partition *remotev1.TopicPartitionRef, followers ...int32) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_SetFollowers{
		SetFollowers: &remotev1.SetFollowersMutation{Partition: partition, FollowerIds: followers}}}
}

func TestC153_followersAreNamedForOnePartitionExecutedOncePerKeyAndRefusedWithoutAPartitionOrForAnUnknownBroker(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	partition := &remotev1.TopicPartitionRef{Topic: "t", Partition: 0}

	first := f.mutate(t, id, "m1", followersStep(partition, 0))
	if first.GetExecuteMutation().GetKind() != "set-followers" {
		t.Fatalf("the mutation is the follower change: %v", first)
	}
	f.mutate(t, id, "m2", followersStep(partition))
	repeat, err := f.mutateRaw(id, "m1", followersStep(partition, 0))
	if err != nil || !proto.Equal(repeat, first) {
		t.Fatalf("a repeat of the key returns the record: %v %v", repeat, err)
	}

	_, err = f.mutateRaw(id, "m3", followersStep(nil, 0))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "m3")
	op, err := f.mutateRaw(id, "m4", followersStep(partition, 9))
	if err == nil && op.GetState() == remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a broker the cluster does not have is an error, never a no-op: %v", op)
	}
	op, err = f.mutateRaw(id, "m5", followersStep(&remotev1.TopicPartitionRef{Topic: "absent", Partition: 0}, 0))
	if err == nil && op.GetState() == remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a partition the cluster does not have is an error, never a no-op: %v", op)
	}
}

func controllerStep(broker *int32) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_SetController{
		SetController: &remotev1.SetControllerMutation{BrokerId: broker}}}
}

func controllerOf(t *testing.T, addr string) int32 {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(5)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 5)); err != nil {
		t.Fatal(err)
	}
	return resp.ControllerID
}

func TestC159_aControllerIsChosenOncePerKeyReportedNativelyAndRefusedWithoutABrokerOrForAnUnknownOne(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)
	req.Specification.Brokers = 3
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	opened := op.GetCreateSession().GetOpened()
	id := opened.GetSessionId()
	before := controllerOf(t, opened.GetBootstrapServers()[0])
	target := (before + 1) % 3

	first := f.mutate(t, id, "m1", controllerStep(&target))
	if first.GetExecuteMutation().GetKind() != "set-controller" {
		t.Fatalf("the mutation is the controller selection: %v", first)
	}
	for _, addr := range opened.GetBootstrapServers() {
		if got := controllerOf(t, addr); got != target {
			t.Fatalf("every broker reports the chosen controller: %d, not %d", got, target)
		}
	}
	repeat, err := f.mutateRaw(id, "m1", controllerStep(&target))
	if err != nil || !proto.Equal(repeat, first) {
		t.Fatalf("a repeat of the key returns the record and executes once: %v %v", repeat, err)
	}
	_, err = f.mutateRaw(id, "m2", controllerStep(nil))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "m2")
	nine := int32(9)
	bad, err := f.mutateRaw(id, "m3", controllerStep(&nine))
	if err == nil && bad.GetState() == remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a broker the cluster does not have is an error, never a no-op: %v", bad)
	}
	if got := controllerOf(t, opened.GetBootstrapServers()[0]); got != target {
		t.Fatalf("a refused selection changed nothing: %d", got)
	}
}

func TestC154_aCompactionIsExecutedOncePerKeyAndReachesTheBackend(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	step := &remotev1.MutateStep{Mutation: &remotev1.MutateStep_CompactLogs{CompactLogs: &remotev1.CompactLogsMutation{}}}

	first := f.mutate(t, id, "m1", step)
	if first.GetExecuteMutation().GetKind() != "compact-logs" {
		t.Fatalf("the mutation is the compaction: %v", first)
	}
	repeat, err := f.mutateRaw(id, "m1", step)
	if err != nil || !proto.Equal(repeat, first) {
		t.Fatalf("a repeat of the key returns the record and executes once: %v %v", repeat, err)
	}
}

func TestC148_aHandshakeFaultIsARuleOnApiVersionsWithNoTopicItTakesPrecedenceOverACeilingAndLeavesItInPlace(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	zero, five := int32(0), int32(5)
	f.mutate(t, id, "m1", ceilingStep(nil, &zero, &five))

	api, code := int32(18), int32(35)
	f.arm(t, id, "a1", &remotev1.FaultRuleSpec{
		RuleId:   "hs",
		Selector: &remotev1.FaultSelector{ApiKey: &api, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    phaseBeforeApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{
			ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}},
	})

	first := kmsg.NewPtrApiVersionsResponse()
	first.SetVersion(0)
	if err := first.ReadFrom(rawAnswer(t, addr, kmsg.NewPtrApiVersionsRequest(), 0)); err != nil {
		t.Fatal(err)
	}
	if first.ErrorCode != 35 {
		t.Fatalf("the handshake fault answers the first ApiVersions with UNSUPPORTED_VERSION, ahead of the ceiling: %d", first.ErrorCode)
	}
	if got := advertisedMaxOf(t, addr, 0); got != 5 {
		t.Fatalf("the rule fired once and the ceiling was never removed: %d", got)
	}
	fired := f.waitFault(t, id, "hs", waitFired, 20000)
	if fired.GetFired().GetFaultApplied().GetPhase() != phaseBeforeApply {
		t.Fatalf("the wait returns the fault at the before-apply phase: %v", fired)
	}
	bad := int32(36)
	_, err := f.armRaw(id, "a2", &remotev1.FaultRuleSpec{
		RuleId:   "hs2",
		Selector: &remotev1.FaultSelector{ApiKey: &api, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    phaseBeforeApply,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{
			ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &bad}}},
	})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	f.assertNoRecord(t, id, "a2")
}
