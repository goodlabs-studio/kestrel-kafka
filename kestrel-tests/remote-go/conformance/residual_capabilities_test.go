// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// C213 to C217 (#56): the residual capabilities of the ORKA integration, over the remote protocol against the real sidecar: a
// truncation that keeps exactly N bytes, the controller a Metadata answer names, a stop-reading that also acts on the connections a broker has
// open, and the lifecycle of a broker id (add on a new endpoint, removal of the controller, the move recorded).

func openWithBrokers(t *testing.T, f *fixture, brokers uint32) *remotev1.Opened {
	t.Helper()
	req := createRequest("k1", f.sess)
	req.Specification.Brokers = brokers
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	return op.GetCreateSession().GetOpened()
}

func truncateKeeping(mode remotev1.FrameCorruption, keep *uint32) *remotev1.ResponsePatchSpec {
	m := mode
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_CorruptFrame{
		CorruptFrame: &remotev1.FrameCorruptionPatch{Mode: &m, KeepBytes: keep}}}
}

// rawFrameBytes sends one request written by hand and returns how many bytes of the answer frame (its length prefix included) arrive
// before the connection ends or the frame is whole, and the declared size of the frame.
func rawFrameBytes(t *testing.T, addr string, key, version int16, body []byte) (received int, declared int) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	frame := binary.BigEndian.AppendUint16(nil, uint16(key))
	frame = binary.BigEndian.AppendUint16(frame, uint16(version))
	frame = binary.BigEndian.AppendUint32(frame, 7)
	frame = binary.BigEndian.AppendUint16(frame, 0xffff)
	frame = append(frame, body...)
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(frame))), frame...)); err != nil {
		t.Fatal(err)
	}
	head := make([]byte, 4)
	n, err := io.ReadFull(c, head)
	if err != nil {
		return n, 0
	}
	declared = int(binary.BigEndian.Uint32(head))
	rest, _ := io.ReadAll(io.LimitReader(c, int64(declared)))
	return 4 + len(rest), declared
}

func metadataV1Body() []byte {
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(1)
	return req.AppendTo(nil)
}

func controllerNamedBy(t *testing.T, addr string) int32 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.RequestRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	resp, err := kmsg.NewPtrMetadataRequest().RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatal(err)
	}
	return resp.ControllerID
}

func TestC213_aTruncatedAnswerKeepsExactlyTheBytesAskedForAndKeepBytesOnAnotherModeOrOutOfBoundsIsRefused(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	if got := featuresOf(t, f); !contains(got, "fault.patch.keep-bytes.v1") {
		t.Fatalf("the host advertises the feature: %v", got)
	}
	nine, zero, huge := uint32(9), uint32(0), uint32(1<<20+1)
	for key, rule := range map[string]*remotev1.FaultRuleSpec{
		"a1": patchRuleOn(3, "p1", truncateKeeping(remotev1.FrameCorruption_FRAME_CORRUPTION_GARBAGE_BODY, &nine)),
		"a2": patchRuleOn(3, "p2", truncateKeeping(remotev1.FrameCorruption_FRAME_CORRUPTION_TRUNCATE, &zero)),
		"a3": patchRuleOn(3, "p3", truncateKeeping(remotev1.FrameCorruption_FRAME_CORRUPTION_TRUNCATE, &huge)),
	} {
		_, err := f.armRaw(id, key, rule)
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		f.assertNoRecord(t, id, key)
	}

	whole, declared := rawFrameBytes(t, addr, 3, 1, metadataV1Body())
	if whole != 4+declared || declared < 20 {
		t.Fatalf("premise: the genuine answer is whole: %d of %d", whole, 4+declared)
	}
	f.arm(t, id, "b1", patchRuleOn(3, "keep", truncateKeeping(remotev1.FrameCorruption_FRAME_CORRUPTION_TRUNCATE, &nine)))
	if got, _ := rawFrameBytes(t, addr, 3, 1, metadataV1Body()); got != 9 {
		t.Fatalf("exactly nine bytes of the frame arrive, its length prefix included: %d", got)
	}
	f.waitFault(t, id, "keep", waitFired, 20000)
	f.arm(t, id, "b2", patchRuleOn(3, "half", truncateKeeping(remotev1.FrameCorruption_FRAME_CORRUPTION_TRUNCATE, nil)))
	if got, _ := rawFrameBytes(t, addr, 3, 1, metadataV1Body()); got == 9 || got >= whole {
		t.Fatalf("without keep_bytes the cut is the backend's own, short of the frame and not at nine: %d of %d", got, whole)
	}
	if again, _ := rawFrameBytes(t, addr, 3, 1, metadataV1Body()); again != whole {
		t.Fatalf("both rules fired once: the next answer is whole: %d of %d", again, whole)
	}
}

func TestC214_aMetadataPatchNamesAnAdvertisedControllerWhileTheNativeControllerIsUntouchedAndStatingNoBrokerIsRefused(t *testing.T) {
	f := newFixture(t)
	opened := openWithBrokers(t, f, 3)
	id := opened.GetSessionId()
	addrs := opened.GetBootstrapServers()
	native := controllerNamedBy(t, addrs[0])
	advertised := int32(0)
	if native == advertised {
		advertised = 1
	}
	_, err := f.armRaw(id, "a1", patchRuleOn(3, "p1", &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetControllerId{
		SetControllerId: &remotev1.SetControllerIdPatch{}}}))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a1")

	every := int32(-1)
	rule := patchRuleOn(3, "adv", &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetControllerId{
		SetControllerId: &remotev1.SetControllerIdPatch{BrokerId: &advertised}}})
	rule.Selector.OccurrenceTimes = &every
	f.arm(t, id, "b1", rule)
	for i := 0; i < 3; i++ {
		if got := controllerNamedBy(t, addrs[1]); got != advertised {
			t.Fatalf("answer %d names the advertised controller %d, not %d", i, advertised, got)
		}
	}
	f.waitFault(t, id, "adv", waitFired, 20000)
	if op, err := f.disarmRaw(id, "d1", "adv"); err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("disarm: %v %v", op, err)
	}
	if got := controllerNamedBy(t, addrs[1]); got != native {
		t.Fatalf("without the patch Metadata names the native controller %d again: %d", native, got)
	}
}

// describedControllerNamedBy asks DescribeCluster (api 60) of the broker at addr and returns the controller the answer names.
func describedControllerNamedBy(t *testing.T, addr string) int32 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.RequestRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	resp, err := kmsg.NewPtrDescribeClusterRequest().RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("DescribeCluster answered error %d", resp.ErrorCode)
	}
	return resp.ControllerID
}

func TestC217_aDescribeClusterPatchNamesAnAdvertisedControllerWhileTheNativeControllerIsUntouchedAndStatingNoBrokerIsRefused(t *testing.T) {
	f := newFixture(t)
	opened := openWithBrokers(t, f, 3)
	id := opened.GetSessionId()
	addrs := opened.GetBootstrapServers()
	native := describedControllerNamedBy(t, addrs[0])
	advertised := int32(0)
	if native == advertised {
		advertised = 1
	}
	_, err := f.armRaw(id, "a1", patchRuleOn(60, "p1", &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetControllerId{
		SetControllerId: &remotev1.SetControllerIdPatch{}}}))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "a1")

	every := int32(-1)
	rule := patchRuleOn(60, "adv", &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_SetControllerId{
		SetControllerId: &remotev1.SetControllerIdPatch{BrokerId: &advertised}}})
	rule.Selector.OccurrenceTimes = &every
	f.arm(t, id, "b1", rule)
	for i := 0; i < 3; i++ {
		if got := describedControllerNamedBy(t, addrs[1]); got != advertised {
			t.Fatalf("DescribeCluster answer %d names the advertised controller %d, not %d", i, advertised, got)
		}
	}
	f.waitFault(t, id, "adv", waitFired, 20000)
	// The native controller is untouched, witnessed independently through Metadata (not patched: the rule is on api 60 only).
	if got := controllerNamedBy(t, addrs[1]); got != native {
		t.Fatalf("a patch on DescribeCluster leaves Metadata and the native controller alone: want %d, got %d", native, got)
	}
	if op, err := f.disarmRaw(id, "d1", "adv"); err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("disarm: %v %v", op, err)
	}
	if got := describedControllerNamedBy(t, addrs[1]); got != native {
		t.Fatalf("without the patch DescribeCluster names the native controller %d again: %d", native, got)
	}
}

func apiVersionsFrameWith(correlation uint32) []byte {
	frame := binary.BigEndian.AppendUint32(nil, 10)
	frame = binary.BigEndian.AppendUint16(frame, 18)
	frame = binary.BigEndian.AppendUint16(frame, 0)
	frame = binary.BigEndian.AppendUint32(frame, correlation)
	return binary.BigEndian.AppendUint16(frame, 0xffff)
}

// answerWithin reads one whole answer frame within d, and says whether it arrived.
func answerWithin(c net.Conn, d time.Duration) bool {
	_ = c.SetReadDeadline(time.Now().Add(d))
	head := make([]byte, 4)
	if _, err := io.ReadFull(c, head); err != nil {
		return false
	}
	_, err := io.ReadFull(c, make([]byte, binary.BigEndian.Uint32(head)))
	return err == nil
}

func TestC215_aStopReadingScopedToABrokerAlsoHoldsTheConnectionsItAlreadyHasOpenAndDisarmingReleasesThemWhileIncludeOpenOnARefusalIsRefused(t *testing.T) {
	f := newFixture(t)
	opened := openWithBrokers(t, f, 2)
	id := opened.GetSessionId()
	addrs := opened.GetBootstrapServers()
	if got := featuresOf(t, f); !contains(got, "fault.connection.selector.open.v1") {
		t.Fatalf("the host advertises the feature: %v", got)
	}
	zero := int32(0)
	bound := uint32(30000)
	refusing := connRule("c1", 1, refuseAction())
	refusing.Selector.IncludeOpen = true
	_, err := f.armConnRaw(id, "a1", refusing)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)

	held, err := net.DialTimeout("tcp", addrs[0], 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	healthy, err := net.DialTimeout("tcp", addrs[1], 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer healthy.Close()
	for i, c := range []net.Conn{held, healthy} {
		_, _ = c.Write(apiVersionsFrameWith(uint32(i + 1)))
		if !answerWithin(c, 10*time.Second) {
			t.Fatalf("premise: connection %d is open and served", i)
		}
	}

	rule := connRule("deaf", 1, stopReadingAction(&bound))
	rule.Selector.BrokerId = &zero
	rule.Selector.IncludeOpen = true
	f.armConn(t, id, "b1", rule)
	if r, err := f.waitConnStalled(id, "deaf", 20000); err != nil || readConnectionWait(r) != "stalled" {
		t.Fatalf("the open connection is recorded as stalled: %v %v", r, err)
	}
	_, _ = held.Write(apiVersionsFrameWith(9))
	_, _ = healthy.Write(apiVersionsFrameWith(9))
	if !answerWithin(healthy, 10*time.Second) {
		t.Fatal("the other broker's open connection is served")
	}
	if answerWithin(held, 700*time.Millisecond) {
		t.Fatal("the scoped broker's open connection answered while it should be deaf")
	}
	if op, err := f.disarmConnRaw(id, "d1", "deaf"); err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("disarm: %v %v", op, err)
	}
	if !answerWithin(held, 10*time.Second) {
		t.Fatal("disarming released what the rule held back")
	}
}

func TestC216_aControllerThatIsRemovedMovesToTheLowestSurvivingBrokerAndTheMoveIsRecordedWhileABrokerMayBeAddedAgainOnANewEndpoint(t *testing.T) {
	f := newFixture(t)
	opened := openWithBrokers(t, f, 3)
	id := opened.GetSessionId()
	addrs := opened.GetBootstrapServers()
	if got := featuresOf(t, f); !contains(got, "cluster.mutation.add-broker.new-endpoint.v1") {
		t.Fatalf("the host advertises the feature: %v", got)
	}
	native := controllerNamedBy(t, addrs[0])
	if native != 2 {
		t.Fatalf("premise: the controller is the last broker: %d", native)
	}
	removed := native
	f.mutate(t, id, "m1", &remotev1.MutateStep{Mutation: &remotev1.MutateStep_RemoveBroker{
		RemoveBroker: &remotev1.RemoveBrokerMutation{BrokerId: &removed}}})
	if got := controllerNamedBy(t, addrs[0]); got != 0 {
		t.Fatalf("the lowest surviving broker is the controller: %d", got)
	}
	again := removed
	f.mutate(t, id, "m2", &remotev1.MutateStep{Mutation: &remotev1.MutateStep_AddBroker{
		AddBroker: &remotev1.AddBrokerMutation{BrokerId: &again, NewEndpoint: true}}})
	if got := controllerNamedBy(t, addrs[0]); got != 0 {
		t.Fatalf("adding a broker moves no controller: %d", got)
	}
	finished := f.finish(t, id, "f")
	var moves []*remotev1.ObservedEvent_ControllerMoved
	for _, ev := range eventsOf(t, finished) {
		if m := ev.GetControllerMoved(); m != nil {
			moves = append(moves, m)
		}
	}
	if len(moves) != 1 || moves[0].GetFromBroker() != 2 || moves[0].GetToBroker() != 0 {
		t.Fatalf("one move is recorded, from the broker that left to the one chosen: %v", moves)
	}
}

func featuresOf(t *testing.T, f *fixture) []string {
	t.Helper()
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return caps.GetSupportedFeatures()
}
