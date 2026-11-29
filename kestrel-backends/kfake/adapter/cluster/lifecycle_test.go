// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"errors"
	"net"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func ids(brokers []broker) []int32 {
	out := make([]int32, 0, len(brokers))
	for _, b := range brokers {
		out = append(out, b.node)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func equal(a, b []int32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// controllerOf is the controller a client reads from Metadata.
func controllerOf(t *testing.T, bootstrap string) int32 {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	return resp.ControllerID
}

func TestABrokerIsAddedWithTheNextIdAndTheOthersKeepTheirs(t *testing.T) {
	c := start(t, 3, Endpoints{})
	added, err := c.AddBroker(-1)
	if err != nil {
		t.Fatal(err)
	}
	if added != 3 {
		t.Fatalf("the next id after 0,1,2 is 3, got %d", added)
	}
	if got := ids(metadataBrokers(t, c.Addrs()[0])); !equal(got, []int32{0, 1, 2, 3}) {
		t.Fatalf("brokers a client sees: %v", got)
	}
	if c.Controller() != 2 || controllerOf(t, c.Addrs()[0]) != 2 {
		t.Fatal("adding a broker changed the controller")
	}
	if explicit, err := c.AddBroker(10); err != nil || explicit != 10 {
		t.Fatalf("explicit id: %d, %v", explicit, err)
	}
	if _, err := c.AddBroker(10); err == nil {
		t.Fatal("adding a broker with an id that is in the cluster succeeded")
	}
}

func TestAnAddedBrokerListensWhereTheBasePortSays(t *testing.T) {
	base := freePorts(t, 5)
	c := start(t, 2, Endpoints{BasePort: base})
	added, err := c.AddBroker(-1)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range metadataBrokers(t, c.Addrs()[0]) {
		if _, p, _ := net.SplitHostPort(b.addr); p != strconv.Itoa(base+int(b.node)) {
			t.Fatalf("broker %d (added %d) listens on %s, not base+id", b.node, added, p)
		}
	}
}

func TestARemovedBrokerIsGoneForClientsAndItsConnectionsEnd(t *testing.T) {
	c := start(t, 3, Endpoints{})
	var seen struct {
		sync.Mutex
		reasons []CloseReason
	}
	c.Transport().Observe(closeRecorder(func(r CloseReason) {
		seen.Lock()
		seen.reasons = append(seen.reasons, r)
		seen.Unlock()
	}))

	// A client connected to broker 0 before it is removed.
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()[0]), kgo.RequestRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := cl.Broker(0).Request(ctx, kmsg.NewPtrMetadataRequest()); err != nil {
		t.Fatal(err)
	}
	removedAddr := c.Addrs()[0]

	if err := c.RemoveBroker(0); err != nil {
		t.Fatal(err)
	}
	if got := ids(metadataBrokers(t, c.Addrs()[0])); !equal(got, []int32{1, 2}) {
		t.Fatalf("brokers a client sees after removing 0: %v", got)
	}
	if _, err := cl.Broker(0).Request(ctx, kmsg.NewPtrMetadataRequest()); err == nil {
		t.Fatal("a connection to the removed broker is still served")
	}
	if conn, err := net.DialTimeout("tcp", removedAddr, time.Second); err == nil {
		_ = conn.Close()
		t.Fatalf("the removed broker still accepts connections on %s", removedAddr)
	}
	seen.Lock()
	defer seen.Unlock()
	found := false
	for _, r := range seen.reasons {
		found = found || r == CloseBrokerRemoved
	}
	if !found {
		t.Fatalf("the close was reported as %v, not as the removal of the broker", seen.reasons)
	}
}

type closeRecorder func(CloseReason)

func (closeRecorder) ResponseWritten(string, string, *int16, *ResponseErrors, int, uint64) {}
func (f closeRecorder) ConnectionStalled(string, string, uint64)                           {}
func (f closeRecorder) ConnectionClosed(_, _ string, r CloseReason, _ uint64)              { f(r) }
func (closeRecorder) Defect(error)                                                         {}

func TestARemovalThatCannotHappenIsAnErrorAndChangesNothing(t *testing.T) {
	c := start(t, 3, Endpoints{})
	if err := c.RemoveBroker(7); !errors.Is(err, ErrNotFound) {
		t.Fatalf("removing a broker that is not in the cluster: %v, want ErrNotFound", err)
	}
	if _, err := c.AddBroker(1); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("adding a broker id in use: %v, want ErrAlreadyExists", err)
	}
	if got := ids(metadataBrokers(t, c.Addrs()[0])); !equal(got, []int32{0, 1, 2}) {
		t.Fatalf("a refused removal changed the cluster: %v", got)
	}

	single := start(t, 1, Endpoints{})
	if err := single.RemoveBroker(0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("removing the last broker: %v, want ErrInvalid", err)
	}
}

func TestTheControllerIsAlwaysABrokerThereIs(t *testing.T) {
	c := start(t, 3, Endpoints{})
	check := func(step string) {
		t.Helper()
		ctl := controllerOf(t, c.Addrs()[0])
		for _, b := range metadataBrokers(t, c.Addrs()[0]) {
			if b.node == ctl {
				return
			}
		}
		t.Fatalf("after %s the controller %d is not a broker of the cluster", step, ctl)
	}
	check("start")
	if _, err := c.AddBroker(-1); err != nil {
		t.Fatal(err)
	}
	check("an add")
	if err := c.RemoveBroker(0); err != nil {
		t.Fatal(err)
	}
	check("a removal")
	removed := c.Controller()
	moved, err := c.RemoveBrokerMoving(removed)
	if err != nil {
		t.Fatalf("removing the controller: %v", err)
	}
	if moved == nil || moved.From != removed || moved.To == removed || c.Controller() != moved.To {
		t.Fatalf("the controller moved to a surviving broker: %+v, now %d", moved, c.Controller())
	}
	check("the removal of the controller")
}

func TestTheProfileOfAClusterThatChangedCoversTheBrokersItHasNow(t *testing.T) {
	c := start(t, 2, Endpoints{})
	if _, err := c.AddBroker(-1); err != nil {
		t.Fatal(err)
	}
	if err := c.RemoveBroker(0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	profile, err := c.Compatibility(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, gone := profile[0]; gone || len(profile) != 2 {
		t.Fatalf("profile covers brokers %v", profile)
	}
}
