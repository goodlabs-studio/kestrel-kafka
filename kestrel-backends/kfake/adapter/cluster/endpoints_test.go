// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type broker struct {
	node int32
	addr string
}

// metadataBrokers is the broker list a client reads from the cluster, through the bootstrap address.
func metadataBrokers(t *testing.T, bootstrap string, opts ...kgo.Opt) []broker {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(bootstrap)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("metadata through %s: %v", bootstrap, err)
	}
	var out []broker
	for _, b := range resp.Brokers {
		out = append(out, broker{b.NodeID, net.JoinHostPort(b.Host, strconv.Itoa(int(b.Port)))})
	}
	return out
}

// freePorts finds n consecutive ports that nothing listens on right now.
func freePorts(t *testing.T, n int) int {
	t.Helper()
	for base := 20000; base < 60000; base += 37 {
		var held []net.Listener
		ok := true
		for i := 0; i < n && ok; i++ {
			l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(base+i)))
			if err != nil {
				ok = false
				break
			}
			held = append(held, l)
		}
		for _, l := range held {
			l.Close()
		}
		if ok {
			return base
		}
	}
	t.Fatal("no free port range")
	return 0
}

func start(t *testing.T, brokers int, ep Endpoints) *Cluster {
	t.Helper()
	c, err := Start(Spec{Brokers: brokers, Major: 3, Minor: 7, Endpoints: ep})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestTheDefaultIsLoopbackOnPortsTheSystemPicks(t *testing.T) {
	c := start(t, 2, Endpoints{})
	for _, a := range c.Addrs() {
		if h, _, _ := net.SplitHostPort(a); h != "127.0.0.1" {
			t.Fatalf("default endpoint %s is not loopback", a)
		}
	}
}

func TestClientsAreToldTheAdvertisedHostWhileTheSocketBindsTheBindHost(t *testing.T) {
	c := start(t, 2, Endpoints{BindHost: "127.0.0.1", AdvertisedHost: "localhost"})
	for _, a := range c.Addrs() {
		if h, _, _ := net.SplitHostPort(a); h != "localhost" {
			t.Fatalf("bootstrap address %s does not use the advertised host", a)
		}
	}
	seen := metadataBrokers(t, c.Addrs()[0])
	if len(seen) != 2 {
		t.Fatalf("a client sees %d brokers, want 2: %v", len(seen), seen)
	}
	for _, b := range seen {
		if h, _, _ := net.SplitHostPort(b.addr); h != "localhost" {
			t.Fatalf("Metadata names %s for node %d, not the advertised host", b.addr, b.node)
		}
	}
	// A bound address is not the advertised one: the sidecar reaches the brokers on the bind host.
	for _, n := range c.nodes {
		a := n.local
		if h, _, _ := net.SplitHostPort(a); h != "127.0.0.1" {
			t.Fatalf("the sidecar would dial %s", a)
		}
	}
}

func TestAWildcardBindStillLetsTheBackendProbeItsOwnBrokers(t *testing.T) {
	c := start(t, 1, Endpoints{BindHost: "0.0.0.0", AdvertisedHost: "localhost"})
	if _, err := c.Compatibility(context.Background()); err != nil {
		t.Fatalf("probing through a wildcard bind: %v", err)
	}
}

func TestAWildcardIsProbedThroughTheLoopbackOfItsOwnFamily(t *testing.T) {
	for bind, want := range map[string]string{
		"0.0.0.0":     "127.0.0.1",
		"::":          "::1",
		"":            "127.0.0.1",
		"10.0.0.7":    "10.0.0.7",
		"2001:db8::1": "2001:db8::1",
	} {
		got := localAddrs([]string{"advertised.example:9092"}, bind)
		if h, p, _ := net.SplitHostPort(got[0]); h != want || p != "9092" {
			t.Fatalf("bind %q is probed at %s, want host %s and the same port", bind, got[0], want)
		}
	}
}

func TestAnIPv6WildcardBindIsProbedOverIPv6(t *testing.T) {
	if l, err := net.Listen("tcp", "[::1]:0"); err != nil {
		t.Skipf("no IPv6 loopback here: %v", err)
	} else {
		l.Close()
	}
	c := start(t, 1, Endpoints{BindHost: "::", AdvertisedHost: "localhost"})
	if _, err := c.Compatibility(context.Background()); err != nil {
		t.Fatalf("probing through an IPv6 wildcard bind: %v", err)
	}
}

// The bind host is where the socket opens, not only what the sidecar dials: a second loopback
// address is reachable on its own and the default one is not.
func TestTheSocketOpensOnTheBindHostAndNowhereElse(t *testing.T) {
	if l, err := net.Listen("tcp", "127.0.0.2:0"); err != nil {
		t.Skipf("no second loopback address here: %v", err)
	} else {
		l.Close()
	}
	c := start(t, 1, Endpoints{BindHost: "127.0.0.2", AdvertisedHost: "localhost"})
	_, port, _ := net.SplitHostPort(c.Addrs()[0])
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.2", port), 5*time.Second)
	if err != nil {
		t.Fatalf("the broker is not listening on its bind host: %v", err)
	}
	conn.Close()
	if conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", port), 2*time.Second); err == nil {
		conn.Close()
		t.Fatal("the broker answers on 127.0.0.1 although it was bound to 127.0.0.2")
	}
}

func TestPinnedPortsMapNodeIdsToAddressesInOrder(t *testing.T) {
	base := freePorts(t, 3)
	c := start(t, 3, Endpoints{BasePort: base})
	seen := metadataBrokers(t, c.Addrs()[0])
	if len(seen) != 3 {
		t.Fatalf("a client sees %d brokers: %v", len(seen), seen)
	}
	for _, b := range seen {
		want := net.JoinHostPort("127.0.0.1", strconv.Itoa(base+int(b.node)))
		if b.addr != want {
			t.Fatalf("node %d is at %s, want %s", b.node, b.addr, want)
		}
	}
}

func TestAPortAlreadyInUseFailsTheStartAndLeavesNoListenerBehind(t *testing.T) {
	base := freePorts(t, 3)
	blocker, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(base+1)))
	if err != nil {
		t.Skipf("could not hold the port: %v", err)
	}
	defer blocker.Close()

	if c, err := Start(Spec{Brokers: 3, Major: 3, Minor: 7, Endpoints: Endpoints{BasePort: base}}); err == nil {
		c.Close()
		t.Fatal("a cluster started on a port that is in use")
	}
	// The broker that did bind (node 0) must have been released.
	l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(base)))
	if err != nil {
		t.Fatalf("the failed start leaked its listener on %d: %v", base, err)
	}
	l.Close()
}

func TestClosingTheClusterReleasesItsPorts(t *testing.T) {
	base := freePorts(t, 2)
	c, err := Start(Spec{Brokers: 2, Major: 3, Minor: 7, Endpoints: Endpoints{BasePort: base}})
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	// Close returns after the listeners are closed, and closing a listening socket releases its port at once (no connection was
	// ever made, so nothing lingers): the ports are free when it returns, with nothing to poll for. The in-memory form is
	// TestClosingTheClusterReleasesItsPortsAtOnceOnTheVirtualNetwork; this one keeps the operating system's own release real.
	for i := 0; i < 2; i++ {
		l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(base+i)))
		if err != nil {
			t.Fatalf("port %d was not released by Close: %v", base+i, err)
		}
		l.Close()
	}
}

func TestEndpointsThatCannotWorkAreRefusedBeforeAnythingStarts(t *testing.T) {
	for name, ep := range map[string]Endpoints{
		"bind host that is not an address": {BindHost: "not-an-ip"},
		"advertised host with a port":      {AdvertisedHost: "host:9092"},
		"ports beyond the range":           {BasePort: 65535},
	} {
		if err := ep.Validate(2); err == nil {
			t.Errorf("%s was accepted", name)
		}
		if c, err := Start(Spec{Brokers: 2, Major: 3, Minor: 7, Endpoints: ep}); err == nil {
			c.Close()
			t.Errorf("%s started a cluster", name)
		}
	}
}
