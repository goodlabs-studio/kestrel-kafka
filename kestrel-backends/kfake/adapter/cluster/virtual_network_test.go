// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/twmb/franz-go/pkg/kfake"
)

// The actual transport wrapper, recorder and backend run over the in-memory network inside a synctest bubble: no socket, no
// real clock. This establishes nothing about real TCP, which the rest of the package's tests keep.
func TestAClusterRunsOverTheVirtualNetworkInsideASynctestBubble(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var network kfake.VirtualNetwork
		c, err := Start(Spec{
			Brokers:   1,
			Major:     3,
			Minor:     7,
			Endpoints: Endpoints{BasePort: 9092},
			Network:   Network{Listen: network.Listen, Dial: network.DialContext},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		cl, err := kgo.NewClient(kgo.SeedBrokers(c.Addrs()...), kgo.Dialer(network.DialContext))
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := cl.Request(ctx, kmsg.NewPtrApiVersionsRequest())
		if err != nil {
			t.Fatal(err)
		}
		if r := resp.(*kmsg.ApiVersionsResponse); r.ErrorCode != 0 || len(r.ApiKeys) == 0 {
			t.Fatalf("ApiVersions = error %d with %d APIs", r.ErrorCode, len(r.ApiKeys))
		}

		ranges, err := c.Compatibility(ctx)
		if err != nil {
			t.Fatalf("the backend's probe of its own brokers over the virtual network: %v", err)
		}
		if len(ranges) != 1 {
			t.Fatalf("probed %d brokers, want 1", len(ranges))
		}
	})
}

// startVirtual starts a cluster whose listeners and own connections are on an in-memory network, for a test running inside a
// synctest bubble. The cluster is released with the test. Clients reach it with kgo.Dialer(network.DialContext).
func startVirtual(t *testing.T, spec Spec) (*Cluster, *kfake.VirtualNetwork) {
	t.Helper()
	network := new(kfake.VirtualNetwork)
	if spec.Major == 0 {
		spec.Major, spec.Minor = 3, 7
	}
	if spec.Endpoints.BasePort == 0 {
		spec.Endpoints.BasePort = 9092
	}
	spec.Network = Network{Listen: network.Listen, Dial: network.DialContext}
	c, err := Start(spec)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, network
}

// virtualClient is a kgo client of c over the in-memory network. It is closed with the test.
func virtualClient(t *testing.T, c *Cluster, network *kfake.VirtualNetwork, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	opts = append([]kgo.Opt{kgo.SeedBrokers(c.Addrs()...), kgo.Dialer(network.DialContext)}, opts...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// Closing the cluster releases its ports by the time Close returns: nothing about it is waited for. On the in-memory network this is
// asserted without a poll and without any virtual time passing; the real-socket twin (TestClosingTheClusterReleasesItsPorts) keeps its
// bounded poll, because when the operating system hands a port back is the operating system's.
func TestClosingTheClusterReleasesItsPortsAtOnceOnTheVirtualNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var network kfake.VirtualNetwork
		c, err := Start(Spec{
			Brokers: 2, Major: 3, Minor: 7, Endpoints: Endpoints{BasePort: 9092},
			Network: Network{Listen: network.Listen, Dial: network.DialContext},
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		c.Close()
		for _, port := range []string{"9092", "9093"} {
			l, err := network.Listen("tcp", "127.0.0.1:"+port)
			if err != nil {
				t.Fatalf("port %s was not released when Close returned: %v", port, err)
			}
			_ = l.Close()
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("releasing the ports took %v", elapsed)
		}
	})
}

// A start that fails on a port in use releases the listeners of the brokers that did bind, and says so by error, not by a cluster.
func TestAStartThatFailsOnAPortInUseReleasesTheListenersItBoundOnTheVirtualNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var network kfake.VirtualNetwork
		blocker, err := network.Listen("tcp", "127.0.0.1:9093")
		if err != nil {
			t.Fatal(err)
		}
		defer blocker.Close()
		if c, err := Start(Spec{
			Brokers: 3, Major: 3, Minor: 7, Endpoints: Endpoints{BasePort: 9092},
			Network: Network{Listen: network.Listen, Dial: network.DialContext},
		}); err == nil {
			c.Close()
			t.Fatal("a cluster started on a port that is in use")
		}
		l, err := network.Listen("tcp", "127.0.0.1:9092")
		if err != nil {
			t.Fatalf("the failed start leaked its listener on 9092: %v", err)
		}
		_ = l.Close()
	})
}
