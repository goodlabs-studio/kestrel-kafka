// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// Controller delegation (owner decision of 2026-11-25, adapted from a proxy's controller delegation).
//
// kfake serves the requests only the controller serves (CreateTopics, DeleteTopics, CreatePartitions, and the SCRAM credential
// changes) on the controller alone, and answers NOT_CONTROLLER on every other broker. A real broker forwards them. While
// delegation is on, a broker that is not the controller executes such a request by putting it to the controller, as a request of
// the backend's own (own.go: never observed, counted, matched or held as the system under test's), and answers the client with
// the controller's genuine answer. The request the client made is the one in the trace; the delegation is recorded as an event
// of its own, caused by that request, and only when it ran. It is a backend-local delegation, not an exchange of Kafka's
// broker-to-broker forwarding protocol, and nothing here says it is.

// ControllerRoutedAPIs are the requests a delegating broker hands to the controller.
var ControllerRoutedAPIs = []int16{19, 20, 37, 51} // CreateTopics, DeleteTopics, CreatePartitions, AlterUserScramCredentials

// DelegationReport is one delegation that ran: the request, the broker that received it and the controller that executed it.
type DelegationReport struct {
	Request  string
	API      int16
	From, To int32
}

// delegationVersion is a flexible version of a routed API, so that the delegated copy can carry the tag that keeps it
// byte-unique (own.go). A request already flexible keeps its own version.
var delegationVersion = map[int16]int16{19: 5, 20: 4, 37: 2, 51: 0}

type delegation struct {
	on         atomic.Bool
	controller atomic.Int32
}

// SetControllerForwarding turns the delegation of controller requests on or off, for every broker.
func (c *Cluster) SetControllerForwarding(on bool) {
	c.deleg.on.Store(on)
}

// InstallControllerDelegation registers the control that delegates, for each routed API. requestID says which request the loop is
// handling (the engine's id), and report is called, off the request loop, for each delegation that ran. Call it once, before traffic.
func (c *Cluster) InstallControllerDelegation(requestID func() string, report func(DelegationReport)) {
	for _, api := range ControllerRoutedAPIs {
		api := api
		c.c.ControlKey(api, func(r kmsg.Request) (kmsg.Response, error, bool) { //nolint:revive,staticcheck // kfake control signature
			c.c.KeepControl()
			if !c.deleg.on.Load() || c.tr.CurrentRequestInternal() {
				return nil, nil, false
			}
			info, ok := c.c.CurrentRequest()
			to := c.deleg.controller.Load()
			if !ok || info.Node < 0 || info.Node == to {
				return nil, nil, false // served natively: the controller itself
			}
			if !info.Authenticated {
				// A client that has not authenticated is not served by the broker it asked, so no other broker serves it in its
				// place: the request goes on to kfake's own admission, which refuses it as it refuses every request of such a client.
				return nil, nil, false
			}
			var acting *Principal
			if info.User != "" {
				// The delegated copy is the client's request, so the controller authorises it as the client: the principal that
				// authenticated here, and the host its ACLs are checked against.
				acting = &Principal{User: info.User, Host: info.Host}
			}
			id := requestID()
			var resp kmsg.Response
			var err error
			// The loop is free while the request sleeps, so the controller can serve the delegated copy.
			c.c.SleepControl(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				resp, err = c.delegate(ctx, r, to, acting)
			})
			if err != nil {
				// Never a guess: the client is not answered with an error the cluster did not give, the connection ends.
				return nil, fmt.Errorf("kestrel: the controller request could not be delegated: %w", err), true
			}
			resp.SetVersion(r.GetVersion())
			report(DelegationReport{Request: id, API: api, From: info.Node, To: to})
			return resp, nil, true
		})
	}
}

// delegate puts a copy of r to the broker to, as a request of the backend's own that acts for the client's principal (nil when the
// cluster has no principals), and returns its answer.
func (c *Cluster) delegate(ctx context.Context, r kmsg.Request, to int32, acting *Principal) (kmsg.Response, error) {
	version := r.GetVersion()
	if !r.IsFlexible() {
		v, ok := delegationVersion[r.Key()]
		if !ok {
			return nil, fmt.Errorf("%w: %s v%d cannot be delegated", ErrOwnRequest, kmsg.NameForKey(r.Key()), version)
		}
		version = v
	}
	cp := kmsg.RequestForKey(r.Key())
	cp.SetVersion(r.GetVersion())
	if err := cp.ReadFrom(r.AppendTo(nil)); err != nil {
		return nil, fmt.Errorf("%w: the request cannot be copied: %v", ErrOwnRequest, err)
	}
	cp.SetVersion(version)
	c.mu.Lock()
	n, ok := c.nodes[to]
	c.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: the controller %d is not in the cluster", ErrOwnRequest, to)
	}
	index := c.tr.listenerIndex(n.local)
	if index < 0 {
		return nil, errors.New("the controller has no listener")
	}
	return c.ownRequestFor(ctx, index, cp, acting)
}

// listenerIndex is the position of the listener bound to the port of local, or -1. The port is what identifies a broker's listener: the
// address a listener reports is the one the cluster advertises (Addr), which is not where it is bound once a host is advertised
// (ClusterSpecification.endpoints), and a request of the backend's own never leaves the process, so it never uses the advertised name.
func (t *Transport) listenerIndex(local string) int {
	_, port, err := net.SplitHostPort(local)
	if err != nil {
		return -1
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i, l := range t.listeners {
		if _, bound, err := net.SplitHostPort(l.Listener.Addr().String()); err == nil && bound == port {
			return i
		}
	}
	return -1
}
