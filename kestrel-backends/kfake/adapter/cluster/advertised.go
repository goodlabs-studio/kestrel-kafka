// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"fmt"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// An advertised host (ADR-0015 amendment, "advertised host") changes what the cluster REPORTS as the host of a live broker, in
// the answers that carry a broker's address: the brokers of Metadata, the coordinator of FindCoordinator and the brokers of
// DescribeCluster. The broker keeps listening where it was, no connection is touched and the advertised port is unchanged, so a
// client that refreshes its metadata dials the new host, which the test makes resolve to the same listener (a DNS rotation).
// It is a representation change of the answers, like a response patch, and it never reaches the cluster's own state.

// SetAdvertisedHost makes the answers name host as the host of broker node, or restores the host kfake reports when host is
// empty.
func (t *Transport) SetAdvertisedHost(node int32, host string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if host == "" {
		delete(t.advertised, node)
		return
	}
	if t.advertised == nil {
		t.advertised = map[int32]string{}
	}
	t.advertised[node] = host
}

// advertise rewrites the broker hosts in the response frame p of api when an advertised host applies. changed is false when
// nothing applies and the genuine frame is then written as it is.
func (t *Transport) advertise(api, version int16, p []byte) (out []byte, changed bool, err error) {
	switch api {
	case int16(kmsg.Metadata), int16(kmsg.FindCoordinator), int16(kmsg.DescribeCluster):
	default:
		return p, false, nil
	}
	t.mu.Lock()
	any := len(t.advertised) > 0
	t.mu.Unlock()
	if !any {
		return p, false, nil
	}
	out, err = rewriteResponse(api, version, p, func(resp kmsg.Response) error {
		t.mu.Lock()
		defer t.mu.Unlock()
		set := func(node int32, host *string) {
			if h, ok := t.advertised[node]; ok && *host != h {
				*host = h
				changed = true
			}
		}
		switch r := resp.(type) {
		case *kmsg.MetadataResponse:
			for i := range r.Brokers {
				set(r.Brokers[i].NodeID, &r.Brokers[i].Host)
			}
		case *kmsg.FindCoordinatorResponse:
			if version < 4 {
				set(r.NodeID, &r.Host)
			}
			for i := range r.Coordinators {
				set(r.Coordinators[i].NodeID, &r.Coordinators[i].Host)
			}
		case *kmsg.DescribeClusterResponse:
			for i := range r.Brokers {
				set(r.Brokers[i].NodeID, &r.Brokers[i].Host)
			}
		default:
			return fmt.Errorf("transport: a frame did not decode as the API whose advertised hosts it carries")
		}
		return nil
	})
	if err != nil || !changed {
		return p, false, err
	}
	return out, true, nil
}

// SetAdvertisedHost changes the host the cluster advertises for broker id, or restores it when host is nil.
func (c *Cluster) SetAdvertisedHost(id int32, host *string) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClosed
	}
	if _, ok := c.nodes[id]; !ok {
		c.mu.Unlock()
		return fmt.Errorf("%w: broker %d is not in the cluster", ErrNotFound, id)
	}
	c.mu.Unlock()
	if host != nil && *host == "" {
		return fmt.Errorf("%w: an advertised host is not empty", ErrInvalid)
	}
	value := ""
	if host != nil {
		value = *host
	}
	c.tr.SetAdvertisedHost(id, value)
	return nil
}
