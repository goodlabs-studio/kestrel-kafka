// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"fmt"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// An API version ceiling (ADR-0015 amendment, "advertised ceilings") lowers the maximum version of an API that a broker
// ADVERTISES in its ApiVersions answer. It never raises one (a ceiling above what kfake supports changes nothing), it does not
// close connections, and it is never enforced: a request above the advertised ceiling that kfake natively supports is still
// accepted, so a test can prove from the request itself that a client sent a version it should not have. Removing a ceiling
// restores the native maximum. A ceiling is per broker, or cluster-wide when the broker is not named, and the more specific
// one decides. An answer that carries an error (a handshake fault, an unsupported version) is never clamped: a matching
// handshake fault takes precedence over the ceiling and leaves it in place.

type ceilingKey struct {
	port string // "" for every broker
	api  int16
}

// SetCeiling lowers the advertised maximum of api on the broker listening on port ("" for every broker) to max, or removes the
// ceiling when max is negative.
func (t *Transport) SetCeiling(port string, api int16, max int16) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ceilings == nil {
		t.ceilings = map[ceilingKey]int16{}
	}
	if max < 0 {
		delete(t.ceilings, ceilingKey{port, api})
		return
	}
	t.ceilings[ceilingKey{port, api}] = max
}

// ceilingOf is the ceiling of api on the broker listening on port, the broker's own before the cluster's.
func (t *Transport) ceilingOfLocked(port string, api int16) (int16, bool) {
	if c, ok := t.ceilings[ceilingKey{port, api}]; ok {
		return c, true
	}
	c, ok := t.ceilings[ceilingKey{"", api}]
	return c, ok
}

// clampApiVersions lowers the maxima in the ApiVersions response frame p to the ceilings of the broker on port. ok is false when
// nothing was changed (no ceiling applies, the answer carries an error, or no entry is above its ceiling), and the genuine
// frame is then written as it is.
func (t *Transport) clampApiVersions(port string, version int16, p []byte) (out []byte, ok bool, err error) {
	t.mu.Lock()
	any := len(t.ceilings) > 0
	t.mu.Unlock()
	if !any {
		return p, false, nil
	}
	changed := false
	out, err = rewriteResponse(int16(kmsg.ApiVersions), version, p, func(resp kmsg.Response) error {
		r, isVersions := resp.(*kmsg.ApiVersionsResponse)
		if !isVersions {
			return fmt.Errorf("transport: an ApiVersions frame did not decode as ApiVersions")
		}
		if r.ErrorCode != 0 {
			return nil // a handshake fault or an unsupported version: the error takes precedence and the ceiling stays
		}
		t.mu.Lock()
		defer t.mu.Unlock()
		kept := r.ApiKeys[:0:0]
		for _, k := range r.ApiKeys {
			if ceiling, has := t.ceilingOfLocked(port, k.ApiKey); has && ceiling < k.MaxVersion {
				changed = true
				if ceiling < k.MinVersion {
					continue // nothing is left to advertise for the API
				}
				k.MaxVersion = ceiling
			}
			kept = append(kept, k)
		}
		r.ApiKeys = kept
		return nil
	})
	if err != nil {
		// A broker that does not speak the ApiVersions version asked for answers in version 0, with UNSUPPORTED_VERSION (kfake does
		// for a version above its own, which a newer client sends first): that answer carries an error, so the ceiling stays out of it,
		// exactly as for any other answer that carries one (ORKA G10, 2026-11-25).
		if _, v0 := decodeAt(int16(kmsg.ApiVersions), 0, p[4:], nil); v0 == nil {
			return p, false, nil
		}
		return p, false, err
	}
	if !changed {
		return p, false, nil
	}
	return out, true, nil
}
