// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"fmt"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// substitution replaces the error codes of the genuine response of a request that was applied (ADR-0015 amendment,
// typed outcomes after apply). The request is processed natively, so its effect stands; only the answer differs.
type substitution struct {
	code int16
	// applied runs when the response is about to be written and returns the sequence of the FaultApplied it recorded,
	// which the response is then attributed to.
	applied func() uint64
}

// Substitute makes the response to requestID carry code in place of the codes the broker produced, when kfake writes
// it, which is after the request was applied. applied runs at that moment, so FaultApplied is recorded after the
// request took effect and only if there is a response to substitute. A request with no response (an acks=0 Produce)
// or one whose connection is already gone is never substituted and nothing is recorded as a fault.
func (t *Transport) Substitute(requestID string, code int16, applied func() uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.byRequest[requestID]; f != nil && !f.noResponse {
		f.substitute = &substitution{code: code, applied: applied}
	}
}

// SubstitutableAPI says whether the response of api carries error codes that Substitute can replace.
func SubstitutableAPI(api int16) bool {
	return api == int16(kmsg.Produce) || api == int16(kmsg.OffsetCommit)
}

// substituteResponse sets every error code the response frame p reports to code, keeping every other field: the request was
// applied, and only the answer differs. An error means the response cannot be substituted (see rewriteResponse).
func substituteResponse(api, version int16, p []byte, code int16) ([]byte, error) {
	return rewriteResponse(api, version, p, func(resp kmsg.Response) error {
		switch rr := resp.(type) {
		case *kmsg.ProduceResponse:
			for i := range rr.Topics {
				for j := range rr.Topics[i].Partitions {
					rr.Topics[i].Partitions[j].ErrorCode = code
				}
			}
		case *kmsg.OffsetCommitResponse:
			for i := range rr.Topics {
				for j := range rr.Topics[i].Partitions {
					rr.Topics[i].Partitions[j].ErrorCode = code
				}
			}
		default:
			return fmt.Errorf("transport: no error codes of api %d can be substituted", api)
		}
		return nil
	})
}
