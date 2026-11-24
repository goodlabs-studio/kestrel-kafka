package cluster

import (
	"encoding/binary"
	"fmt"

	"github.com/twmb/franz-go/pkg/kbin"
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
	if t.refuseAmbiguous(requestID, "substitute its response") {
		return
	}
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

// substituteResponse decodes the response frame p (size, correlation id, body), sets every error code the API reports to
// code, and encodes it again with the original header. An error means the response cannot be substituted: the
// caller then writes the genuine response and reports a defect, never a response that pretends the fault happened.
func substituteResponse(api, version int16, p []byte, code int16) (out []byte, err error) {
	resp := kmsg.ResponseForKey(api)
	if resp == nil {
		return nil, fmt.Errorf("transport: api %d has no response to substitute", api)
	}
	resp.SetVersion(version)
	r := kbin.Reader{Src: p[4:]}
	_ = r.Int32() // correlation id
	if resp.IsFlexible() && api != int16(kmsg.ApiVersions) {
		kmsg.SkipTags(&r)
	}
	headerLen := len(p) - 4 - len(r.Src)
	if err := safeReadFrom(resp, r.Src); err != nil {
		return nil, fmt.Errorf("transport: the response to api %d version %d did not decode: %w", api, version, err)
	}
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
		return nil, fmt.Errorf("transport: no error codes of api %d can be substituted", api)
	}
	out = append(out, p[:4+headerLen]...)
	out = resp.AppendTo(out)
	binary.BigEndian.PutUint32(out[:4], uint32(len(out)-4))
	return out, nil
}
