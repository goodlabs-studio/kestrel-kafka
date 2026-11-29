// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"errors"
	"net"
)

var errCorruptNothing = errors.New("transport: a frame corruption cannot be applied to a response with no body")

// A frame corruption (ADR-0015 amendment, "frame corruption") spoils the ENCODED frame of a genuine response instead of editing
// the decoded one, so it is the only patch of its rule. The request was handled natively first, as for every patch.
//
// A frame with a wrong correlation id or a garbage body is a complete frame, so it is recorded as the response of its request
// (reporting no errors: nothing decodes), caused by the fault. A truncated frame is never recorded as a response: the first
// half of it is written, the connection is lost, and the close is caused by the fault.

// HasCorruption reports whether ops hold a frame corruption.
func HasCorruption(ops []PatchOp) bool {
	for _, op := range ops {
		switch op.Kind {
		case PatchWrongCorrelationID, PatchGarbageBody, PatchTruncate:
			return true
		}
	}
	return false
}

var garbage = [4]byte{0xde, 0xad, 0xbe, 0xef}

// writeCorrupted writes the frame p (length prefix included) spoiled as f.patch asks, and records what happened.
func (c *tconn) writeCorrupted(f *frame, p []byte) (int, error) {
	kind := f.patch.ops[0].Kind
	if len(p) < 9 {
		// Nothing to spoil in a frame without a body: the genuine frame is written and the session fails, never a silent pass.
		if obs := c.t.observer(); obs != nil {
			obs.Defect(errCorruptNothing)
		}
		return c.writeThrough(p)
	}
	seq := f.patch.applied()
	f.responseCause = seq
	if kind == PatchTruncate {
		cut := 4 + (len(p)-4)/2
		if keep := f.patch.ops[0].KeepBytes; keep > 0 {
			// A truncated frame is never whole: a value at or past the frame cuts it one byte short.
			cut = keep
			if cut > len(p)-1 {
				cut = len(p) - 1
			}
		}
		_, _ = c.writeThrough(p[:cut])
		c.closeBecause(&closeCause{requestID: f.requestID, seq: seq})
		return 0, net.ErrClosed
	}
	q := append([]byte(nil), p...)
	switch kind {
	case PatchWrongCorrelationID:
		binary.BigEndian.PutUint32(q[4:8], binary.BigEndian.Uint32(q[4:8])+1)
	case PatchGarbageBody:
		for i := 8; i < len(q); i++ {
			q[i] = garbage[i%len(garbage)]
		}
	}
	c.beginWriting(f)
	n, err := c.writeThrough(q)
	if err == nil && n == len(q) {
		n = len(p)
		if c.observed {
			if obs := c.t.observer(); obs != nil {
				obs.ResponseWritten(f.requestID, c.id, nil, nil, len(q)-4, seq)
			}
		}
	}
	return n, err
}
