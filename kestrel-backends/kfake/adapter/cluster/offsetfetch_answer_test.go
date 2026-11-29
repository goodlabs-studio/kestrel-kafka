// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// An OffsetFetch error is answered in the shape of the request's version: one error for the request from version 2 to
// 7, one per group from version 8, and a version before 2 (whose response has no error to carry) is not answered at all.
func TestAnOffsetFetchErrorIsAnsweredInTheShapeOfTheVersion(t *testing.T) {
	v7 := kmsg.NewPtrOffsetFetchRequest()
	v7.Version = 7
	v7.Group = "g"
	resp, ok := answerWithError(v7, 15).(*kmsg.OffsetFetchResponse)
	if !ok || resp.ErrorCode != 15 || resp.GetVersion() != 7 {
		t.Fatalf("version 7: %+v", resp)
	}

	v9 := kmsg.NewPtrOffsetFetchRequest()
	v9.Version = 9
	v9.Groups = []kmsg.OffsetFetchRequestGroup{{Group: "a"}, {Group: "b"}}
	resp, ok = answerWithError(v9, 30).(*kmsg.OffsetFetchResponse)
	if !ok || len(resp.Groups) != 2 || resp.Groups[0].Group != "a" || resp.Groups[1].ErrorCode != 30 {
		t.Fatalf("version 9: %+v", resp)
	}

	v1 := kmsg.NewPtrOffsetFetchRequest()
	v1.Version = 1
	v1.Group = "g"
	if answerWithError(v1, 15) != nil {
		t.Fatal("version 1 has no error in its response, so it cannot be answered with one; the executor must close instead")
	}
}
