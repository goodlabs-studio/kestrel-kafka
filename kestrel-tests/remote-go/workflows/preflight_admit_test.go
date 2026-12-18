// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

func TestCanProceedAcceptsOnlyEstablishedAndUndeterminable(t *testing.T) {
	if !canProceed(remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED) {
		t.Fatal("ESTABLISHED may proceed")
	}
	if !canProceed(remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE) {
		t.Fatal("UNDETERMINABLE may proceed")
	}
	if canProceed(remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED) {
		t.Fatal("REFUSED must not proceed")
	}
	if canProceed(remotev1.PreflightStatus_PREFLIGHT_STATUS_UNSPECIFIED) {
		t.Fatal("UNSPECIFIED must not proceed (fail closed)")
	}
	if canProceed(remotev1.PreflightStatus(99)) {
		t.Fatal("an unrecognized status must not proceed (fail closed)")
	}
}
