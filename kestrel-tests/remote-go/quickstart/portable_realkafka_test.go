// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

//go:build realkafka

package quickstart

import (
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
	"testing"
)

// Only the execution target changes; the recipe and the native workload do not.
func TestRealKafka_PortableExternalRecipe(t *testing.T) {
	runPortableRecipe(t, &remotev1.ExecutionTarget{Backend: "kafka", BackendOptions: map[string]string{"provisioner": "managed"}}, "hello", true)
}
