// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Run from the kfake module: this reads its actual advertisement, without starting a broker.
package main

import (
	"fmt"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
)

func main() {
	for _, id := range capability.Advertised() {
		fmt.Println(id)
	}
}
