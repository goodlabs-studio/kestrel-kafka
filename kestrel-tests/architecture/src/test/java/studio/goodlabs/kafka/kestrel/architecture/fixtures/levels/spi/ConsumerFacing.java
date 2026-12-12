// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.architecture.fixtures.levels.spi;

import studio.goodlabs.kafka.kestrel.application.port.Consumer;

/** In an spi package, and marked as consumer: a consumer type may expose it. */
@Consumer
public interface ConsumerFacing {}
