// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.application.port;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a type as <em>consumer</em> level (consolidation design 4, #525 S9) where its package is classified at another
 * level: a type that a consumer holds and calls (the sub-APIs of a {@code ClusterHandle}, for example) although it is
 * declared beside the extension contracts of an spi package. The architecture tests resolve a type's API level from this
 * marker first and from its package second. It has no run-time effect.
 *
 * @see Spi
 */
@Documented
@Retention(RetentionPolicy.CLASS)
@Target(ElementType.TYPE)
public @interface Consumer {}
