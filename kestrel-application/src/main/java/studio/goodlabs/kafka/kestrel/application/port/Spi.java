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
 * Marks a type as <em>spi</em> level (consolidation design 4, #525 S9) where its package is classified at another level:
 * an extension contract for backend providers, workload executors or infrastructure integration that sits among consumer
 * types. The architecture tests resolve a type's API level from this marker first and from its package second, and no
 * consumer or authoring type may expose an spi type. It has no run-time effect.
 *
 * <p>On a <em>method</em> or <em>constructor</em> of a consumer or authoring type it declares a deliberate gateway into
 * the spi level (the raw session of a cluster handle, the registration of a backend provider): the one place a signature
 * may name an spi type, visible where it is declared and in the generated documentation.
 *
 * @see Consumer
 */
@Documented
@Retention(RetentionPolicy.CLASS)
@Target({ElementType.TYPE, ElementType.METHOD, ElementType.CONSTRUCTOR})
public @interface Spi {}
