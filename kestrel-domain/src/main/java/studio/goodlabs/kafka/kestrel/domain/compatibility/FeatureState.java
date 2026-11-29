// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package studio.goodlabs.kafka.kestrel.domain.compatibility;

/** Whether a feature is usable on a cluster. */
public enum FeatureState {
    /** The release does not have the feature. */
    ABSENT,
    /** The release has it and it is switched off. */
    DISABLED,
    ENABLED,
    /** It cannot be established. */
    UNKNOWN
}
