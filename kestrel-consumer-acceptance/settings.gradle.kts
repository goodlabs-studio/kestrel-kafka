// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// A project that is NOT part of the KESTREL build: it is what a consumer of the published artifacts has
// (ADR-0014, F). It resolves KESTREL only from the local staging repository that
// :kestrel-dist:verifyDistribution fills, and nothing here includes the modules of the repository.
rootProject.name = "kestrel-consumer-acceptance"
