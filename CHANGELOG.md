# Changelog

## [0.1.0-alpha.8](https://github.com/goodlabs-studio/kestrel-kafka/compare/v0.1.0-alpha.7...v0.1.0-alpha.8) (2026-12-20)


### Bug Fixes

* match Kafka OffsetFetch for a group that never committed ([#634](https://github.com/goodlabs-studio/kestrel-kafka/issues/634)) ([8a373fc](https://github.com/goodlabs-studio/kestrel-kafka/commit/8a373fc78ed2b187feb2788d99b90495136e2fff))

## [0.1.0-alpha.7](https://github.com/goodlabs-studio/kestrel-kafka/compare/v0.1.0-alpha.6...v0.1.0-alpha.7) (2026-12-18)


### ⚠ BREAKING CHANGES

* the catalogue revisions that declared a readback without judging it are retired and replaced by new immutable revisions with the same workload: produce.after-apply-response-loss-retry 1-4 are now 5-8, transaction.commit-abort-record-visibility 1-2 are now 3-4, produce.leader-move-retry 1 is now 2, metadata.produce-fetch-roundtrip 1 is now 2 and produce.after-apply-timeout-retry 1 is now 2. A request for a retired revision fails as an unknown revision. ExternalRun.Legacy gains a readback component, and WorkloadReport semantics may be unspecified when only readbacks are reported.

### Features

* consolidate the Java and remote consumer APIs (Gate 3) ([#620](https://github.com/goodlabs-studio/kestrel-kafka/issues/620)) ([c43acb6](https://github.com/goodlabs-studio/kestrel-kafka/commit/c43acb6a47afe8d34ea85fec610ebd6262fe8321))

### Bug Fixes

* remove obsolete verification gates blocking releases ([#629](https://github.com/goodlabs-studio/kestrel-kafka/issues/629))
* make failed unpublished releases recoverable ([#631](https://github.com/goodlabs-studio/kestrel-kafka/issues/631))

## [0.1.0-alpha.6](https://github.com/goodlabs-studio/kestrel-kafka/compare/v0.1.0-alpha.5...v0.1.0-alpha.6) (2026-12-10)


### ⚠ BREAKING CHANGES

* produce.acknowledgment-modes revision 1 is no longer registered. A consumer that pins it must pin revision 2; a request for revision 1 fails as an unknown revision.

### Features

* additive composition, result-bearing mutations, fault fields and consumer workflows ([#354](https://github.com/goodlabs-studio/kestrel-kafka/issues/354)) ([f839d50](https://github.com/goodlabs-studio/kestrel-kafka/commit/f839d505cd9e70e0690f6c25584ab28c72dea8af))
* discover, bind, inspect and author scenarios from the Java and remote APIs ([#352](https://github.com/goodlabs-studio/kestrel-kafka/issues/352)) ([6923366](https://github.com/goodlabs-studio/kestrel-kafka/commit/6923366e553769f768d7e1da38ddad7a4904e9a2))
* execute bound partitions and default-profile discovery in the native executor ([#382](https://github.com/goodlabs-studio/kestrel-kafka/issues/382)) ([ef4f9cd](https://github.com/goodlabs-studio/kestrel-kafka/commit/ef4f9cde0eaa69b12d8e876b57368d6a7d54d4bb))
* execute bounded group join and sync recovery on the exact wire ([#407](https://github.com/goodlabs-studio/kestrel-kafka/issues/407)) ([720cb68](https://github.com/goodlabs-studio/kestrel-kafka/commit/720cb68c063e446b05d7bbfd32237da0b689d549)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338) [#375](https://github.com/goodlabs-studio/kestrel-kafka/issues/375)
* execute classic group members in the native executor ([#365](https://github.com/goodlabs-studio/kestrel-kafka/issues/365)) ([06a47ac](https://github.com/goodlabs-studio/kestrel-kafka/commit/06a47acf49257eadb363f56975d3c58fe7a9ed9d)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute consume-transform-produce group transactions ([#405](https://github.com/goodlabs-studio/kestrel-kafka/issues/405)) ([62ce1b9](https://github.com/goodlabs-studio/kestrel-kafka/commit/62ce1b90d1598fb2e5d66ca0a2395647e8aafb98))
* execute exact acknowledgment-mode Produce ([#385](https://github.com/goodlabs-studio/kestrel-kafka/issues/385)) ([0737a33](https://github.com/goodlabs-studio/kestrel-kafka/commit/0737a33b9164cd684ed5f76db2addbd1846f6b94)), closes [#375](https://github.com/goodlabs-studio/kestrel-kafka/issues/375) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute exact batched OffsetFetch on a bound coordinator connection ([#395](https://github.com/goodlabs-studio/kestrel-kafka/issues/395)) ([294e3bf](https://github.com/goodlabs-studio/kestrel-kafka/commit/294e3bf2306243d6042648ec8ad73731d12d894b)), closes [#377](https://github.com/goodlabs-studio/kestrel-kafka/issues/377) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute exact batched Produce, InitProducerId and routing setup ([#384](https://github.com/goodlabs-studio/kestrel-kafka/issues/384)) ([92b4233](https://github.com/goodlabs-studio/kestrel-kafka/commit/92b423340ed8b87d03e9c48043940510fba7d8d0)), closes [#375](https://github.com/goodlabs-studio/kestrel-kafka/issues/375) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute exact classic group requests in the native executor ([#366](https://github.com/goodlabs-studio/kestrel-kafka/issues/366)) ([88e035b](https://github.com/goodlabs-studio/kestrel-kafka/commit/88e035b4f54fc24bbb7893522cabf3f1564995a0)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute exact classic transaction requests in the native executor ([#367](https://github.com/goodlabs-studio/kestrel-kafka/issues/367)) ([6ec1b28](https://github.com/goodlabs-studio/kestrel-kafka/commit/6ec1b2897322343e2140f4f347c54e4d81ba77af)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute exact coordinator lookup, binding and coordinator-routed InitProducerId ([#394](https://github.com/goodlabs-studio/kestrel-kafka/issues/394)) ([a9d4186](https://github.com/goodlabs-studio/kestrel-kafka/commit/a9d4186dd9742c1d3de8c382b1a51523ec1d0e54)), closes [#377](https://github.com/goodlabs-studio/kestrel-kafka/issues/377) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute exact outstanding member requests in the native executor ([#391](https://github.com/goodlabs-studio/kestrel-kafka/issues/391)) ([b5f152d](https://github.com/goodlabs-studio/kestrel-kafka/commit/b5f152d12c984b4c9c754fba7ba520d470132e7a)), closes [#375](https://github.com/goodlabs-studio/kestrel-kafka/issues/375) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute exact share-coordinator lookup ([#406](https://github.com/goodlabs-studio/kestrel-kafka/issues/406)) ([91a74f3](https://github.com/goodlabs-studio/kestrel-kafka/commit/91a74f3edda7ff7b7c7c9e8f768904250251ddf6)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338) [#377](https://github.com/goodlabs-studio/kestrel-kafka/issues/377)
* execute exact-wire Metadata, Produce, Fetch and ListOffsets in the native executor ([#358](https://github.com/goodlabs-studio/kestrel-kafka/issues/358)) ([6341891](https://github.com/goodlabs-studio/kestrel-kafka/commit/6341891b4ef85890f0d655a146e216e7fb50158d))
* execute expected consumer errors on direct-assignment polls ([#383](https://github.com/goodlabs-studio/kestrel-kafka/issues/383)) ([a692a6b](https://github.com/goodlabs-studio/kestrel-kafka/commit/a692a6ba0be6abd01beba74e85d8d623b657233b)), closes [#374](https://github.com/goodlabs-studio/kestrel-kafka/issues/374) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute explicit commits and consumer-error checks for group members ([#371](https://github.com/goodlabs-studio/kestrel-kafka/issues/371)) ([59abaf6](https://github.com/goodlabs-studio/kestrel-kafka/commit/59abaf652164800f526f7d9ad30228e490d54939)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute leader-epoch capture and OffsetForLeaderEpoch lookups ([#393](https://github.com/goodlabs-studio/kestrel-kafka/issues/393)) ([2f9e298](https://github.com/goodlabs-studio/kestrel-kafka/commit/2f9e298e719e5b511dbd3f1fe5a6f766411959f1)), closes [#378](https://github.com/goodlabs-studio/kestrel-kafka/issues/378) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute native producer identity observation ([#404](https://github.com/goodlabs-studio/kestrel-kafka/issues/404)) ([72fbe29](https://github.com/goodlabs-studio/kestrel-kafka/commit/72fbe296bf802e0dd556bf23188a70f0267139ed)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338) [#376](https://github.com/goodlabs-studio/kestrel-kafka/issues/376)
* execute native topic administration in the native executor ([#364](https://github.com/goodlabs-studio/kestrel-kafka/issues/364)) ([b5dc2de](https://github.com/goodlabs-studio/kestrel-kafka/commit/b5dc2deb725619edecd9e7329e4a30bbf9670008)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute native transaction resolution, settlement and recovery ([#397](https://github.com/goodlabs-studio/kestrel-kafka/issues/397)) ([91d0012](https://github.com/goodlabs-studio/kestrel-kafka/commit/91d001264861302baf1036c50877ee774616458d)), closes [#376](https://github.com/goodlabs-studio/kestrel-kafka/issues/376) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute native transactional identity beside queued work ([#416](https://github.com/goodlabs-studio/kestrel-kafka/issues/416)) ([03ce933](https://github.com/goodlabs-studio/kestrel-kafka/commit/03ce933db5f338c84a70bba35683faea2bc2dc15))
* execute native transactions and producer readiness, with a generated coverage inventory ([#357](https://github.com/goodlabs-studio/kestrel-kafka/issues/357)) ([c67aee0](https://github.com/goodlabs-studio/kestrel-kafka/commit/c67aee0e46b71a7ee0500d50fd1a2068253cb831))
* execute outstanding raw Produce on a native producer actor ([#408](https://github.com/goodlabs-studio/kestrel-kafka/issues/408)) ([cea2689](https://github.com/goodlabs-studio/kestrel-kafka/commit/cea26890ad5289079c2bc454bb9a8d4e21907774)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338) [#375](https://github.com/goodlabs-studio/kestrel-kafka/issues/375)
* execute overlapping InitProducerId and stale-identity probes ([#398](https://github.com/goodlabs-studio/kestrel-kafka/issues/398)) ([357506a](https://github.com/goodlabs-studio/kestrel-kafka/commit/357506ad0b5b827483d20313c87fc03a737e345d)), closes [#376](https://github.com/goodlabs-studio/kestrel-kafka/issues/376) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute paired exact-version protocol probes with an unknown body tag ([#428](https://github.com/goodlabs-studio/kestrel-kafka/issues/428)) ([20fc63c](https://github.com/goodlabs-studio/kestrel-kafka/commit/20fc63c0994ad53c5fe7f5fd7c69a1357609b72a))
* execute pending transactional offsets and RequireStable OffsetFetch ([#396](https://github.com/goodlabs-studio/kestrel-kafka/issues/396)) ([2d27974](https://github.com/goodlabs-studio/kestrel-kafka/commit/2d27974a397ef8a13f817952409de0ffa30a5559)), closes [#376](https://github.com/goodlabs-studio/kestrel-kafka/issues/376) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute pipelined Metadata on one retained connection ([#392](https://github.com/goodlabs-studio/kestrel-kafka/issues/392)) ([29b7e61](https://github.com/goodlabs-studio/kestrel-kafka/commit/29b7e6160ce320fbb34bc91b30b29b08805d2bdd)), closes [#375](https://github.com/goodlabs-studio/kestrel-kafka/issues/375) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute ProduceAttempt retry windows in the native executor ([#381](https://github.com/goodlabs-studio/kestrel-kafka/issues/381)) ([604a630](https://github.com/goodlabs-studio/kestrel-kafka/commit/604a630f81875db4a58361669eba804faf366d4e)), closes [#373](https://github.com/goodlabs-studio/kestrel-kafka/issues/373) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute ReadTopics in the native executor ([#388](https://github.com/goodlabs-studio/kestrel-kafka/issues/388)) ([03fca41](https://github.com/goodlabs-studio/kestrel-kafka/commit/03fca411239649db4307db757208ad8f9bb0fb6c)), closes [#378](https://github.com/goodlabs-studio/kestrel-kafka/issues/378) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* execute static group membership with the client's own settings ([#417](https://github.com/goodlabs-studio/kestrel-kafka/issues/417)) ([0cba9a0](https://github.com/goodlabs-studio/kestrel-kafka/commit/0cba9a0593c21eb2ad8d14abce9b65438830ec9e)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338) [#361](https://github.com/goodlabs-studio/kestrel-kafka/issues/361)
* export group-member, refused-commit, Metadata and admin receipts from the host ([#370](https://github.com/goodlabs-studio/kestrel-kafka/issues/370)) ([b3fcba5](https://github.com/goodlabs-studio/kestrel-kafka/commit/b3fcba5885bea4ab3a628df0b7ebe6d0ebb98010)), closes [#368](https://github.com/goodlabs-studio/kestrel-kafka/issues/368) [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* managed execution providers, host serving and an exact-wire plan ([#353](https://github.com/goodlabs-studio/kestrel-kafka/issues/353)) ([bb2dbb0](https://github.com/goodlabs-studio/kestrel-kafka/commit/bb2dbb083b46eb1412a61b42ce69fbe202b11e9a))
* replace two slow catalogue recipes with faster revisions and qualify exact revisions ([#499](https://github.com/goodlabs-studio/kestrel-kafka/issues/499)) ([bdfa42b](https://github.com/goodlabs-studio/kestrel-kafka/commit/bdfa42b3b7297f7529ed3ac267c6001fc3b7dadb))


### Bug Fixes

* enforce action-wide deadlines on nested requests ([#414](https://github.com/goodlabs-studio/kestrel-kafka/issues/414)) ([7b5c8a3](https://github.com/goodlabs-studio/kestrel-kafka/commit/7b5c8a3279f9297c6b2ea9dd19df4960c0bf8c86)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338)
* hold deferred native initialization to its budget at every step ([#429](https://github.com/goodlabs-studio/kestrel-kafka/issues/429)) ([9bb9637](https://github.com/goodlabs-studio/kestrel-kafka/commit/9bb96378360ea4433c23d193c5d98240f8977a88))
* place state frontiers after observed events and harden operation ownership ([#399](https://github.com/goodlabs-studio/kestrel-kafka/issues/399)) ([731826a](https://github.com/goodlabs-studio/kestrel-kafka/commit/731826ad6fef2ee61cab34382477943232d44d1f))
* record responses before the request or action that follows them ([#424](https://github.com/goodlabs-studio/kestrel-kafka/issues/424)) ([bfa0eb1](https://github.com/goodlabs-studio/kestrel-kafka/commit/bfa0eb15a1872133b0b847063b7a3d497391dc4d))
* record responses before the request or action that follows them ([#425](https://github.com/goodlabs-studio/kestrel-kafka/issues/425)) ([f3425cf](https://github.com/goodlabs-studio/kestrel-kafka/commit/f3425cf587ad4edad6d48fcb8e8b99511171fade))
* refuse transaction-version-2 plans on the pinned Java client ([#390](https://github.com/goodlabs-studio/kestrel-kafka/issues/390)) ([1d6ad57](https://github.com/goodlabs-studio/kestrel-kafka/commit/1d6ad57cf6388c9a527727481e869ab7188452ea))
* release a run event stream's slot before the client sees it end ([#484](https://github.com/goodlabs-studio/kestrel-kafka/issues/484)) ([2d9fab5](https://github.com/goodlabs-studio/kestrel-kafka/commit/2d9fab5c515c216ec77bd20646d99e9924a8c8a9)), closes [#483](https://github.com/goodlabs-studio/kestrel-kafka/issues/483)
* scope kfake qualification restrictions to the kfake target ([#413](https://github.com/goodlabs-studio/kestrel-kafka/issues/413)) ([f5f8624](https://github.com/goodlabs-studio/kestrel-kafka/commit/f5f86242775eb9f129225aba597544ebcf78df2c)), closes [#338](https://github.com/goodlabs-studio/kestrel-kafka/issues/338) [#410](https://github.com/goodlabs-studio/kestrel-kafka/issues/410)
* scope the manual-group restriction and state only what was measured ([#431](https://github.com/goodlabs-studio/kestrel-kafka/issues/431)) ([d8051ef](https://github.com/goodlabs-studio/kestrel-kafka/commit/d8051ef2df7b8631b232a33cb8d5ed84731f34c3))
* ship third-party licence notices with binary and source distributions ([#464](https://github.com/goodlabs-studio/kestrel-kafka/issues/464)) ([4387f8e](https://github.com/goodlabs-studio/kestrel-kafka/commit/4387f8ecad342e20f7bb16773cc711a6c2063025)), closes [#463](https://github.com/goodlabs-studio/kestrel-kafka/issues/463)

## [0.1.0-alpha.5](https://github.com/goodlabs-studio/kestrel-kafka/compare/v0.1.0-alpha.4...v0.1.0-alpha.5) (2026-12-07)


### Bug Fixes

* allow DescribeCluster in the missing-topic quiet-window allowlist ([#328](https://github.com/goodlabs-studio/kestrel-kafka/issues/328)) ([188788d](https://github.com/goodlabs-studio/kestrel-kafka/commit/188788daf2e1703ae0de39f8bd55b2ca6f587cc8)), closes [#327](https://github.com/goodlabs-studio/kestrel-kafka/issues/327)
* serialize observation subscription operations and reentry ([#324](https://github.com/goodlabs-studio/kestrel-kafka/issues/324)) ([dd2cbf5](https://github.com/goodlabs-studio/kestrel-kafka/commit/dd2cbf5640368581ead7fc3337a8a162e8514ea7)), closes [#203](https://github.com/goodlabs-studio/kestrel-kafka/issues/203)

## [0.1.0-alpha.4](https://github.com/goodlabs-studio/kestrel-kafka/compare/v0.1.0-alpha.3...v0.1.0-alpha.4) (2026-12-07)


### Features

* add portable baseline catalogue scenarios (workload v3, retry-identity v2) ([#321](https://github.com/goodlabs-studio/kestrel-kafka/issues/321)) ([41ac368](https://github.com/goodlabs-studio/kestrel-kafka/commit/41ac3686c7bb9026a3f63a9659c6b3f452c142ef))

## [0.1.0-alpha.3](https://github.com/goodlabs-studio/kestrel-kafka/compare/v0.1.0-alpha.2...v0.1.0-alpha.3) (2026-12-01)


### Features

* add portable scenario catalogue, authoritative evidence and language-neutral workload execution ([#317](https://github.com/goodlabs-studio/kestrel-kafka/issues/317)) ([131ed8f](https://github.com/goodlabs-studio/kestrel-kafka/commit/131ed8f8cbdf283feffba25f906847cfc3503ebb))
* stabilize deterministic execution, evidence integrity and resource lifecycle ([#314](https://github.com/goodlabs-studio/kestrel-kafka/issues/314)) ([449b44d](https://github.com/goodlabs-studio/kestrel-kafka/commit/449b44d6c99f0ac60e5628590ea4385530a2be79))

## [0.1.0-alpha.2](https://github.com/goodlabs-studio/kestrel-kafka/compare/v0.1.0-alpha.1...v0.1.0-alpha.2) (2026-11-30)


### Features

* a Go harness reaches the real Kafka backend; artifacts and docs ([c0cae66](https://github.com/goodlabs-studio/kestrel-kafka/commit/c0cae6697693dfa60703a88df314e16dd4c6f44d)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)
* a side records what its workload observed; fatal errors still propagate ([2788a72](https://github.com/goodlabs-studio/kestrel-kafka/commit/2788a72527e01693c1dcb6155b7d60a6f52b912c))
* conclude observation waits at controlled logical deadlines in the bites matrix ([277456c](https://github.com/goodlabs-studio/kestrel-kafka/commit/277456c5c0fd1db46a867a744007583930f5882e)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303)
* Kafka-protocol interposer for the real Kafka backend ([b765860](https://github.com/goodlabs-studio/kestrel-kafka/commit/b76586057c2399ca600e81677fc0d0e54f6e8d09)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)
* publish the real Kafka backend and its managed provisioner as artifacts ([c57c315](https://github.com/goodlabs-studio/kestrel-kafka/commit/c57c31524d41dd987ebef4928df3805c093fb4ac)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)
* real Apache Kafka backend behind the backend SPI ([0b28052](https://github.com/goodlabs-studio/kestrel-kafka/commit/0b28052f05ac84404b76c41b9cc2c68cbdeafe66)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)
* real Kafka backend and independently verified fault conformance ([0e4df5a](https://github.com/goodlabs-studio/kestrel-kafka/commit/0e4df5a14ae98129ce5da732f94b2722519affc7))
* resolve compatibility, before-apply disconnect on real Kafka, interposer over kfake ([56a870c](https://github.com/goodlabs-studio/kestrel-kafka/commit/56a870c3d9c674fe7a035abb042134f30b1785d0)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)
* select administrative topic requests by topic (fault.match.api-19/20/37.topic) ([bcd1209](https://github.com/goodlabs-studio/kestrel-kafka/commit/bcd12094549aaca2c03e54bf6ad56d7523248e38))
* the witness address is returned by the remote API (C218) ([9465bc5](https://github.com/goodlabs-studio/kestrel-kafka/commit/9465bc5999c62c94138482617cd504b120353346)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)
* verified cells and per-variant roll-up for the fidelity catalogue ([717ce43](https://github.com/goodlabs-studio/kestrel-kafka/commit/717ce43d01ecb5594eee2ab66b1db9d8dfae8b71)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)


### Bug Fixes

* a diagnostic remote run (repeat count, json stream) is never recorded or cached as the suite's result ([b380c09](https://github.com/goodlabs-studio/kestrel-kafka/commit/b380c0999017e52f44a20f90c4f630476d5b7a85)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303)
* address review findings on fault selection, lost-ack evidence and cleanup ([5940b39](https://github.com/goodlabs-studio/kestrel-kafka/commit/5940b395ad2267143f9b234a4a262f55c72cf1c9)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)
* bound the parallelism of the pinned remote suite, which shares its machine with the rest of verifyDistribution ([bb26ee8](https://github.com/goodlabs-studio/kestrel-kafka/commit/bb26ee85e3392bfef01b1f929e5a02c967993c54)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303)
* close the remaining gaps of the logical-deadline driver and the accounting, as a bounded execution model ([a789b7e](https://github.com/goodlabs-studio/kestrel-kafka/commit/a789b7e15a49177fb2d01f89112d26a25372c15f)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303) [#306](https://github.com/goodlabs-studio/kestrel-kafka/issues/306)
* end a failed real-Kafka startup at its bound, not a minute after it ([3cc932e](https://github.com/goodlabs-studio/kestrel-kafka/commit/3cc932ec27ef06d8b244622842a4a5a3c99641ad)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303)
* enforce the execution model of the logical-deadline driver where it was weaker than documented ([aba514f](https://github.com/goodlabs-studio/kestrel-kafka/commit/aba514f75520ee65ae4388709d190eac584db677)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303)
* establish quiescence of the logical-deadline driver from the waits, not from thread states ([c6b21c5](https://github.com/goodlabs-studio/kestrel-kafka/commit/c6b21c554689da1574cefbc1bb33526b119e75f8)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303) [#306](https://github.com/goodlabs-studio/kestrel-kafka/issues/306)
* give the interposer an explicit lifecycle so nothing escapes shutdown ([88cff60](https://github.com/goodlabs-studio/kestrel-kafka/commit/88cff6053ab85cf942d1feb32fb574a7c6e6ff2c)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)
* harden the test infrastructure after review ([8058ef1](https://github.com/goodlabs-studio/kestrel-kafka/commit/8058ef1ac873a25955bc49a42431cece033f96a1)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303)
* key the kfake-backend test task on the content of its sidecar and scenario, not on their path ([76ad7e3](https://github.com/goodlabs-studio/kestrel-kafka/commit/76ad7e325179d72e1e9576d5f3413280ed02cc65)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303)
* model the execution inputs of the remote suite, make the incrementality acceptance fail closed, complete the generator inputs ([9818f2f](https://github.com/goodlabs-studio/kestrel-kafka/commit/9818f2f4225c4ceb461fc77878ab215355640714)), closes [#303](https://github.com/goodlabs-studio/kestrel-kafka/issues/303)
* refuse a self-forwarding upstream, keep the end of a hold on close, keep the original startup error ([5a05a47](https://github.com/goodlabs-studio/kestrel-kafka/commit/5a05a4722fc8e67d74f05b188a3e9e4ab08a5540)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)
* witness isolation covers wildcard listeners, shutdown stops the acceptor first, no retry after a failed release ([53a2ed8](https://github.com/goodlabs-studio/kestrel-kafka/commit/53a2ed88e526c1e4ed2ef9e62315c2d901d22013)), closes [#299](https://github.com/goodlabs-studio/kestrel-kafka/issues/299)


### Performance Improvements

* cut full verification from 469 s to 127 s and make its cost scale with the change ([79397b3](https://github.com/goodlabs-studio/kestrel-kafka/commit/79397b3f8b5d4b7677927e2bd305513577d15d27))

## 0.1.0-alpha.1 (2026-11-29)


### Features

* release through Release Please and GitHub Releases only ([266008b](https://github.com/goodlabs-studio/kestrel-kafka/commit/266008bc1ec9c3c7721b967e2a8ab395477abf2d))
* release through Release Please and GitHub Releases only ([fb0a881](https://github.com/goodlabs-studio/kestrel-kafka/commit/fb0a8810b2681f6474731bade234665873ed78fe)), closes [#268](https://github.com/goodlabs-studio/kestrel-kafka/issues/268)


### Bug Fixes

* advertise InitProducerId errors on their protocol contract, not on a Java client outcome ([9f7e0e0](https://github.com/goodlabs-studio/kestrel-kafka/commit/9f7e0e02016c8b8551962b0e850fe9c5462f9294))
* advertise InitProducerId errors on their protocol contract, not on a Java client outcome ([dfea9ad](https://github.com/goodlabs-studio/kestrel-kafka/commit/dfea9ad9e14f494b37a561baeb8fe032a13f73c7)), closes [#282](https://github.com/goodlabs-studio/kestrel-kafka/issues/282)
* close the release lifecycle gaps found in review ([854384d](https://github.com/goodlabs-studio/kestrel-kafka/commit/854384d3bf6cc4c5c4e257107e070c54454de465)), closes [#268](https://github.com/goodlabs-studio/kestrel-kafka/issues/268)
* enforce single-advancer virtual time, full-event window equality and notification-based stream backpressure ([00468b6](https://github.com/goodlabs-studio/kestrel-kafka/commit/00468b67f94b59e201b67cceaddd741026677350)), closes [#295](https://github.com/goodlabs-studio/kestrel-kafka/issues/295)
* keep shebangs, encoding lines and other notices when applying headers ([d2fef16](https://github.com/goodlabs-studio/kestrel-kafka/commit/d2fef1602c4cc414fd5021ad6893a9c8c306cdc1)), closes [#293](https://github.com/goodlabs-studio/kestrel-kafka/issues/293)
* make the deterministic-testing foundation trustworthy after review ([7b05cfa](https://github.com/goodlabs-studio/kestrel-kafka/commit/7b05cfa7615c3cb25c69c0daa01153f8abeb3a16)), closes [#295](https://github.com/goodlabs-studio/kestrel-kafka/issues/295)
* make the raw error code contract the verifier of every InitProducerId error cell ([f81211e](https://github.com/goodlabs-studio/kestrel-kafka/commit/f81211e95f06e11c140a6b525fa276b73281ce4e)), closes [#282](https://github.com/goodlabs-studio/kestrel-kafka/issues/282)
* refuse a license block that is not at the top; share the Python encoding pattern ([af8afbb](https://github.com/goodlabs-studio/kestrel-kafka/commit/af8afbba6775ba58bd133bef11f5a61f87e8d09e)), closes [#293](https://github.com/goodlabs-studio/kestrel-kafka/issues/293)
* refuse a Python file whose encoding declaration a header would displace ([42bc91a](https://github.com/goodlabs-studio/kestrel-kafka/commit/42bc91aaca740662207aff5d30dde40799593a58)), closes [#293](https://github.com/goodlabs-studio/kestrel-kafka/issues/293)
* separate partial replay windows from causally complete traces ([b90b459](https://github.com/goodlabs-studio/kestrel-kafka/commit/b90b459a14f4ad18534759242332a03d993f0d0e)), closes [#295](https://github.com/goodlabs-studio/kestrel-kafka/issues/295)
* stop advertising InitProducerId error 53, whose client effect depends on thread timing ([1abcadd](https://github.com/goodlabs-studio/kestrel-kafka/commit/1abcadd975550a126bf4909afedb9ae0606fa373)), closes [#282](https://github.com/goodlabs-studio/kestrel-kafka/issues/282)
* stop the observe test helper treating a Send EOF as a failure ([6d09987](https://github.com/goodlabs-studio/kestrel-kafka/commit/6d0998785c6d4d6dfb7d50bd49342cff5b8c5dc5))
* stop the observe test helper treating a Send EOF as a failure ([076b1c1](https://github.com/goodlabs-studio/kestrel-kafka/commit/076b1c154a276552f0fdaab9e879172f1124bbda)), closes [#291](https://github.com/goodlabs-studio/kestrel-kafka/issues/291) [#286](https://github.com/goodlabs-studio/kestrel-kafka/issues/286)
* verify every InitProducerId error cell on its protocol contract and tighten the client recovery evidence ([84b23d2](https://github.com/goodlabs-studio/kestrel-kafka/commit/84b23d2f10cc48326885a4614e642bce02469628))

## Changelog
