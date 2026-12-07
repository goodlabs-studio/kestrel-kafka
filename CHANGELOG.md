# Changelog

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
