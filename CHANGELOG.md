# Changelog

## [0.4.6](https://github.com/cccteam/db-initiator/compare/v0.4.5...v0.4.6) (2026-12-14)


### Code Upgrade

* go =&gt; 1.27.5 ([#220](https://github.com/cccteam/db-initiator/issues/220)) ([7f9dcda](https://github.com/cccteam/db-initiator/commit/7f9dcda987533e727c9cbed675627e3e92afdbb8))

## [0.4.5](https://github.com/cccteam/db-initiator/compare/v0.4.4...v0.4.5) (2026-11-13)


### Bug Fixes

* **deps:** resolve security scan findings ([#213](https://github.com/cccteam/db-initiator/issues/213)) ([6fbd42e](https://github.com/cccteam/db-initiator/commit/6fbd42ec0864efbb3a716d01054eecd176f9aa6f))


### Code Upgrade

* **deps:** bump the github-actions group across 1 directory with 4 updates ([#216](https://github.com/cccteam/db-initiator/issues/216)) ([d8b3d01](https://github.com/cccteam/db-initiator/commit/d8b3d01ab9c34874c15f755bdcf8406b7de86260))
* **deps:** bump the go-dependencies group across 1 directory with 9 updates ([#215](https://github.com/cccteam/db-initiator/issues/215)) ([5031213](https://github.com/cccteam/db-initiator/commit/5031213b70f57aedb263b0c0c3b666622f28a420))

## [0.4.4](https://github.com/cccteam/db-initiator/compare/v0.4.3...v0.4.4) (2026-10-23)


### Code Upgrade

* **deps:** Go 1.27.3; crypto/x509 GO-2026-6809 fixed ([#206](https://github.com/cccteam/db-initiator/issues/206)) ([1da7f2d](https://github.com/cccteam/db-initiator/commit/1da7f2dcb212eea76f83a61a9b1c097cd94ed7ec))

## [0.4.3](https://github.com/cccteam/db-initiator/compare/v0.4.2...v0.4.3) (2026-10-09)


### Bug Fixes

* PostgresConnStr percent-encodes the user, the password and the database name, which pgx v5.11.0's parser requires ([#202](https://github.com/cccteam/db-initiator/issues/202)) ([1b56bc6](https://github.com/cccteam/db-initiator/commit/1b56bc6f3cc6838423bb47625e1b0289ad7eae9f))


### Code Upgrade

* **deps:** bump the go-dependencies group across 1 directory with 6 updates ([#196](https://github.com/cccteam/db-initiator/issues/196)) ([b3ed0f7](https://github.com/cccteam/db-initiator/commit/b3ed0f7fb353a1e64761e4890c8ce0aaa82b57cc))
* **deps:** Go 1.26.9 and golang.org/x/net v0.60.0; net/http GO-2026-6612, GO-2026-6613 and GO-2026-6617 fixed ([#201](https://github.com/cccteam/db-initiator/issues/201)) ([bafd572](https://github.com/cccteam/db-initiator/commit/bafd57277ea91798be77806e7f59772d462a534f))
* **deps:** the security scan runs golang-security-scan v8.2.1 and names its Grype switch ([#183](https://github.com/cccteam/db-initiator/issues/183)) ([86e4375](https://github.com/cccteam/db-initiator/commit/86e43759bc7c10acf40c3a4002cabd7f9c8e8dac))

## [0.4.2](https://github.com/cccteam/db-initiator/compare/v0.4.1...v0.4.2) (2026-10-06)


### Features

* PostgreSQL has the migration support Spanner has, backup and restore aside: PostgresMigrator keeps a data migrations table, data_migrations beside schema_migrations, so MigrateUpData, DataVersion and ForceData work instead of refusing, WithSchemaMigrationsTable and WithDataMigrationsTable name the tables as on Spanner, MigrateDropSchema drops everything the migrations created so they apply again from the start (the views, materialized views, tables, sequences, routines and types of every schema but PostgreSQL's own, in one transaction, skipping what an installed extension owns and leaving the schemas themselves in place, so a migration that creates one says IF NOT EXISTS), PostgresDatabase.DropDatabase drops a test database as SpannerDB's does, closing its pool and terminating the sessions left on the database, a connection error names the database rather than a connection string carrying the password, the examples cover the Postgres container and data migrations, and the README's PostgreSQL limitations go away; verified by TestNewPostgresMigrator, TestPostgresMigrator_MethodChaining, MigrateUpSchema, MigrateUpData, TableNames, MigrateDropSchema (views, materialized views, foreign keys, an enum, a domain, a composite type, a trigger function, a procedure, a sequence, a partitioned table and a second schema dropped, the btree_gist extension and the schemas kept, the migrations applied again), VersionAndForce and Lifecycle with the data table, TestPostgresDatabase_DropDatabase, the full suite against the Postgres and Spanner containers, build and vet, and lint at zero issues ([#197](https://github.com/cccteam/db-initiator/issues/197)) ([908ca8d](https://github.com/cccteam/db-initiator/commit/908ca8dbe57f719cb5c23e93c98410e4609dedbf))

## [0.4.1](https://github.com/cccteam/db-initiator/compare/v0.4.0...v0.4.1) (2026-10-05)


### Features

* NewFirestoreContainer starts the Firestore emulator for a test suite the way NewSpannerContainer starts the Spanner emulator, from the Cloud SDK emulators image of the SDK version it is given (gcr.io/google.com/cloudsdktool/google-cloud-cli:&lt;version&gt;-emulators running gcloud emulators firestore start), waiting until the emulator's root URL answers and returning a FirestoreContainer whose Host() is the host and port FIRESTORE_EMULATOR_HOST takes, with Terminate and Close as the Spanner container has them, and the option WithFirestoreRules(path) copies a security rules file into the container and starts the emulator with it, refusing a missing file before any container starts, so an application's suites that open the live service start the emulator without container code or a testcontainers dependency of their own; the README documents both starters under Emulators in tests; verified by TestNewFirestoreContainer (the emulator with and without the rules file, each writing and reading a document through cloud.google.com/go/firestore with FIRESTORE_EMULATOR_HOST set to Host() and reading anonymously over REST, which the rules file answers forbidden and the bare emulator not found, a missing rules file and a canceled context refused), build and vet, the full suite under the race detector, and lint at zero issues ([#194](https://github.com/cccteam/db-initiator/issues/194)) ([093365d](https://github.com/cccteam/db-initiator/commit/093365ddd6178948c1850232ba2ea649ce07fa8d))

## [0.4.0](https://github.com/cccteam/db-initiator/compare/v0.3.16...v0.4.0) (2026-10-02)


### ⚠ BREAKING CHANGES

* golang-migrate is no longer a dependency, so every consumer deletes the `replace github.com/golang-migrate/migrate/v4 => github.com/jtwatson/migrate/v4` line from its go.mod and every `migrate.ErrNoChange` check (a database with nothing to apply is a nil result), and `Migrator` gains `SchemaVersion`, `DataVersion`, `ForceSchema` and `ForceData`. The README's "Upgrading from 0.3" section says how.

### Features

* a runner of the library's own replaces golang-migrate, and a Spanner file that fails part-way resumes from its failed statement ([5e817c3](https://github.com/cccteam/db-initiator/commit/5e817c3d75e9b8d1c9930102d438a70f719d5d41))

## [0.3.16](https://github.com/cccteam/db-initiator/compare/v0.3.15...v0.3.16) (2026-09-09)


### Bug Fixes

* retry DeadlineExceeded when polling schema migration operations ([#187](https://github.com/cccteam/db-initiator/issues/187)) ([9e76b35](https://github.com/cccteam/db-initiator/commit/9e76b35928702e2cfc70455d1122ae48c60b852c))

## [0.3.15](https://github.com/cccteam/db-initiator/compare/v0.3.14...v0.3.15) (2026-09-09)


### Code Upgrade

* go deps ([#184](https://github.com/cccteam/db-initiator/issues/184)) ([e94f9f2](https://github.com/cccteam/db-initiator/commit/e94f9f29989cc155f27ee759f49708cb131fbaaa))

## [0.3.14](https://github.com/cccteam/db-initiator/compare/v0.3.13...v0.3.14) (2026-08-19)


### Bug Fixes

* **backup:** remove drop database logic and enhance backup retrieval ([#170](https://github.com/cccteam/db-initiator/issues/170)) ([7f7732c](https://github.com/cccteam/db-initiator/commit/7f7732c6e9723560d5fbffb362ac892c76c238ab))


### Code Upgrade

* go =&gt; 1.26.6 ([#179](https://github.com/cccteam/db-initiator/issues/179)) ([7a839c2](https://github.com/cccteam/db-initiator/commit/7a839c2a3320165b92a99864c8e4ea22f2ff6441))

## [0.3.13](https://github.com/cccteam/db-initiator/compare/v0.3.12...v0.3.13) (2026-07-23)


### Code Upgrade

* go deps ([#172](https://github.com/cccteam/db-initiator/issues/172)) ([fd1c589](https://github.com/cccteam/db-initiator/commit/fd1c5894db2e3a3508baa3f96c94b0db9ee3ecac))
* go deps ([#176](https://github.com/cccteam/db-initiator/issues/176)) ([2a999e1](https://github.com/cccteam/db-initiator/commit/2a999e1de985ee125ab3f4b82ace826e6e88b9df))

## [0.3.12](https://github.com/cccteam/db-initiator/compare/v0.3.11...v0.3.12) (2026-07-09)


### Code Upgrade

* go 1.26.4 =&gt; 1.26.5 ([#169](https://github.com/cccteam/db-initiator/issues/169)) ([a3c094d](https://github.com/cccteam/db-initiator/commit/a3c094dd5a82f64461b31b17dc3a95c82e83ac03))
* go deps ([#166](https://github.com/cccteam/db-initiator/issues/166)) ([63b095e](https://github.com/cccteam/db-initiator/commit/63b095e20db7620a4861dbe4f525aa9c30e78739))

## [0.3.11](https://github.com/cccteam/db-initiator/compare/v0.3.10...v0.3.11) (2026-07-01)


### Features

* **spanner:** add backup and restore functionality ([#162](https://github.com/cccteam/db-initiator/issues/162)) ([88cdb02](https://github.com/cccteam/db-initiator/commit/88cdb0226854583d37b1b064dbb742edd55485cb))

## [0.3.10](https://github.com/cccteam/db-initiator/compare/v0.3.9...v0.3.10) (2026-06-05)


### Code Upgrade

* go 1.26.3 =&gt; 1.26.4 ([#159](https://github.com/cccteam/db-initiator/issues/159)) ([d1f30ad](https://github.com/cccteam/db-initiator/commit/d1f30ad53d73f4a881245264ff556a40a2e3e431))

## [0.3.9](https://github.com/cccteam/db-initiator/compare/v0.3.8...v0.3.9) (2026-06-04)


### Bug Fixes

* SSLMode was defaulted to disable ([#156](https://github.com/cccteam/db-initiator/issues/156)) ([e6278c9](https://github.com/cccteam/db-initiator/commit/e6278c9240cc1abd1227d2aac0d425894425f208))

## [0.3.8](https://github.com/cccteam/db-initiator/compare/v0.3.7...v0.3.8) (2026-05-27)


### Code Upgrade

* dependencies ([#152](https://github.com/cccteam/db-initiator/issues/152)) ([a9dc69b](https://github.com/cccteam/db-initiator/commit/a9dc69bf651d50822079639efe30280018e64646))

## [0.3.7](https://github.com/cccteam/db-initiator/compare/v0.3.6...v0.3.7) (2026-05-11)


### Code Upgrade

* go 1.26.2 =&gt; 1.26.3 ([#147](https://github.com/cccteam/db-initiator/issues/147)) ([97d7982](https://github.com/cccteam/db-initiator/commit/97d798208233bae28893359ebfd1995f638c32e7))

## [0.3.6](https://github.com/cccteam/db-initiator/compare/v0.3.5...v0.3.6) (2026-04-13)


### Code Upgrade

* go 1.26.1 =&gt; 1.26.2 ([#142](https://github.com/cccteam/db-initiator/issues/142)) ([200b913](https://github.com/cccteam/db-initiator/commit/200b9139759938e76e21f2d763feb86ce33e8517))

## [0.3.5](https://github.com/cccteam/db-initiator/compare/v0.3.4...v0.3.5) (2026-04-09)


### Bug Fixes

* address active Trivy incident ([#136](https://github.com/cccteam/db-initiator/issues/136)) ([b0f390b](https://github.com/cccteam/db-initiator/commit/b0f390b8728da24b39580b5924e66f467dad9ad3))
* Fix breaking changes from testcontainers package ([#141](https://github.com/cccteam/db-initiator/issues/141)) ([dffaed7](https://github.com/cccteam/db-initiator/commit/dffaed7abf7262b855fc65bda0d8e554fdff20eb))


### Code Upgrade

* Upgrade Go dependencies ([#141](https://github.com/cccteam/db-initiator/issues/141)) ([dffaed7](https://github.com/cccteam/db-initiator/commit/dffaed7abf7262b855fc65bda0d8e554fdff20eb))

## [0.3.4](https://github.com/cccteam/db-initiator/compare/v0.3.3...v0.3.4) (2026-03-16)


### Code Upgrade

* Go 1.25.7 =&gt; 1.26.1 ([#131](https://github.com/cccteam/db-initiator/issues/131)) ([84eaee7](https://github.com/cccteam/db-initiator/commit/84eaee7100b3298ab80405a38f5e5e24f651fdc3))

## [0.3.3](https://github.com/cccteam/db-initiator/compare/v0.3.2...v0.3.3) (2026-02-23)


### Code Upgrade

* Upgrade OpenTelemetry Go SDK pkg to address GO-2026-4394 ([#125](https://github.com/cccteam/db-initiator/issues/125)) ([503ba6a](https://github.com/cccteam/db-initiator/commit/503ba6a7bf1b02b785ae2fae111a60b44ff3f5a5))

## [0.3.2](https://github.com/cccteam/db-initiator/compare/v0.3.1...v0.3.2) (2026-02-09)


### Code Upgrade

* go 1.25.6 =&gt; go 1.25.7 ([#122](https://github.com/cccteam/db-initiator/issues/122)) ([641ee5f](https://github.com/cccteam/db-initiator/commit/641ee5fb0ba159149180fc007964debf58a73c85))

## [0.3.1](https://github.com/cccteam/db-initiator/compare/v0.3.0...v0.3.1) (2026-01-30)


### Code Upgrade

* go 1.25.5 =&gt; 1.25.6 ([#118](https://github.com/cccteam/db-initiator/issues/118)) ([58544e8](https://github.com/cccteam/db-initiator/commit/58544e80c357d5e75b0e70114582cec7274b9091))

## [0.3.0](https://github.com/cccteam/db-initiator/compare/v0.2.17...v0.3.0) (2026-01-28)


### ⚠ BREAKING CHANGES

* Changes to interfaces for consistency

### Features

* Enhance migrations ([#115](https://github.com/cccteam/db-initiator/issues/115)) ([c231352](https://github.com/cccteam/db-initiator/commit/c2313527c5e09e465486b1a9976c0bdd653ea7b6))
* Enhance Migrator for spanner to enable dropping and data migrations ([c231352](https://github.com/cccteam/db-initiator/commit/c2313527c5e09e465486b1a9976c0bdd653ea7b6))


### Documentation

* add more descriptive readme ([c231352](https://github.com/cccteam/db-initiator/commit/c2313527c5e09e465486b1a9976c0bdd653ea7b6))


### Code Refactoring

* Changes to interfaces for consistency ([c231352](https://github.com/cccteam/db-initiator/commit/c2313527c5e09e465486b1a9976c0bdd653ea7b6))

## [0.2.17](https://github.com/cccteam/db-initiator/compare/v0.2.16...v0.2.17) (2025-12-03)


### Code Upgrade

* go 1.25.3 =&gt; 1.25.5 ([#111](https://github.com/cccteam/db-initiator/issues/111)) ([d0a3288](https://github.com/cccteam/db-initiator/commit/d0a32883a7d34249344c7d3372cdccd0f59e8b3b))

## [0.2.16](https://github.com/cccteam/db-initiator/compare/v0.2.15...v0.2.16) (2025-12-03)


### Code Upgrade

* crypto v0.43.0 =&gt; v0.45.0 ([#108](https://github.com/cccteam/db-initiator/issues/108)) ([3d171f7](https://github.com/cccteam/db-initiator/commit/3d171f7ef6278d856ed4130adf1573de39970652))

## [0.2.15](https://github.com/cccteam/db-initiator/compare/v0.2.14...v0.2.15) (2025-11-27)


### Bug Fixes

* Disable logging for PostgreSQL test migrations as it is too noisy ([#103](https://github.com/cccteam/db-initiator/issues/103)) ([369173b](https://github.com/cccteam/db-initiator/commit/369173bfae60e21d39a43678b36d5786d3a15ef3))
* Fix release please ([#105](https://github.com/cccteam/db-initiator/issues/105)) ([9e70f62](https://github.com/cccteam/db-initiator/commit/9e70f62c8f6a4bf101cdf7474933b62b43993f4e))

## [0.2.14](https://github.com/cccteam/db-initiator/compare/v0.2.13...v0.2.14) (2025-11-14)


### Bug Fixes

* Close client when calling close on SpannerMigrationService ([#100](https://github.com/cccteam/db-initiator/issues/100)) ([fc92ebd](https://github.com/cccteam/db-initiator/commit/fc92ebd917d130c1a2393716f1c397f6dbb4346a))


### Code Cleanup

* Enable metrics for SpannerMigrationService ([#100](https://github.com/cccteam/db-initiator/issues/100)) ([fc92ebd](https://github.com/cccteam/db-initiator/commit/fc92ebd917d130c1a2393716f1c397f6dbb4346a))

## [0.2.13](https://github.com/cccteam/db-initiator/compare/v0.2.12...v0.2.13) (2025-11-03)


### Bug Fixes

* Revert "upgrade: replace docker v28.3.3+incompatible =&gt; moby v28.3.3+incompatible ([#87](https://github.com/cccteam/db-initiator/issues/87))" ([#92](https://github.com/cccteam/db-initiator/issues/92)) ([e33c3e2](https://github.com/cccteam/db-initiator/commit/e33c3e2e36fa9579eb2a18e24704f79a31a9a8ba))


### Code Upgrade

* go 1.25.3 and deps ([#98](https://github.com/cccteam/db-initiator/issues/98)) ([adf0609](https://github.com/cccteam/db-initiator/commit/adf0609afb4a03b3c453116dd01ef47d262abee8))

## [0.2.12](https://github.com/cccteam/db-initiator/compare/v0.2.11...v0.2.12) (2025-08-14)


### Bug Fixes

* Add token so workflows will trigger ([#91](https://github.com/cccteam/db-initiator/issues/91)) ([f6e4bb6](https://github.com/cccteam/db-initiator/commit/f6e4bb679ee8e7e246e3e1e3f037bfe58ae63253))


### Code Refactoring

* Ignore Release Please branches ([#90](https://github.com/cccteam/db-initiator/issues/90)) ([201022e](https://github.com/cccteam/db-initiator/commit/201022ee198bf9f2d83ca89d185ab602a3f3fdc3))
* Switch from the Release Please Bot to Action ([#88](https://github.com/cccteam/db-initiator/issues/88)) ([94e2ca8](https://github.com/cccteam/db-initiator/commit/94e2ca8612fe265ff90801fbaba5be67ca6f0cc5))


### Code Upgrade

* replace docker v28.3.3+incompatible =&gt; moby v28.3.3+incompatible ([#87](https://github.com/cccteam/db-initiator/issues/87)) ([b970a4b](https://github.com/cccteam/db-initiator/commit/b970a4bf342d8b9f5ab562cb50f022cfa1501bd2))

## [0.2.11](https://github.com/cccteam/db-initiator/compare/v0.2.10...v0.2.11) (2025-08-11)


### Code Upgrade

* docker v28.2.2 =&gt; v28.3.3 ([#82](https://github.com/cccteam/db-initiator/issues/82)) ([6f27b5b](https://github.com/cccteam/db-initiator/commit/6f27b5b001624039dfa44827a9bae2940dab2b8c))
* go =&gt; 1.24.6 ([#85](https://github.com/cccteam/db-initiator/issues/85)) ([c582722](https://github.com/cccteam/db-initiator/commit/c5827223a30f83e3e07d0ddced5a64a62686a5a7))

## [0.2.10](https://github.com/cccteam/db-initiator/compare/v0.2.9...v0.2.10) (2025-07-23)


### Features

* Add logging for migration progress ([#77](https://github.com/cccteam/db-initiator/issues/77)) ([7e72d57](https://github.com/cccteam/db-initiator/commit/7e72d5719bc0b16e66daa13f961cd028ddaf7f47))

## [0.2.9](https://github.com/cccteam/db-initiator/compare/v0.2.8...v0.2.9) (2025-06-17)


### Features

* Add support to connect to existing database to run migrations ([#73](https://github.com/cccteam/db-initiator/issues/73)) ([e426b72](https://github.com/cccteam/db-initiator/commit/e426b725afdbf5e9fce22f6940f7a2fbd90d6811))

## [0.2.8](https://github.com/cccteam/db-initiator/compare/v0.2.7...v0.2.8) (2025-06-12)


### Code Upgrade

* go 1.24.2 to 1.24.4 ([#70](https://github.com/cccteam/db-initiator/issues/70)) ([0a27cea](https://github.com/cccteam/db-initiator/commit/0a27cea86367ca7a6bcd8560eb92cd1a1d730c1a))

## [0.2.7](https://github.com/cccteam/db-initiator/compare/v0.2.6...v0.2.7) (2025-04-30)


### Code Upgrade

* `GO` from `1.23.6` to `1.24.2` ([#65](https://github.com/cccteam/db-initiator/issues/65)) ([ae3e538](https://github.com/cccteam/db-initiator/commit/ae3e538af8bbfe49247e718f4873d5f8e61bddf2))

## [0.2.6](https://github.com/cccteam/db-initiator/compare/v0.2.5...v0.2.6) (2025-02-12)


### Code Upgrade

* go dependencies ([#59](https://github.com/cccteam/db-initiator/issues/59)) ([cd3b414](https://github.com/cccteam/db-initiator/commit/cd3b41428796b27afd238b3e83ffcfd71c21ed5b))

## [0.2.5](https://github.com/cccteam/db-initiator/compare/v0.2.4...v0.2.5) (2025-01-31)


### Dependencies

* Upgrade x/net to 0.33.0 ([#54](https://github.com/cccteam/db-initiator/issues/54)) ([b8639b8](https://github.com/cccteam/db-initiator/commit/b8639b8e506832c5484cdd849e732fb912d20dc9))


### Code Upgrade

* Go version from `1.23.4` to `1.23.5` ([#56](https://github.com/cccteam/db-initiator/issues/56)) ([ab09447](https://github.com/cccteam/db-initiator/commit/ab0944785c3b012a19e555558df261942530ff01))
* Upgraded to go 1.23.4 and upgraded packages to latest. ([#52](https://github.com/cccteam/db-initiator/issues/52)) ([80affcf](https://github.com/cccteam/db-initiator/commit/80affcf24b5fc945e21f17d36d203e5ee85dfe62))

## [0.2.4](https://github.com/cccteam/db-initiator/compare/v0.2.3...v0.2.4) (2024-12-05)


### Features

* Upgrade mograte fork ([#48](https://github.com/cccteam/db-initiator/issues/48)) ([cacf36f](https://github.com/cccteam/db-initiator/commit/cacf36f663b4a0deba9cba03944d00f242eb85c7))

## [0.2.3](https://github.com/cccteam/db-initiator/compare/v0.2.2...v0.2.3) (2024-11-02)


### Bug Fixes

* Fix breaking change in spanner package when connecting to emulator ([#44](https://github.com/cccteam/db-initiator/issues/44)) ([7b86084](https://github.com/cccteam/db-initiator/commit/7b860844b33699ecaea413aa86af249015e37167))

## [0.2.2](https://github.com/cccteam/db-initiator/compare/v0.2.1...v0.2.2) (2024-11-01)


### Features

* Add passthrough protocol to emulator endpoint ([#42](https://github.com/cccteam/db-initiator/issues/42)) ([f818646](https://github.com/cccteam/db-initiator/commit/f818646cbf5447f7c78c53258ba218f7c43c954c))

## [0.2.1](https://github.com/cccteam/db-initiator/compare/v0.2.0...v0.2.1) (2024-09-19)


### Dependencies

* Update Dependencies ([#35](https://github.com/cccteam/db-initiator/issues/35)) ([317628b](https://github.com/cccteam/db-initiator/commit/317628bf467fa5a108e66b3a86085d83b35baf9f))

## [0.2.0](https://github.com/cccteam/db-initiator/compare/v0.1.2...v0.2.0) (2024-08-29)


### ⚠ BREAKING CHANGES

* Changed the method name on `SpannerContainer` from `CreateTestDatabase()` to `CreateDatabase()`

### Code Refactoring

* Changed the method name on `SpannerContainer` from `CreateTestDatabase()` to `CreateDatabase()` ([16404cd](https://github.com/cccteam/db-initiator/commit/16404cd4d40ab1c1fe4ecd757bba7c278e64627e))
* Rename SpannerContainer methods to be consistent with PostgresContainer (32) ([16404cd](https://github.com/cccteam/db-initiator/commit/16404cd4d40ab1c1fe4ecd757bba7c278e64627e))

## [0.1.2](https://github.com/cccteam/db-initiator/compare/v0.1.1...v0.1.2) (2024-08-25)


### Features

* Added support for PostgreSQL. ([#9](https://github.com/cccteam/db-initiator/issues/9)) ([013fa74](https://github.com/cccteam/db-initiator/commit/013fa7434295b939352a75c8e78b314e55059625))

## [0.1.1](https://github.com/cccteam/db-initiator/compare/v0.1.0...v0.1.1) (2024-07-03)


### Code Upgrade

* Update Go version to 1.22.5 to address GO-2024-2963 ([#23](https://github.com/cccteam/db-initiator/issues/23)) ([14b2b44](https://github.com/cccteam/db-initiator/commit/14b2b442f1083c9e2a1aa32148943e60d2a84ae6))
* Update workflows to latest version ([#18](https://github.com/cccteam/db-initiator/issues/18)) ([9916ab4](https://github.com/cccteam/db-initiator/commit/9916ab4f7c3e028b1574a208fba0ad8c3bd23d1f))

## 0.1.0 (2024-06-18)


### Features

* Allow the spanner container version to be configured ([#13](https://github.com/cccteam/db-initiator/issues/13)) ([241954a](https://github.com/cccteam/db-initiator/commit/241954ac932ff9d9f2f1b755ac7c858ad3a15cbb))
* Spanner implementation ([#1](https://github.com/cccteam/db-initiator/issues/1)) ([a437249](https://github.com/cccteam/db-initiator/commit/a437249ffd7ee66259e538e2801f16e45a288a1c))


### Bug Fixes

* Align the repo and module naming ([#12](https://github.com/cccteam/db-initiator/issues/12)) ([e8589e6](https://github.com/cccteam/db-initiator/commit/e8589e6f5fcd3543368cd9236468962a25ff07fe))


### Code Refactoring

* Add CI/CD config ([#2](https://github.com/cccteam/db-initiator/issues/2)) ([b8d62c5](https://github.com/cccteam/db-initiator/commit/b8d62c5cc29e79a08c95f4b598f4ed1273a78b87))
* Rename public functions, consts, and structs ([#4](https://github.com/cccteam/db-initiator/issues/4)) ([dbb8bdf](https://github.com/cccteam/db-initiator/commit/dbb8bdf2810138564133fb467a859bf3335b20d8))
