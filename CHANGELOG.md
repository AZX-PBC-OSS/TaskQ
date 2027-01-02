# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.15.6](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.15.5...v0.15.6) (2027-01-02)


### Continuous Integration

* pre-pull the Docker Compose Redis image with retries ([#1323](https://github.com/AZX-PBC-OSS/TaskQ/issues/1323)) ([755605a](https://github.com/AZX-PBC-OSS/TaskQ/commit/755605a5ea40ceb50c25cd8ad70e23a7e63d4817))

## [0.15.5](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.15.4...v0.15.5) (2027-01-02)


### Bug Fixes

* **dispatch:** scope dispatch probes, deduplicate queues, and bound denial retries ([f4f75bc](https://github.com/AZX-PBC-OSS/TaskQ/commit/f4f75bcb1f5d07be59391e24de35d766898a0dcb))

## [0.15.4](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.15.3...v0.15.4) (2027-01-01)


### Bug Fixes

* **leader:** stop sweeps on demotion and drain archive and prune retention ([a0dc723](https://github.com/AZX-PBC-OSS/TaskQ/commit/a0dc723fef0b39f25e14a8cf69cfc08dddc861cb))
* **retarget:** pin keyset batches to custom plans and stabilize the plan test ([ae2c77b](https://github.com/AZX-PBC-OSS/TaskQ/commit/ae2c77b28a5435159caff32e170be42e69da61f8))

## [0.15.3](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.15.2...v0.15.3) (2027-01-01)


### Continuous Integration

* pre-pull pgbouncer and retry integration image pulls ([539e31b](https://github.com/AZX-PBC-OSS/TaskQ/commit/539e31bf8ede640ef2e0434dfcc611086f48ece7))

## [0.15.2](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.15.1...v0.15.2) (2027-01-01)


### Bug Fixes

* **progress:** bound state polling, unify stream replay, and validate timing limits ([8552053](https://github.com/AZX-PBC-OSS/TaskQ/commit/8552053f47ad10e84ed251995eebb44309ec68cb))

## [0.15.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.15.0...v0.15.1) (2027-01-01)


### Bug Fixes

* **workflows:** repair map aggregate retention reads, progress replay, and ledger codec safety ([0af5fc8](https://github.com/AZX-PBC-OSS/TaskQ/commit/0af5fc847d8cc2a30a5d5bc5a30a6ae0ac5d5e67)), refs [#1201](https://github.com/AZX-PBC-OSS/TaskQ/issues/1201) [#1202](https://github.com/AZX-PBC-OSS/TaskQ/issues/1202) [#1212](https://github.com/AZX-PBC-OSS/TaskQ/issues/1212)

## [0.15.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.14.0...v0.15.0) (2026-12-31)


### Features

* **roles:** add least-privilege role baseline and shared-owner guidance ([7d546a6](https://github.com/AZX-PBC-OSS/TaskQ/commit/7d546a6f469e6b48a7f5d2ed4c97c414e207e45a)), refs [#1220](https://github.com/AZX-PBC-OSS/TaskQ/issues/1220)


### Bug Fixes

* **actor-config:** serialize actor queue moves and recover abandoned targets ([bfc4bfa](https://github.com/AZX-PBC-OSS/TaskQ/commit/bfc4bfa8d65e12141350681f6298d59d28e1cbb2))
* **workflows:** fence child spawns and retry arms against cancellation ([45274d2](https://github.com/AZX-PBC-OSS/TaskQ/commit/45274d21701a613dcee7afd4ef68024a97269201))

## [0.14.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.13.1...v0.14.0) (2026-12-31)


### Features

* **schedules:** add disabled_by filter and keyset pagination to list_schedules ([#1262](https://github.com/AZX-PBC-OSS/TaskQ/issues/1262)) ([c29e337](https://github.com/AZX-PBC-OSS/TaskQ/commit/c29e3378c7eeb942556768528475371e7e420828))


### Documentation

* client.md documents the arguments and contract, cron.md gains a ([c29e337](https://github.com/AZX-PBC-OSS/TaskQ/commit/c29e3378c7eeb942556768528475371e7e420828))

## [0.13.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.13.0...v0.13.1) (2026-12-31)


### Bug Fixes

* **tests:** isolate cancelwatch renewal test from pending probes ([#1256](https://github.com/AZX-PBC-OSS/TaskQ/issues/1256)) ([34c3883](https://github.com/AZX-PBC-OSS/TaskQ/commit/34c3883dc90406c85a1b7b1c57013b57767e589c))

## [0.13.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.12.4...v0.13.0) (2026-12-30)


### Features

* add durable queue overrides and queue retirement ([#1252](https://github.com/AZX-PBC-OSS/TaskQ/issues/1252)) ([955f620](https://github.com/AZX-PBC-OSS/TaskQ/commit/955f62056a2ab2ef54d7613510c5b8ac5958209a))


### Bug Fixes

* **obs:** contain OpenTelemetry span context-manager entry failures ([#1251](https://github.com/AZX-PBC-OSS/TaskQ/issues/1251)) ([542b1b8](https://github.com/AZX-PBC-OSS/TaskQ/commit/542b1b8f4ee6bb8bb153cce9178a1faff704f05d))

## [0.12.4](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.12.3...v0.12.4) (2026-12-30)


### Bug Fixes

* **worker:** preserve DST fold fires and cross-role cron fire policies ([c426440](https://github.com/AZX-PBC-OSS/TaskQ/commit/c4264408b3995079b6cd54a5356e6f9d563ee742))

## [0.12.3](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.12.2...v0.12.3) (2026-12-30)


### Bug Fixes

* **backend:** deliver the persisted terminal row to lifecycle hooks ([e83da63](https://github.com/AZX-PBC-OSS/TaskQ/commit/e83da638289689e45f5fcd8f965d35eb94ffd4b2))

## [0.12.2](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.12.1...v0.12.2) (2026-12-30)


### Bug Fixes

* **web:** bound and defer request-body reads across enqueue, SAML, and logout ([2f6fd1b](https://github.com/AZX-PBC-OSS/TaskQ/commit/2f6fd1b0c36b0056a21b53a7d16ca30574694d45))

## [0.12.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.12.0...v0.12.1) (2026-12-30)


### Bug Fixes

* **obs:** scrub exception text across durable errors, logs, readiness, and admin detail ([56f0de4](https://github.com/AZX-PBC-OSS/TaskQ/commit/56f0de4e539fd27790a8251781d6e00170ba205c))

## [0.12.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.11.4...v0.12.0) (2026-12-29)


### Features

* **batch:** add explicit lookup_batch API for unambiguous batch results ([74b7baf](https://github.com/AZX-PBC-OSS/TaskQ/commit/74b7bafe1b1ee4a96acd454b10e8db52966d2935))

## [0.11.4](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.11.3...v0.11.4) (2026-12-25)


### Documentation

* clarify get_batch and archived-row read contracts ([de8fd75](https://github.com/AZX-PBC-OSS/TaskQ/commit/de8fd758a6ae42ec298f4479ce63d89d5da08c08))

## [0.11.3](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.11.2...v0.11.3) (2026-12-25)


### Documentation

* **batch:** point oversize batch callers at streaming and pin durability guidance ([#1173](https://github.com/AZX-PBC-OSS/TaskQ/issues/1173)) ([b66719a](https://github.com/AZX-PBC-OSS/TaskQ/commit/b66719ae294d3a4e435f7b128560cfa66ca66e04))
* **configuration:** document the 1.0 retention decision and hot-table tradeoffs ([#1175](https://github.com/AZX-PBC-OSS/TaskQ/issues/1175)) ([ed07210](https://github.com/AZX-PBC-OSS/TaskQ/commit/ed07210b966e60c282a647755ed75d6c01e7afb8))

## [0.11.2](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.11.1...v0.11.2) (2026-12-25)


### Continuous Integration

* stabilize matrix check names and re-price the shard caps ([f452884](https://github.com/AZX-PBC-OSS/TaskQ/commit/f45288471c8503e47bc9c6839f24be93b3dcf335)), refs [#618](https://github.com/AZX-PBC-OSS/TaskQ/issues/618)

## [0.11.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.11.0...v0.11.1) (2026-12-24)


### Bug Fixes

* **client:** align enqueue validation across actor, client, and backend ([3ef3167](https://github.com/AZX-PBC-OSS/TaskQ/commit/3ef31677c124306061c9ce8155aa01700e741cbb)), refs [#144](https://github.com/AZX-PBC-OSS/TaskQ/issues/144)

## [0.11.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.10.2...v0.11.0) (2026-12-24)


### Features

* **cron:** let a schedule skip a fire while its previous job is active ([91a7975](https://github.com/AZX-PBC-OSS/TaskQ/commit/91a7975837bd0ba56aa8189425cf77224ec7efb8))

## [0.10.2](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.10.1...v0.10.2) (2026-12-23)


### Documentation

* **guides:** add sweep patterns and production denial guidance ([31889eb](https://github.com/AZX-PBC-OSS/TaskQ/commit/31889eb50577f7afe45b08754d4dae72cf156830))

## [0.10.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.10.0...v0.10.1) (2026-12-23)


### Bug Fixes

* **client:** bound schedule-seed pool acquire by the connect budget ([8592bc3](https://github.com/AZX-PBC-OSS/TaskQ/commit/8592bc3c280c709f9e01b678131e6c41f114d995))

## [0.10.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.9.0...v0.10.0) (2026-12-22)


### Features

* **web-admin:** compile the admin router once and bind isolated per-app state ([d03a6b2](https://github.com/AZX-PBC-OSS/TaskQ/commit/d03a6b226800471401c876a8c988b3304db07950))

## [0.9.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.8.2...v0.9.0) (2026-12-22)


### Features

* **workflows:** tighten public typing on actors, loop, and context boundaries ([7994d35](https://github.com/AZX-PBC-OSS/TaskQ/commit/7994d352ae03d5aae8cd53199964ebbbc109ad22))

## [0.8.2](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.8.1...v0.8.2) (2026-12-22)


### Documentation

* complete documentation coverage, API reference, and typed examples sweep ([f8a6d8b](https://github.com/AZX-PBC-OSS/TaskQ/commit/f8a6d8b440e7417fd1378bcb4f05094b3cbf9db3))

## [0.8.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.8.0...v0.8.1) (2026-12-21)


### Bug Fixes

* **backend,web:** reject NUL bytes in text sort cursors ([#1139](https://github.com/AZX-PBC-OSS/TaskQ/issues/1139)) ([cf2cd98](https://github.com/AZX-PBC-OSS/TaskQ/commit/cf2cd98c4d07836d44c1b1602b12cb0d97b28c62))
* **examples:** restore watch_events visibility delay in demo ([6d60084](https://github.com/AZX-PBC-OSS/TaskQ/commit/6d60084970c7035b6adfb725a6a9840ba7b8d1f9))
* **timestamps:** reject NUL bytes in ISO-8601 cursor timestamps ([d7545ea](https://github.com/AZX-PBC-OSS/TaskQ/commit/d7545ea6fe76d25108d74b6fa540b2cd5974896a)), refs [#1132](https://github.com/AZX-PBC-OSS/TaskQ/issues/1132)

## [0.8.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.7.0...v0.8.0) (2026-12-21)


### Features

* **examples:** modernize flagship examples and wire example CI coverage ([75f87f8](https://github.com/AZX-PBC-OSS/TaskQ/commit/75f87f8685bbc63d014fa3936bd62fe68feee569))

## [0.7.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.6.0...v0.7.0) (2026-12-20)


### Features

* **workflows,web:** add run fork, replay, diff, and lineage ([#1119](https://github.com/AZX-PBC-OSS/TaskQ/issues/1119)) ([7b4a7bc](https://github.com/AZX-PBC-OSS/TaskQ/commit/7b4a7bca758e4660ae0f76ad6b3b5176cb6a902b))


### Bug Fixes

* **inspection,workflows:** return 400 for overflowing and NUL-bearing cursors ([#1121](https://github.com/AZX-PBC-OSS/TaskQ/issues/1121)) ([8e09e08](https://github.com/AZX-PBC-OSS/TaskQ/commit/8e09e08c66987442ee3aae75770e485181bac838))
* **worker,obs:** align archive-expiry drain fence with prune and stop on shutdown start ([#1127](https://github.com/AZX-PBC-OSS/TaskQ/issues/1127)) ([e467a61](https://github.com/AZX-PBC-OSS/TaskQ/commit/e467a6150fc75413bce052db4c2ff72e99646a68))
* **worker,obs:** park retention sweeps on followers and catch up missed daily fires ([#1125](https://github.com/AZX-PBC-OSS/TaskQ/issues/1125)) ([548a372](https://github.com/AZX-PBC-OSS/TaskQ/commit/548a37209eba09fddff99862f64d5c45ce3db82c))

## [0.6.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.5.2...v0.6.0) (2026-12-19)


### Features

* **enqueue,web:** add language-neutral HTTP enqueue router and versioned SQL contract ([#1110](https://github.com/AZX-PBC-OSS/TaskQ/issues/1110)) ([aaad350](https://github.com/AZX-PBC-OSS/TaskQ/commit/aaad35036ffdb5d9dcc5ee4c954ef27d8e8a5967))
* **worker:** allow opting into autonomous sub-enqueues without fallback warnings ([4b1fce8](https://github.com/AZX-PBC-OSS/TaskQ/commit/4b1fce89f3fe7ed0757264d32a4289d4251efe33))
* **workflows,web:** add run review, routing and decision visibility, and actor lineage ([#1112](https://github.com/AZX-PBC-OSS/TaskQ/issues/1112)) ([53cb64f](https://github.com/AZX-PBC-OSS/TaskQ/commit/53cb64fcd64b637b978cfb5c9db12e5807b20b9a))


### Bug Fixes

* **obs,deps:** adopt tors 0.28 strict header redaction rules and pin ty 1.5.0 ([#1114](https://github.com/AZX-PBC-OSS/TaskQ/issues/1114)) ([f314271](https://github.com/AZX-PBC-OSS/TaskQ/commit/f314271549a18b708bae0f533dc54566f983ec69))

## [0.5.2](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.5.1...v0.5.2) (2026-12-19)


### Bug Fixes

* **timescale:** make hypertable disable DDL deadlock-safe and atomic ([#1107](https://github.com/AZX-PBC-OSS/TaskQ/issues/1107)) ([cb95d2b](https://github.com/AZX-PBC-OSS/TaskQ/commit/cb95d2b2e6ad7573bf8aa2ee9c2d1ecd47dd2ec4))

## [0.5.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.5.0...v0.5.1) (2026-12-18)


### Bug Fixes

* **leader:** eliminate watchdog and leader connection close races during demotion and reload ([#1104](https://github.com/AZX-PBC-OSS/TaskQ/issues/1104)) ([857f414](https://github.com/AZX-PBC-OSS/TaskQ/commit/857f41425b9ce708f1c115165d2ecb77f605c1b0)), closes [#1097](https://github.com/AZX-PBC-OSS/TaskQ/issues/1097)


### Performance Improvements

* **admin:** avoid compiling lazily included host routers during setup and mount lookup ([#1098](https://github.com/AZX-PBC-OSS/TaskQ/issues/1098)) ([15915b4](https://github.com/AZX-PBC-OSS/TaskQ/commit/15915b4b20e9c6f9d33f81785f35704ccdbab797))

## [0.5.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.4.2...v0.5.0) (2026-12-18)


### Features

* **actor-config:** support server-side actor-declared priority and tag defaults ([#1094](https://github.com/AZX-PBC-OSS/TaskQ/issues/1094)) ([b3a78da](https://github.com/AZX-PBC-OSS/TaskQ/commit/b3a78da48d14519f8f12731c3dcb2b76ab258e3d))


### Bug Fixes

* **leader:** rotate leader connections in place on scheduled credential reload ([#1099](https://github.com/AZX-PBC-OSS/TaskQ/issues/1099)) ([14e6a13](https://github.com/AZX-PBC-OSS/TaskQ/commit/14e6a138e0042d2f87ec4a9914ddaebc3c4f29cc)), closes [#1096](https://github.com/AZX-PBC-OSS/TaskQ/issues/1096)

## [0.4.2](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.4.1...v0.4.2) (2026-12-18)


### Bug Fixes

* **tests:** seed relative DB-clock timestamp in job detail age humanization test ([#1091](https://github.com/AZX-PBC-OSS/TaskQ/issues/1091)) ([8d54afb](https://github.com/AZX-PBC-OSS/TaskQ/commit/8d54afb0127b5c6967402459c33849bd5fa4309a))

## [0.4.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.4.0...v0.4.1) (2026-12-17)


### Bug Fixes

* **ratelimit,worker:** resolve live pg_pool and redis_client across credential hot-reload ([#1089](https://github.com/AZX-PBC-OSS/TaskQ/issues/1089)) ([0b3ad62](https://github.com/AZX-PBC-OSS/TaskQ/commit/0b3ad62b0e07c8661ae6d7aab410b2ac20ef0e10))
* **tests:** eliminate health router portal-thread and cold Redis badge CI flakes ([#1077](https://github.com/AZX-PBC-OSS/TaskQ/issues/1077)) ([ac5ecda](https://github.com/AZX-PBC-OSS/TaskQ/commit/ac5ecda5aa7cfec8d48275750b9ad9eaf4235bea))
* **tests:** freeze v0.4.0 migration hashes and make saturated actor isolation test deterministic ([#1075](https://github.com/AZX-PBC-OSS/TaskQ/issues/1075)) ([07628d4](https://github.com/AZX-PBC-OSS/TaskQ/commit/07628d44883d440904bf29dacd1318ab992f8472))

## [0.4.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.3.1...v0.4.0) (2026-12-17)


### ⚠ BREAKING CHANGES

* **config,workflows:** Removed the unused example_host (TASKQ_EXAMPLE_HOST) and example_port (TASKQ_EXAMPLE_PORT) fields from TaskQSettings. Any leftover TASKQ_EXAMPLE_HOST or TASKQ_EXAMPLE_PORT environment variables are ignored by settings loading and flagged as unknown settings by taskq doctor. Remove them from your environment and configuration files.

### Features

* **admin:** add Fleet Overview Console (/ and /api/fleet) with archive failure index (01.00.56) ([#1060](https://github.com/AZX-PBC-OSS/TaskQ/issues/1060)) ([c179024](https://github.com/AZX-PBC-OSS/TaskQ/commit/c1790245b20a1de201547115526951d384d6d859))
* **admin:** allow host-declared extra_form_fields on strict bulk routes ([#1061](https://github.com/AZX-PBC-OSS/TaskQ/issues/1061)) ([f198ebb](https://github.com/AZX-PBC-OSS/TaskQ/commit/f198ebb6ce4947dd5b7e649a70a14a541f83cee3)), closes [#1059](https://github.com/AZX-PBC-OSS/TaskQ/issues/1059)
* **cron,workflows,client:** typed symbol ergonomics, daemon factory executor, and single-clock tick deadlines ([f7b7145](https://github.com/AZX-PBC-OSS/TaskQ/commit/f7b71455a1fdfa1445845e0dd76f3da475e40658))
* **queues,ratelimit:** add tenant-partitioned round-robin queues with per-partition concurrency budgets ([#1057](https://github.com/AZX-PBC-OSS/TaskQ/issues/1057)) ([d8e0301](https://github.com/AZX-PBC-OSS/TaskQ/commit/d8e03012c8d366cda85ca5282ca825e652f61050))


### Bug Fixes

* **admin:** bound operational SQL reads, memoize insights, and cap history and jobs counts ([03b6ac3](https://github.com/AZX-PBC-OSS/TaskQ/commit/03b6ac376bb7bd8d8e5cb4d49860fc1fa3c2a4de))
* **backend,worker,client:** transactional plain sub-batch parity, PG 18 batch pop-race recovery, bounded batch pruning, and unified terminal failure reporting ([#1070](https://github.com/AZX-PBC-OSS/TaskQ/issues/1070)) ([7163962](https://github.com/AZX-PBC-OSS/TaskQ/commit/7163962bfa1a33414564b7e4800a8f65e0538487))
* **dispatch,worker:** pin skewed round-robin index, guard workgroup restart budget, and harden NOTIFY wakes ([#1062](https://github.com/AZX-PBC-OSS/TaskQ/issues/1062)) ([380457f](https://github.com/AZX-PBC-OSS/TaskQ/commit/380457f5aecc96a4753d8592f80c2b19aa845a8a))
* **timescale:** preflight parentless archive attempts before disabling hypertables ([4c8a44f](https://github.com/AZX-PBC-OSS/TaskQ/commit/4c8a44f4baa92a90be84c5c6ecbb969d0f940233))
* **web:** reconcile single-job SSE terminals on keepalive and centralize session verifier logging ([#1069](https://github.com/AZX-PBC-OSS/TaskQ/issues/1069)) ([6b75838](https://github.com/AZX-PBC-OSS/TaskQ/commit/6b75838f53e69c58fd4c5a02fb1319cc8e4fd5d9))
* **worker,ratelimit,progress:** bound hot-path Postgres pool checkouts, progress flush ticks, and release handling ([#1071](https://github.com/AZX-PBC-OSS/TaskQ/issues/1071)) ([a6be64b](https://github.com/AZX-PBC-OSS/TaskQ/commit/a6be64b58d369d1d68820b000a46c3e347a75c95))
* **workflows,worker:** bound workflow pool checkouts and classify machinery timeouts for reclaim ([#1072](https://github.com/AZX-PBC-OSS/TaskQ/issues/1072)) ([371bb5e](https://github.com/AZX-PBC-OSS/TaskQ/commit/371bb5ed45cd04442270cb0411ea3b3d30c581ac))
* **workflows:** exhaust failing loop until predicates, re-arm progress cadence, scope emitter close, and exclude pending orphans ([#1063](https://github.com/AZX-PBC-OSS/TaskQ/issues/1063)) ([88a15b3](https://github.com/AZX-PBC-OSS/TaskQ/commit/88a15b3d5bf62f6fc87f177ca3aa39909007097a))


### Performance Improvements

* **migrations,backend:** add partial covering index on batches(completed_at) for bounded batch pruning ([#1074](https://github.com/AZX-PBC-OSS/TaskQ/issues/1074)) ([98490ec](https://github.com/AZX-PBC-OSS/TaskQ/commit/98490ec56ae50fc090c3a3f6d5857c681cdc032e))


### Documentation

* reorganize documentation navigation and rewrite guides in plain language ([#1064](https://github.com/AZX-PBC-OSS/TaskQ/issues/1064)) ([b8168be](https://github.com/AZX-PBC-OSS/TaskQ/commit/b8168be7ec1ff15d90dc756c9612217787366c7a))


### Code Refactoring

* **config,workflows:** remove dead example settings, unused reducer cache, and production test hooks ([#1073](https://github.com/AZX-PBC-OSS/TaskQ/issues/1073)) ([6fd1621](https://github.com/AZX-PBC-OSS/TaskQ/commit/6fd1621a3c9ef563e592ad12409837e7cef0d80e))

## [0.3.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.3.0...v0.3.1) (2026-12-15)


### Bug Fixes

* **docker,release:** apply Debian security updates in runtime image and finalize 0.3.0 release metadata ([#1055](https://github.com/AZX-PBC-OSS/TaskQ/issues/1055)) ([ae5ec79](https://github.com/AZX-PBC-OSS/TaskQ/commit/ae5ec79885e77a97ffeb552681478f50320bce96))

## [0.3.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.2.2...v0.3.0) (2026-12-15)


### ⚠ BREAKING CHANGES

* **deps,settings,obs:** raise security floors, reject +driver Postgres DSNs, and adopt tors 0.24.0, dotenvmodel 1.8.0, and containerspec 0.6.0 ([#998](https://github.com/AZX-PBC-OSS/TaskQ/issues/998))
* **web-admin:** Built-in SSO authentication (`create_auth_dependency`) now raises `403 Forbidden` instead of redirecting/`401` when an authenticated user is not in `allowed_groups`, preventing infinite IdP redirect loops. `create_auth_dependency` also validates `login_path` as a same-origin path at construction time.
* **web-admin:** `setup_admin_state(app, bundle, ...)` no longer writes readiness-time resources back onto `AdminBundle` attributes (`.pg_pool`, `.client`, `.backend`, `.redis_client`, `.stream_pool`), so a deferred `AdminBundle` remains immutable across repeated FastAPI lifespans. Callers that read live resources from `bundle.*` after startup should read them from `app.state.taskq_pg_pool`, `app.state.taskq_client`, `app.state.taskq_backend`, `app.state.taskq_redis_client`, or `app.state.taskq_stream_pool` instead (see `docs/guides/upgrading.md`).
* **workflows:** ctx.substep records are scoped to the calling node execution (its job, and its loop iteration): the same name in two nodes, maps or iterations is no longer one record, substep rows' step_key is now `<job id>[.iter<n>]/<name>`, and concurrent same-name substeps in one body raise DuplicateSubstepError. Old and new workflow executors must not run on the same workflow queues at once; drain the old ones first (see docs/guides/upgrading.md).
* **deps:** `map_source` no longer takes `key=` — the durable-workflows fold ([#681](https://github.com/AZX-PBC-OSS/TaskQ/issues/681)) folded the source's identity into the source spec itself; the upgrade guide's row documents the migration.
* queue and actor names are bounded at 255 characters: enqueueing to a queue name longer than 255 characters or declaring an actor name longer than 255 characters now raises ValueError at the chokepoint (the queue at enqueue, the actor at @actor registration), where on previous releases both were accepted and later failed the jobs INSERT with an opaque btree index-size error.
* **sso:** logout is now a POST requiring the session-bound CSRF token; GET /logout answers 405 and a POST without the token answers 403, so scripts that ended an SSO session by fetching GET /admin/logout must switch to the POST
* heartbeat_timeout is now enforced by the leader's reclaim sweep: a running job whose holder stays silent past the job's heartbeat_timeout is crash-reclaimed (the reclaim event carries cause='heartbeat_timeout') even while the global TASKQ_LOCK_LEASE is still valid; the value was previously stored and ignored. Enqueue refuses only a non-positive value: heartbeat_timeout <= 0 raises ValueError naming the parameter, and a healthy positive value is accepted exactly as before. Size it at >= 2x the fleet's TASKQ_HEARTBEAT_INTERVAL.
* snoozes and admission denials no longer raise jobs.max_attempts and no longer write job_attempts/job_events rows: read the job row's snooze_count / rate_limit_blocked_count counters and the OTEL denial counters instead. An admission denial has HTTP-429 semantics: the actor never ran, so the denial consumes no retry budget, writes no per-denial rows, and never by itself terminally fails the job; a denied job is rescheduled with backoff until capacity frees or its schedule_to_close deadline expires, which fails it through the ordinary deadline path. A Snooze or a non-consuming RetryAfter refunds the dispatch claim's attempt increment, so honouring an unready downstream is unbounded and budget-free.
* retry_job (the operator re-run) no longer resets attempt to 0: the row keeps its attempt and max_attempts rises to GREATEST(max_attempts, attempt + 1), capped at the smallint bound 32767 and refused at the bound, so an exhausted 3/3 job retries as 3/4 (one fresh execution, not a full new budget) and a mid-budget 1/5 job keeps its remaining budget; every terminal status is now a valid retry source (succeeded and abandoned included) while running stays excluded.
* BatchHandle.wait_for_batch() now defaults to on_empty="error": a batch_id with zero jobs and no batches row raises EmptyBatchError where it previously returned an empty BatchCompletionStatus silently; pass on_empty="ok" to keep the silent-return behaviour.
* the sub_enqueue_re_enqueue_error and sub_enqueue_flush_error events now carry error_class + error_message instead of the single message field, matching the error_class/error_message convention of every other error event: log pipelines querying fields.message on these two events must switch to error_message.
* a cron schedule configured with dst_strategy 'firstof' or 'allof' changes firing behaviour on upgrade: on an autumn fall-back night an 'allof' schedule now enqueues two jobs for the repeated local hour where it previously enqueued one; audit for non-skip schedules before rolling out and make sure their actors are idempotent.
* the default unique_states for unique_for is now (pending, scheduled, running, succeeded), previously (pending, scheduled, running), so a re-delivered webhook or a double-clicked button inside a still-open window no longer runs the work a second time; actors that want the old block-only-concurrent-execution behaviour must pass unique_states explicitly, and a dedup onto an already-finished job now logs enqueue_deduplicated at WARN naming the matched status.
* enqueue and enqueue_batch with an idempotency_key that matches an existing job of a different actor now raise IdempotencyKeyActorMismatchError (naming both actors, the key, the scope and the existing job id) with nothing enqueued, where the first actor's job handle was previously returned with was_existing=True; the batch tier withdraws the whole batch, and a cross-actor pair in enqueue_batch_fast aborts the whole COPY the same way. Namespace keys per actor or use per-actor idempotency_scope values.
* enqueue_batch, enqueue_batch_fast and the chunked arm of enqueue_batch_streaming now admit the within-cap actors' items and refuse only the over-cap actors' items as whole groups, raising BatchMaxPendingExceededError after the admitted items are stored: previously one capped actor aborted the whole call with MaxPendingExceededError and nothing was enqueued; except MaxPendingExceededError no longer catches bulk cap refusals (the new error is deliberately not its subclass), and a handler that blindly retries on BackpressureError now duplicates the admitted items; consult admitted_count / refused_indices and retry only the refused items.
* the taskq.cron.consecutive_failures gauge is now labeled by the schedule row's actor (bounded to the first 100 distinct names a worker process sees; later names collapse onto the fixed _other_ value) instead of the per-schedule UUID: dashboards and alert rules grouping by schedule_id lose their series on upgrade; per-schedule attribution lives on the cron fired / cron fire failed log lines and the cron fire span's taskq.cron_schedule_id attribute, and cron_schedules.consecutive_failures remains the authoritative per-schedule record.
* the job state-transition structured-log event is now emitted as state-change from every backend alike: it shipped as state_change in v0.2.2; nothing fails, but saved searches, dashboard panels and alert rules matching the old name simply stop matching.
* the queue-name, tag and keyed rate-limit key regexes are now anchored \A...\Z instead of ^...$: Python's $ also matches immediately before a trailing newline, so values like "default\n" or "mytag\n" that satisfied the old patterns are now rejected with ValueError; guard call sites that derive names from shell command substitution or file reads.
* the public actor-config import paths moved: taskq.worker.actor_config is now taskq.actor_config and taskq.worker.actor_config_ops is now taskq.actor_config_ops, so importers of the old paths must update (the state-machine constants move, taskq.backend.statemachine to taskq.backend, is not breaking: the old path still imports).
* taskq.validate_actor_payload's third parameter is renamed actor_name to actor (the positional form is unaffected, the keyword form must change), and the export now resolves to the single sanitized implementation: the exception message no longer contains payload values (log pipelines and admin tooling that parse error_message must update), and PayloadValidationError.validation_errors entries no longer carry input or url keys.
* new bounds and charset guards now reject input that was previously accepted, each as a clean error: set_queue_max_concurrent refuses 0 (>= 1 or None), enqueue_batch refuses an empty item list, BatchFilter.limit is capped at 500, admin job-list status values must be in the closed status set, JobFilter and ScheduleCreateArgs text fields reject NUL bytes, ScheduleCreateArgs.dst_strategy must be a known strategy, and the batch public API's schema parameter is validated against the schema-identifier regex before interpolation (a SQL-injection surface).
* WorkerSettings gained load-time validators: schema_name longer than 63 characters, a non-UUID workgroup_instance, a NUL in worker_label, or a queue name outside the queue-name charset now fail the settings load instead of producing an opaque mid-startup failure, and the cross-field invariants raise dotenvmodel's ValidationError / MultipleValidationErrors rather than ValueError, so callers that catch ValueError around WorkerSettings.load must catch DotEnvModelError (the common base) instead.
* taskq._json.dumps() now requires str dict keys: non-str keys raise TypeError instead of being silently coerced; stringify keys before enqueue (Pydantic-validated payloads are unaffected: dict[str, ...] model fields already reject non-str keys at validation).
* allow_cookieless_fallback now defaults to false; a deployment that relies on the cookie-less ACS callback fallback must set it explicitly on the SAML config
* pools built from a DSN send no per-connection GUCs in the startup packet; move server_settings such as jit=off into ALTER ROLE or the DSN's options=
* **admin:** GET /admin/jobs/sse/live is removed. Consumers of the live job feed use GET /admin/sse/jobs, the route the jobs page itself uses, which carries the same events under the same cap.
* taskq._json.dumps() now requires str dict keys — non-str keys raise TypeError (previously silently coerced); stringify keys before enqueue.
* passing heartbeat_timeout to any enqueue API (JobsClient.enqueue, TaskQ.enqueue, SubJobEnqueuer.enqueue) now raises ValueError naming the parameter. It was previously accepted, stored, and read by nothing — a per-job reclaim promise the library never kept; reclamation is governed by the global TASKQ_LOCK_LEASE.
* page every job-list ordering, by ordering id with the sort column
* **obs:** drop identity values from metric dimensions before they throttle ingestion
* **web:** admin pages could be framed and UI-redressed; CSRF cookie lost Secure behind TLS termination
* **consumer:** validate payload before acquire; pass the validated model
* **api:** export the sanitized validate_actor_payload from the public API
* **ratelimit:** refund the store that actually paid, not the configured one
* EnqueueArgs.scheduled_at is now None-able and no longer defaults to a client-side now() stamp — "immediate" enqueue passes None and the server stamps it; Backend implementations that require a non-None datetime now fail loudly. The raw schedule_to_close datetime form is deprecated in favor of schedule_to_close_interval. Rate-limit Redis scripts derive time from redis.call('TIME') (caller-supplied now ARGV removed). Full suite 5122 passed; pyright, ruff, mkdocs, uv lock --check all clean.
* **deps:** dotenvmodel 0.6.3 -> 1.0.0. Real environment variables now take precedence over .env file values (previously .env files overwrote os.environ); set DOTENV_OVERRIDE=true or pass override=True to restore files-beat-env-vars. TaskQSettings.load() no longer mutates os.environ. An invalid TaskQ(redis_url=...) now raises TypeCoercionError at open() (previously a late ValueError from redis-py) and an empty or whitespace redis_url raises ValueError at construction. AppSettings subclasses whose string field defaults contain ${VAR} now interpolate them at load time (unset references resolve to "").
* **testing:** make_integration_settings/make_integration_settings_dict no longer default to the deterministic per-worker schema tq_<worker>; the default is a unique per-call name (explicit schema_name= unchanged).
* **consumer:** always pass validated_payload to acquire_for_actor
* **ratelimit:** make payload_type required, add .typed() to both keyed refs
* **actor-config:** sync_actor_config (and therefore worker startup) no longer raises ActorConfigDriftList for a max_concurrent, max_pending, or result_ttl mismatch between the registered actor and the stored row — only queue and metadata mismatches still raise. ActorConfigDriftError.field narrows from Literal["max_concurrent", "max_pending", "queue", "result_ttl", "metadata"] to Literal["queue", "metadata"]. --force-update-actor-config / TASKQ_FORCE_UPDATE_ACTOR_CONFIG no longer affect capacity fields at all — they are unconditionally preserved by the UPSERT once a row exists. Consumers who relied on a differing @actor(...) literal fatally refusing worker startup for capacity fields must now use `taskq actor-config set` to change stored capacity going forward; a stale literal is only logged.
* **actor-config:** sync_actor_config (and therefore worker startup) no longer raises ActorConfigDriftList for a max_concurrent, max_pending, or result_ttl mismatch between the registered actor and the stored row — only queue and metadata mismatches still raise. ActorConfigDriftError.field narrows from Literal["max_concurrent", "max_pending", "queue", "result_ttl", "metadata"] to Literal["queue", "metadata"]. --force-update-actor-config / TASKQ_FORCE_UPDATE_ACTOR_CONFIG no longer affect capacity fields at all — they are unconditionally preserved by the UPSERT once a row exists. Consumers who relied on a differing @actor(...) literal fatally refusing worker startup for capacity fields must now use `taskq actor-config set` to change stored capacity going forward; a stale literal is only logged.

### Features

* **aad,client:** offload sync credential close and add opt-in TaskQ provider ownership ([#1021](https://github.com/AZX-PBC-OSS/TaskQ/issues/1021)) ([ec47060](https://github.com/AZX-PBC-OSS/TaskQ/commit/ec47060ecc3575705e086b9dc07158c2849ddaa6)), closes [#1004](https://github.com/AZX-PBC-OSS/TaskQ/issues/1004) [#1005](https://github.com/AZX-PBC-OSS/TaskQ/issues/1005)
* accept init= per-connection hook in make_pg_pool_factory ([#31](https://github.com/AZX-PBC-OSS/TaskQ/issues/31)) ([#34](https://github.com/AZX-PBC-OSS/TaskQ/issues/34)) ([c6fd05a](https://github.com/AZX-PBC-OSS/TaskQ/commit/c6fd05aba0d5a017651c7fe8306d2c1a80bc35a6))
* accept primitive instances in actor rate_limits/reservations declarations ([3503b82](https://github.com/AZX-PBC-OSS/TaskQ/commit/3503b823c1e29033126ea93ef1a9c6bee865715f))
* acquire_for_actor normalizes primitive instances to .name ([599107e](https://github.com/AZX-PBC-OSS/TaskQ/commit/599107ed8d0c8a92b01626e8225e8fcca6f4f48a))
* **actor-config:** make capacity fields operator-owned, not code-asserted ([abc38d1](https://github.com/AZX-PBC-OSS/TaskQ/commit/abc38d104f369d0f0bbabd3a96c9acc00bf28cd2))
* **actor-config:** make capacity fields operator-owned, not code-asserted ([#33](https://github.com/AZX-PBC-OSS/TaskQ/issues/33)) ([07a6cfe](https://github.com/AZX-PBC-OSS/TaskQ/commit/07a6cfe70033dc1354c40f8c63a30dc732a3df10))
* **actor-config:** make max_pending genuinely operator-owned at enqueue time ([76e084a](https://github.com/AZX-PBC-OSS/TaskQ/commit/76e084aa73a523ae08882d954f9f6cb60abbcbaa))
* **actor,cron:** add UNSET sentinel for max_concurrent and O(1) schedule lookup by name ([#1019](https://github.com/AZX-PBC-OSS/TaskQ/issues/1019)) ([35caa4e](https://github.com/AZX-PBC-OSS/TaskQ/commit/35caa4e30770426c2427b26b9480c573c3e45f8e)), closes [#981](https://github.com/AZX-PBC-OSS/TaskQ/issues/981) [#984](https://github.com/AZX-PBC-OSS/TaskQ/issues/984)
* add 'taskq actor-config deregister' CLI command ([fc7af6e](https://github.com/AZX-PBC-OSS/TaskQ/commit/fc7af6e6b28b16bab506c68b33ed926bfc101a36))
* add actor deregistration exception hierarchy ([66b6c41](https://github.com/AZX-PBC-OSS/TaskQ/commit/66b6c41c707aa03a12d9ecaa12145aa1ac4a2ef2))
* add ActorsClient pool-wrapping facade ([4b2def9](https://github.com/AZX-PBC-OSS/TaskQ/commit/4b2def9444b1009b8556acf15d4e980fc3453942))
* add admin UI actors page with deregister button ([982e098](https://github.com/AZX-PBC-OSS/TaskQ/commit/982e098c6e2e7481955fe24bf311a39a3b369895))
* add BulkCancelResult type and EmptyFilterError exception ([b0c8dca](https://github.com/AZX-PBC-OSS/TaskQ/commit/b0c8dca50c217eab7358e6c6652f7b466bf9a66b))
* add cancel_where to Backend protocol ([a7df046](https://github.com/AZX-PBC-OSS/TaskQ/commit/a7df046e3fa1331ca56d2020f03ffdce1b70c846))
* add deregister_actor with force=False/force=True safety checks and purge_queue ([b06c6ea](https://github.com/AZX-PBC-OSS/TaskQ/commit/b06c6ea7cab8109e14b6b989b72f1d44ae4c02c5))
* add RateLimitRegistry.clear() test-isolation aid ([78dcc23](https://github.com/AZX-PBC-OSS/TaskQ/commit/78dcc230d6c4f6de56822c4e772184ac894975e2))
* add tags and missing fields to SubJobEnqueuer.enqueue() ([dfca461](https://github.com/AZX-PBC-OSS/TaskQ/commit/dfca461d8008d5cde6e6ec48b5f6207e89dc398c))
* add TaskQ.actors property and export ActorsClient, DeregisterResult from public API ([59d9d5c](https://github.com/AZX-PBC-OSS/TaskQ/commit/59d9d5c697e01dfb1bde8190ee82ba609ccb8cf1))
* allow a leading digit in queue names, and prove the rule is enforced ([370ac12](https://github.com/AZX-PBC-OSS/TaskQ/commit/370ac126c9584bd8ea2a1a8fd9e558af5bc1e7d5))
* **api,obs,worker:** promote retention/logging APIs and preserve host structlog configuration ([#880](https://github.com/AZX-PBC-OSS/TaskQ/issues/880)) ([72528e8](https://github.com/AZX-PBC-OSS/TaskQ/commit/72528e8051dff03e75946f619bfa098dc43bd278))
* **api:** give consumers public paths where they were monkey-patching internals ([5ee5b35](https://github.com/AZX-PBC-OSS/TaskQ/commit/5ee5b357a716aa2c1cc764fe28c91f4252f21f2e))
* **auth,cli,workgroup:** unify CLI & workgroup credential-provider architecture and explicit static fallback ([#887](https://github.com/AZX-PBC-OSS/TaskQ/issues/887)) ([3125366](https://github.com/AZX-PBC-OSS/TaskQ/commit/3125366f55d0157439436cf240b4d167f6946fcf))
* **auth,ops,health:** preserve DSN role precedence on Entra ID, narrow redis_protocol, promote check_live/run_worker_to_exit, and add bounded operational reads ([#927](https://github.com/AZX-PBC-OSS/TaskQ/issues/927)) ([ec375bc](https://github.com/AZX-PBC-OSS/TaskQ/commit/ec375bc163ae2739524eec1d815a2b5aa5c018b6))
* **auth,worker:** auto-derive slot-pool credentials and reload schedule from WorkerConnections ([#1003](https://github.com/AZX-PBC-OSS/TaskQ/issues/1003)) ([a6e2084](https://github.com/AZX-PBC-OSS/TaskQ/commit/a6e2084474b1504e3f4713a851d4981f2d326c58))
* **auth:** the rebuild cadence of a pinned lease pair is derived from the granted lease ([5119f25](https://github.com/AZX-PBC-OSS/TaskQ/commit/5119f256fbefafa8c3df0ede422a7276f6cb32de))
* **backend:** add count_active_jobs to Backend protocol and implementations ([429d497](https://github.com/AZX-PBC-OSS/TaskQ/commit/429d497cfafef3ade5280b07a7b9860e3f6a0bed))
* **batch:** add BatchAbortedError and EmptyBatchError exceptions ([fae8b9f](https://github.com/AZX-PBC-OSS/TaskQ/commit/fae8b9fdadc908ff6bb348b7231edd4db91746d5))
* **batch:** add batches table migration ([f75762b](https://github.com/AZX-PBC-OSS/TaskQ/commit/f75762b527ab54e6c0d946e1f03caa5ec6738713))
* **batch:** add BatchFailurePolicy and AbortBatchAfter types ([1501eff](https://github.com/AZX-PBC-OSS/TaskQ/commit/1501effa1f39c4c19a0a201bfde4fc0393489a67))
* **batch:** add BatchRow, BatchCounts, BatchFilter, Backend protocol batch methods ([e2fed4c](https://github.com/AZX-PBC-OSS/TaskQ/commit/e2fed4cecd860f6040abca73cd96573dbb9e0502))
* **batch:** add failure_policy, finalizer, streaming, list_batches to client + facade ([3b111f9](https://github.com/AZX-PBC-OSS/TaskQ/commit/3b111f9b84e999094a9d6860b19e1e8a609661dc))
* **batch:** add InMemoryBackend batch operations + PostgresBackend protocol stubs ([296b1b5](https://github.com/AZX-PBC-OSS/TaskQ/commit/296b1b50328a521d6c58c6e382c554ce93c045ad))
* **batch:** add post-terminal-write batch hook + wait_for_batch safety ([d14ce84](https://github.com/AZX-PBC-OSS/TaskQ/commit/d14ce84f9786f6e0b60df363dd21fc348a6cc25b))
* **batch:** add PostgresBackend batch SQL and methods ([e723026](https://github.com/AZX-PBC-OSS/TaskQ/commit/e72302665ff154264b97e9b98f72c699733a6853))
* **batch:** keyset pagination for list_batches, and validate the queue-name write path ([0725feb](https://github.com/AZX-PBC-OSS/TaskQ/commit/0725feb932026dd67cad21c86feef2049c81a768))
* **batch:** parameterize SubJobEnqueuer.enqueue_batch by result model R ([#866](https://github.com/AZX-PBC-OSS/TaskQ/issues/866)) ([c224b0c](https://github.com/AZX-PBC-OSS/TaskQ/commit/c224b0c0459d763a24a9dfdf7424ada3572e684f))
* **batch:** stale-batch completion sweep + prune old batches in leader ([4b1e34f](https://github.com/AZX-PBC-OSS/TaskQ/commit/4b1e34fcaec7d5fceea3744729792e0867982d4f))
* **batch:** type EnqueueItem and BatchHandle by result model ([#840](https://github.com/AZX-PBC-OSS/TaskQ/issues/840)) ([46d9c76](https://github.com/AZX-PBC-OSS/TaskQ/commit/46d9c76ca5474dd4430d7d79bc3e14eb6e2f31f3))
* **cli,workgroup,worker:** add --di-registry across worker/workgroup/dev and fix early-startup DI scope LIFO teardown ([#928](https://github.com/AZX-PBC-OSS/TaskQ/issues/928)) ([929e3c2](https://github.com/AZX-PBC-OSS/TaskQ/commit/929e3c2296f3f06dbcfc842eb914d56de2d27c33))
* **cli:** doctor compares the platform's stop grace against the worker's worst-case shutdown when the operator supplies it ([8d1d7ea](https://github.com/AZX-PBC-OSS/TaskQ/commit/8d1d7eaa505c2931e36d14f11c264884a9020514))
* **cli:** doctor reports attributed event-loop stalls read from the workers row metadata ([5c243ac](https://github.com/AZX-PBC-OSS/TaskQ/commit/5c243ac205b4187ba3ff94d9bbf674684167e052))
* **client,aad:** add TaskQ Redis DI, explicit enable_redis opt-out, and Entra ID credential ownership options ([#1002](https://github.com/AZX-PBC-OSS/TaskQ/issues/1002)) ([1bfb1cd](https://github.com/AZX-PBC-OSS/TaskQ/commit/1bfb1cd0f05aadad1395eb72f07e80e91167af0f))
* **client,actor,admin,worker:** add ping_redis, ActorRef.with_options, isolated_logging_state, colon tags, host CSP preservation, TimescaleDB DELETE chunk pruning & Tailwind scoping ([#929](https://github.com/AZX-PBC-OSS/TaskQ/issues/929)) ([0ed3ded](https://github.com/AZX-PBC-OSS/TaskQ/commit/0ed3ded80435cd931fc14fc821375a1655f9eef3))
* **client,auth:** add JobHandle.poll_result(), lease-capped ReloadSchedule, and fail-closed credential password validation ([#959](https://github.com/AZX-PBC-OSS/TaskQ/issues/959)) ([91c8579](https://github.com/AZX-PBC-OSS/TaskQ/commit/91c85798911702413d7851be6d13d0935b8f39f7)), closes [#935](https://github.com/AZX-PBC-OSS/TaskQ/issues/935) [#936](https://github.com/AZX-PBC-OSS/TaskQ/issues/936) [#937](https://github.com/AZX-PBC-OSS/TaskQ/issues/937)
* **client,obs:** add failure_policy, finalizer, and SAVEPOINT atomicity parity to SubJobEnqueuer.enqueue_batch ([#905](https://github.com/AZX-PBC-OSS/TaskQ/issues/905)) ([09b3028](https://github.com/AZX-PBC-OSS/TaskQ/commit/09b30284c978e31bd7aaf10b03c3f8a4acacc80b))
* **client,testing,worker:** expose parent_tags, TaskQClient protocol, extended test builders, and worker ready_event ([#940](https://github.com/AZX-PBC-OSS/TaskQ/issues/940)) ([4f36bbc](https://github.com/AZX-PBC-OSS/TaskQ/commit/4f36bbc25bb019ddc468e39c24e8b7407a772998))
* **client,web,cli:** add programmatic settings injection on TaskQ, router factories, and ui serve ([#948](https://github.com/AZX-PBC-OSS/TaskQ/issues/948)) ([7fa66ba](https://github.com/AZX-PBC-OSS/TaskQ/commit/7fa66baf42bbf0b0124060efcc0632bef1a8e9ff))
* **client:** add opt-in lazy_redis_open for owned Redis clients on TaskQ.open() ([#1036](https://github.com/AZX-PBC-OSS/TaskQ/issues/1036)) ([e7609a3](https://github.com/AZX-PBC-OSS/TaskQ/commit/e7609a3b9c8a8ad4a806d7e75d4a91bfbc960031))
* **client:** expose TaskQ.worst_case_close_timeout and document failed-open close idempotency ([#1047](https://github.com/AZX-PBC-OSS/TaskQ/issues/1047)) ([5d30a10](https://github.com/AZX-PBC-OSS/TaskQ/commit/5d30a1060b6f33c936d4b15184fd36253222c7d8))
* **client:** progress_stream replays the row's current snapshot at subscribe — native replay for a fresh consumer ([#682](https://github.com/AZX-PBC-OSS/TaskQ/issues/682)) ([45e5744](https://github.com/AZX-PBC-OSS/TaskQ/commit/45e574455fa04fac74683ad9c4c53b9af4e43224))
* **client:** TaskQ rebuilds a factory-built pool on its ReloadSchedule ([9155787](https://github.com/AZX-PBC-OSS/TaskQ/commit/9155787a0e4a5501dab5d237ba9328ebbe71f9cb))
* **client:** the backpressure read — the submit path's typed saturation signal + the exact parent_id fan-out ledger (LIB-2, [#670](https://github.com/AZX-PBC-OSS/TaskQ/issues/670)) ([3a1c955](https://github.com/AZX-PBC-OSS/TaskQ/commit/3a1c955c9635dcd5aae092f876e4c217aa6d816c))
* **client:** the backpressure read — the typed submit-path saturation signal + the exact parent_id fan-out ledger (LIB-2) ([717f97b](https://github.com/AZX-PBC-OSS/TaskQ/commit/717f97b148601e2457ded3108120a6935a662e98))
* **cli:** migrate up takes --ddl-lock-timeout to set the table-lock wait bound ([10b018e](https://github.com/AZX-PBC-OSS/TaskQ/commit/10b018e3ac74b79bce1e53e3d488ef1e045e5496))
* **cli:** resolve credential providers from the CLI so rotation actually rotates ([5a803f4](https://github.com/AZX-PBC-OSS/TaskQ/commit/5a803f4e25dd67219cf8b0ecbeca8d17a170a6e9))
* **cli:** the operator job write path, the supervisor's rotation story, checksum-drift fail-closed, and the testing surface's production contract ([0b1a61e](https://github.com/AZX-PBC-OSS/TaskQ/commit/0b1a61e4e8de28c391ea244712fa73c6cdef0e4b))
* **cli:** the operator job write path: cancel, retry, cancel-where, events, queues depth ([c8c849c](https://github.com/AZX-PBC-OSS/TaskQ/commit/c8c849c49c8cd83b4e2d3a0e462c99fb07d09eee))
* **config:** route credential providers through dotenvmodel, dedupe literals ([573dc3f](https://github.com/AZX-PBC-OSS/TaskQ/commit/573dc3f45e9c95e8a0c8f60951008c1d77f6dd73))
* **context:** add abort_on exception filter to JobContext.for_each() ([#858](https://github.com/AZX-PBC-OSS/TaskQ/issues/858)) ([77aa907](https://github.com/AZX-PBC-OSS/TaskQ/commit/77aa9070103bb0361ea65cc33639b309fc2c4227))
* **context:** add JobContext.for_each for per-item fault isolation ([#847](https://github.com/AZX-PBC-OSS/TaskQ/issues/847)) ([dbbe581](https://github.com/AZX-PBC-OSS/TaskQ/commit/dbbe58135fb8b353d1f7c1c649f5bae7154ae437))
* **cron,backend,client:** add code-owned schedule convergence, atomic timezone/DST updates, and bounded bulk disable/recover ([#912](https://github.com/AZX-PBC-OSS/TaskQ/issues/912)) ([31cba7e](https://github.com/AZX-PBC-OSS/TaskQ/commit/31cba7e38e6a45a022de26b2b16a8f601bad5992))
* **deps,settings,obs:** raise security floors, reject +driver Postgres DSNs, and adopt tors 0.24.0, dotenvmodel 1.8.0, and containerspec 0.6.0 ([#998](https://github.com/AZX-PBC-OSS/TaskQ/issues/998)) ([6a02a6e](https://github.com/AZX-PBC-OSS/TaskQ/commit/6a02a6e016a16816c0eeda16ddc3eb292f5cefd1))
* **dlq:** add dead-letter queue with trigger capture, always-clone redrive, and paged reads (01.00.48) ([#844](https://github.com/AZX-PBC-OSS/TaskQ/issues/844)) ([7b4fdaf](https://github.com/AZX-PBC-OSS/TaskQ/commit/7b4fdaf9992ab52513e36dfe81af7701c6c9fd6a))
* **dlq:** add formal dead-letter queue client, CLI, Admin UI, observability, and prune sweep ([#855](https://github.com/AZX-PBC-OSS/TaskQ/issues/855)) ([161ab26](https://github.com/AZX-PBC-OSS/TaskQ/commit/161ab26ddaf03fd4ec666d823a5f2418401658a2))
* durable workflow orchestration ([#681](https://github.com/AZX-PBC-OSS/TaskQ/issues/681)) ([5b383f2](https://github.com/AZX-PBC-OSS/TaskQ/commit/5b383f295224d46c80b071ebcbb6e998008984ae))
* **events:** add public resumable lifecycle events API (taskq.events & TaskQ.watch_events) ([#869](https://github.com/AZX-PBC-OSS/TaskQ/issues/869)) ([f2f9233](https://github.com/AZX-PBC-OSS/TaskQ/commit/f2f9233f3b4a73d3dda5a060c141905b846d3158))
* **examples:** the fleet demo — the flagship surfaces walked end to end on real containers ([#646](https://github.com/AZX-PBC-OSS/TaskQ/issues/646)) ([4835abf](https://github.com/AZX-PBC-OSS/TaskQ/commit/4835abff7bfe5d31020d85988470b3355d2ad7f4))
* export missing public API types for 1.0 surface ([e41f49f](https://github.com/AZX-PBC-OSS/TaskQ/commit/e41f49f248ab158836a780f364c73f40e71559dc))
* export OIDCSettings and SAMLSettings from public API surface ([6ab5aac](https://github.com/AZX-PBC-OSS/TaskQ/commit/6ab5aac5007d96bbc60dab229be28ef15da9e0b6))
* fleet-wide queue concurrency cap and KeyedRateLimitRef ([#30](https://github.com/AZX-PBC-OSS/TaskQ/issues/30)) ([b042028](https://github.com/AZX-PBC-OSS/TaskQ/commit/b042028759d171bec96608740fabf9fd6c59cff8))
* forward setup, server_settings, connection_class in pool/conn factories ([2eb7fe4](https://github.com/AZX-PBC-OSS/TaskQ/commit/2eb7fe42c2f159eb2b47a107bdc9a2490959c775))
* **health:** serve probes over HTTP, because ACA has no exec probe type ([ce103e9](https://github.com/AZX-PBC-OSS/TaskQ/commit/ce103e913673f131f4a97f17f807798de3e3cd3a))
* **heartbeat:** the liveness write merges this worker's stall-attribution tally into its row metadata as one jsonb concat ([eae823c](https://github.com/AZX-PBC-OSS/TaskQ/commit/eae823c0047c08f0e186557640ab76fb183c57d4))
* implement cancel_where for InMemoryBackend ([166b53b](https://github.com/AZX-PBC-OSS/TaskQ/commit/166b53bf58bc9a575793327af850961314d5c867))
* implement cancel_where for PostgresBackend + JobsClient/TaskQ ([8c26d77](https://github.com/AZX-PBC-OSS/TaskQ/commit/8c26d77444db33abbe865e0de9e32f950e0af34a))
* implement job handle fetching to avoid multiple calls [#95](https://github.com/AZX-PBC-OSS/TaskQ/issues/95) ([947a0f5](https://github.com/AZX-PBC-OSS/TaskQ/commit/947a0f5b17e6a7364c7d8afa899054506742b99c))
* injectable rate_limit_registry at worker bootstrap with actor-declared collection pass ([6333eae](https://github.com/AZX-PBC-OSS/TaskQ/commit/6333eaea764e63d73299093e1048e130f4843ca9))
* injectable rate_limit_registry for admin app; examples use owned instance ([309c0bf](https://github.com/AZX-PBC-OSS/TaskQ/commit/309c0bf43b963a566b78a07547b332f14eba1a85))
* **leader:** unserved queues are visible — live-worker gauge, liveness-filtered stranded detector, reason label, two alerts ([7a18e76](https://github.com/AZX-PBC-OSS/TaskQ/commit/7a18e765bd6f7bff3c94c59774cabf14550d880c))
* make crash-reclamation observable via a fleet-wide event cursor ([#25](https://github.com/AZX-PBC-OSS/TaskQ/issues/25)) ([db16364](https://github.com/AZX-PBC-OSS/TaskQ/commit/db163640e453b2c5c13b7ead270574f660b426de))
* **migrate,testing:** add schema_status readiness helper and InMemoryBackend actor registration parity ([#903](https://github.com/AZX-PBC-OSS/TaskQ/issues/903)) ([f5bffca](https://github.com/AZX-PBC-OSS/TaskQ/commit/f5bffca8bc49407529aff3fe3489b93f95798ed7))
* **migrate:** accept pg_provider and close_pg_provider on apply_pending_locked ([#1045](https://github.com/AZX-PBC-OSS/TaskQ/issues/1045)) ([1b35298](https://github.com/AZX-PBC-OSS/TaskQ/commit/1b35298103d611d002135bc432bd0f653a5194b0))
* **migrate:** cache bundled migration discovery and expose pure evaluate_schema_status() ([#950](https://github.com/AZX-PBC-OSS/TaskQ/issues/950)) ([6906aa4](https://github.com/AZX-PBC-OSS/TaskQ/commit/6906aa4eee86cb095fc411fe9279856b5600e8f8))
* **migrate:** emit migration-starting INFO event and add on_migration_start hook ([#930](https://github.com/AZX-PBC-OSS/TaskQ/issues/930)) ([7838d3a](https://github.com/AZX-PBC-OSS/TaskQ/commit/7838d3aa506d891461d28d1fe0172a4bf71ca301))
* **migrate:** let migrations opt out of the transaction wrapper ([879813b](https://github.com/AZX-PBC-OSS/TaskQ/commit/879813b7fbef3b36b460be11c94bce2562c58ffb)), closes [#29](https://github.com/AZX-PBC-OSS/TaskQ/issues/29)
* **migrate:** support non-transactional CREATE/DROP INDEX CONCURRENTLY migrations ([#921](https://github.com/AZX-PBC-OSS/TaskQ/issues/921)) ([c93d52d](https://github.com/AZX-PBC-OSS/TaskQ/commit/c93d52d35104a475eb8cacf0f3048dc9934446e0))
* **obs,dispatch:** the MVCC-horizon hygiene pair — the claim-latency degradation predictor (default-on) + the opt-in claim cursor (measured scope) ([3c594b7](https://github.com/AZX-PBC-OSS/TaskQ/commit/3c594b7af59c5dc715207f067122fde7056880a8))
* **obs,dispatch:** the MVCC-horizon hygiene pair — the degradation-ratio predictor (default-on) + the opt-in claim cursor ([5af0efa](https://github.com/AZX-PBC-OSS/TaskQ/commit/5af0efa8c1a774ea8954501a92302d9a451aab74))
* **obs:** attempt-failure and abandonment counters; a released row is consumed as scheduled ([9d78088](https://github.com/AZX-PBC-OSS/TaskQ/commit/9d78088ce42e85b474029d20e4ad6290014f08f5))
* **obs:** job timeout counter by kind; process duration carries the attempt outcome ([b08bfc9](https://github.com/AZX-PBC-OSS/TaskQ/commit/b08bfc903411f84690d148ff06bcd51cdbf13d45))
* **obs:** oldest running age per actor ([13ee4a9](https://github.com/AZX-PBC-OSS/TaskQ/commit/13ee4a9555317375bce9aa45f529e604f2e0c9ef))
* **obs:** queue-wait histogram per actor and queue ([927b949](https://github.com/AZX-PBC-OSS/TaskQ/commit/927b949d341da2bbfaf59b541d1e9a33872fbfd5))
* **obs:** the expired-locks sweep splits reclaimed rows per actor and disposition, the actors failure view takes a window, and running rows show their live span ([#230](https://github.com/AZX-PBC-OSS/TaskQ/issues/230)) ([4f60846](https://github.com/AZX-PBC-OSS/TaskQ/commit/4f60846409888d13219c375a499973a6ddf84550))
* **obs:** the operator's blind spots — the retry-ladder, the bucket states, the SSE health, the executing-side cancels ([#669](https://github.com/AZX-PBC-OSS/TaskQ/issues/669)) ([b0504fb](https://github.com/AZX-PBC-OSS/TaskQ/commit/b0504fb244f439592eefa4ebf810ef97487e67e9))
* **obs:** the worker CLI installs SDK exporters from the standard OTel environment ([ef28654](https://github.com/AZX-PBC-OSS/TaskQ/commit/ef28654a75c0f5ff60dea8f047c6ca1e2d9ee943))
* **obs:** worker capacity gauges and a per-actor running-jobs gauge ([4c7786c](https://github.com/AZX-PBC-OSS/TaskQ/commit/4c7786c462294d5fcf1f19b48adc721fd4dfb05d))
* ops & adoption guide, new_uuid export, max_retry_backoff wiring ([#119](https://github.com/AZX-PBC-OSS/TaskQ/issues/119)) ([9157b31](https://github.com/AZX-PBC-OSS/TaskQ/commit/9157b31869335c9f848c1d3c4139db2b14c3d106))
* optional TimescaleDB hypertables for retention and metrics ([183fd76](https://github.com/AZX-PBC-OSS/TaskQ/commit/183fd767af1b9fe14b1315c0a01ba971ef0ba723))
* per-worker rate-limit registry in leader sweeps; de-gate keyed eviction ([4244b00](https://github.com/AZX-PBC-OSS/TaskQ/commit/4244b0031625c072cee60f0df63be676fa363a47))
* PG-backed multi-status pagination parity test, docstring clarifications ([04df2bd](https://github.com/AZX-PBC-OSS/TaskQ/commit/04df2bd116e21343bf8aadb3f036bf3286deee52))
* **pg:** PostgreSQL 18.6+ baseline, PG 19 capability support, and asyncpg 0.32 ([#797](https://github.com/AZX-PBC-OSS/TaskQ/issues/797)) ([630b586](https://github.com/AZX-PBC-OSS/TaskQ/commit/630b586099e7957d92c319e27665ea00f01f4d02))
* **progress:** add root-tree fan-out progress streaming (include_children=True) ([#939](https://github.com/AZX-PBC-OSS/TaskQ/issues/939)) ([ad6a963](https://github.com/AZX-PBC-OSS/TaskQ/commit/ad6a963013095dea32ad5491d9daaf1d25ee8c57)), closes [#900](https://github.com/AZX-PBC-OSS/TaskQ/issues/900)
* **prometheus:** abandoned alert reads the abandonment counter; retry-rate alert; failed-rate alert named for what it measures ([321fcbe](https://github.com/AZX-PBC-OSS/TaskQ/commit/321fcbe66dc107385c003f1a34aca53e9c945104))
* **queue:** add SQL-authoritative per-queue pause/resume and control-channel wake (01.00.49) ([#846](https://github.com/AZX-PBC-OSS/TaskQ/issues/846)) ([7d886b6](https://github.com/AZX-PBC-OSS/TaskQ/commit/7d886b60410fce5259c863547defc291b3cb7cc9))
* **queue:** live max_concurrent updates with DB-authoritative draining slots (01.00.50) ([#865](https://github.com/AZX-PBC-OSS/TaskQ/issues/865)) ([d5da116](https://github.com/AZX-PBC-OSS/TaskQ/commit/d5da116e39a24e1a5ad96d5a6fc5fd1511401561))
* **queues:** make queue mode configurable so fairness_key is not a no-op ([0e4d36a](https://github.com/AZX-PBC-OSS/TaskQ/commit/0e4d36ad98555a7773cad9492bac7aa0cdb308ba))
* **queues:** strict queue-name validation — TASKQ_QUEUES_STRICT (LIB-3, [#671](https://github.com/AZX-PBC-OSS/TaskQ/issues/671)) ([#673](https://github.com/AZX-PBC-OSS/TaskQ/issues/673)) ([49b894d](https://github.com/AZX-PBC-OSS/TaskQ/commit/49b894d0520fff5baa1e2801ade8566afba09663))
* **ratelimit:** add per-job variable cost for keyed rate limits ([#845](https://github.com/AZX-PBC-OSS/TaskQ/issues/845)) ([b44a018](https://github.com/AZX-PBC-OSS/TaskQ/commit/b44a018018e113535930b0bbc5f67336b84790bd))
* **ratelimit:** make payload_type required, add .typed() to both keyed refs ([a3013fb](https://github.com/AZX-PBC-OSS/TaskQ/commit/a3013fbfaa03b00f975504e27760cd7519a85719))
* **ratelimit:** validate payloads to BaseModel before key_fn in registry ([88c4c08](https://github.com/AZX-PBC-OSS/TaskQ/commit/88c4c08bf7b4cda8cc6d13eeba5b344aa132de6d))
* **redis:** single-point client construction with resilience defaults ([#647](https://github.com/AZX-PBC-OSS/TaskQ/issues/647)) ([0c6d908](https://github.com/AZX-PBC-OSS/TaskQ/commit/0c6d90887280aba4d1d8b4503f49b6abff1cae08))
* **retry:** add max_rate_limited_attempts ceiling to rate-limit classifier ([#863](https://github.com/AZX-PBC-OSS/TaskQ/issues/863)) ([8ce69d6](https://github.com/AZX-PBC-OSS/TaskQ/commit/8ce69d63bca020a4e15c5053a4cd0ad4a78f7c84))
* **retry:** compose_retry_classifiers + rate_limit_aware_classifier ([#656](https://github.com/AZX-PBC-OSS/TaskQ/issues/656)) ([bbd64b3](https://github.com/AZX-PBC-OSS/TaskQ/commit/bbd64b3d9b6529389b0d579933b2618787b4e9bf))
* **retry:** the rate-limit built-in's claim kind is configurable ([#659](https://github.com/AZX-PBC-OSS/TaskQ/issues/659)) ([91497e9](https://github.com/AZX-PBC-OSS/TaskQ/commit/91497e9d499f2caf5861a92d180734d524efcd92))
* scope idempotency_key uniqueness via idempotency_scope ([#27](https://github.com/AZX-PBC-OSS/TaskQ/issues/27)) ([c27e702](https://github.com/AZX-PBC-OSS/TaskQ/commit/c27e70295b99e2314bc8e46b4cbafe6b73d36def))
* **settings,obs,doctor:** adopt dotenvmodel 1.10 and tors 0.25 ([#1042](https://github.com/AZX-PBC-OSS/TaskQ/issues/1042)) ([348a418](https://github.com/AZX-PBC-OSS/TaskQ/commit/348a4188f228e5bfdd7dc12eec2e98a778666eb4))
* **settings:** add idle drain mode fields to WorkerSettings ([28285a4](https://github.com/AZX-PBC-OSS/TaskQ/commit/28285a4f3fbd0c15efaf066859f47b021422bf49))
* **settings:** OTel exporter auto-configuration switch and an opt-in worker metrics port ([e7b9b16](https://github.com/AZX-PBC-OSS/TaskQ/commit/e7b9b16f3f054b80fdb433e2d98939bf1ac3f03c))
* **settings:** restrict PostgreSQL DSN fields to libpq schemes via LibpqPostgresDsn ([#1050](https://github.com/AZX-PBC-OSS/TaskQ/issues/1050)) ([f82a5db](https://github.com/AZX-PBC-OSS/TaskQ/commit/f82a5db7066c0003aaed0659ced6111594b95fff))
* taskq doctor gains the operational-insight finding families - STARVED, OVERPROVISIONED, SLOW DRAIN, CRON LAG (union with main) ([#587](https://github.com/AZX-PBC-OSS/TaskQ/issues/587)) ([90c3f4b](https://github.com/AZX-PBC-OSS/TaskQ/commit/90c3f4bd554e6e6c3cbed6068e9c705568462fa4))
* taskq insights - the operator's terminal surface for wait, balance, drain, and the cron fan-out ledger ([#565](https://github.com/AZX-PBC-OSS/TaskQ/issues/565)) ([059ef1f](https://github.com/AZX-PBC-OSS/TaskQ/commit/059ef1f2f29d83bda9c4cd5d24fd511295de3950))
* **testing,obs,di:** bound wait helpers with asyncio.timeout_at, add OTel registry, support ActorRef seeding, and export di_test_harness ([#1001](https://github.com/AZX-PBC-OSS/TaskQ/issues/1001)) ([b91a108](https://github.com/AZX-PBC-OSS/TaskQ/commit/b91a10823da848f9c173e9b4ae8213d7874d6255))
* **testing.template:** add phase filtering, least-privilege roles, template chaining, scratch cloning, and drop diagnostics ([#889](https://github.com/AZX-PBC-OSS/TaskQ/issues/889)) ([b9b76fa](https://github.com/AZX-PBC-OSS/TaskQ/commit/b9b76fa76de31dc90eac008012ea24d001bb563c))
* **testing:** accept actors on PostgreSQL template-database helpers ([#1033](https://github.com/AZX-PBC-OSS/TaskQ/issues/1033)) ([88581d2](https://github.com/AZX-PBC-OSS/TaskQ/commit/88581d2d92ecd569af406cace698f736fdded933))
* **testing:** add fingerprinted PostgreSQL template-database helper (taskq.testing.template) ([5d4046b](https://github.com/AZX-PBC-OSS/TaskQ/commit/5d4046beb5f38c71f1581f5e9a2a650e11cf55e5))
* **testing:** hermetic dotfiles, strict-mode fixtures, health-sock helper, bind retries ([801095c](https://github.com/AZX-PBC-OSS/TaskQ/commit/801095c504b519f5b98e7d5a2d19551a0e52ae96))
* **testing:** subclass production JobContext in taskq.testing.JobContext and re-export assertion helpers ([#960](https://github.com/AZX-PBC-OSS/TaskQ/issues/960)) ([480b757](https://github.com/AZX-PBC-OSS/TaskQ/commit/480b757ae68d11fd7f5b89940e5449a344806b86)), closes [#942](https://github.com/AZX-PBC-OSS/TaskQ/issues/942) [#943](https://github.com/AZX-PBC-OSS/TaskQ/issues/943)
* **testing:** support actor, queue, progress_state, and progress_seq on running-job helpers ([#1049](https://github.com/AZX-PBC-OSS/TaskQ/issues/1049)) ([0b8d8e7](https://github.com/AZX-PBC-OSS/TaskQ/commit/0b8d8e7da3203b5fa164393e9f96547e0d18b8e5))
* the /insights dashboard page - the operational picture rendered, badges only where the fleet is pathological ([#567](https://github.com/AZX-PBC-OSS/TaskQ/issues/567)) ([4cad898](https://github.com/AZX-PBC-OSS/TaskQ/commit/4cad8987baf0f1e57e2f5ebd4841543cf25d102c))
* the actor boundary refuses lossy float constraints; scaling and version pins ([0f1c7e1](https://github.com/AZX-PBC-OSS/TaskQ/commit/0f1c7e12ae3ccb73bfca73abb31a6d5111ea400e))
* the actor boundary refuses lossy float constraints; the NUL scan's linearity and the version surface are pinned ([80ac57d](https://github.com/AZX-PBC-OSS/TaskQ/commit/80ac57d978c24d2d2cd34519af81cd75f40e509b))
* the graceful resign broadcasts the vacancy; followers elect proactively with the composed stopping refusal ([#519](https://github.com/AZX-PBC-OSS/TaskQ/issues/519)) ([f1cba81](https://github.com/AZX-PBC-OSS/TaskQ/commit/f1cba81e9a10c7503db6164a0be9b1d5161c8d8c))
* the operational-event verbosity knob - TASKQ_LOG_EVENTS_LEVEL (info|warning|off|debug), the durable ledger untouched, the duplicate stream made optional ([#588](https://github.com/AZX-PBC-OSS/TaskQ/issues/588)) ([c27f490](https://github.com/AZX-PBC-OSS/TaskQ/commit/c27f49070e40f17d698ab64e1673d2a1d66f1b99))
* the operational-insights SQL layer - wait distributions, imbalance, overprovisioning, drain estimates, and the cron fan-out ledger ([#561](https://github.com/AZX-PBC-OSS/TaskQ/issues/561)) ([07e3664](https://github.com/AZX-PBC-OSS/TaskQ/commit/07e36640e1e6c312a50085f0e38812906921dcd4))
* the runaway fan-out detection primitive - every dropped cron slot counts, lags, and alerts ([#563](https://github.com/AZX-PBC-OSS/TaskQ/issues/563)) ([9271e10](https://github.com/AZX-PBC-OSS/TaskQ/commit/9271e101289840d7e66317795cf8c56128107bc2))
* the scale campaign - the archive walk stops being quadratic, the cursor predicate seeks again, and the depth curves are measured and committed ([#564](https://github.com/AZX-PBC-OSS/TaskQ/issues/564)) ([553910f](https://github.com/AZX-PBC-OSS/TaskQ/commit/553910f99b690eb192e1595de70727c92fdecc3e))
* the scaling-operator contract - the stable metric surface, the decision table, and the versioned insights SQL contract a dynamic operator will consume ([#566](https://github.com/AZX-PBC-OSS/TaskQ/issues/566)) ([314c6c5](https://github.com/AZX-PBC-OSS/TaskQ/commit/314c6c52c53b5fe36f7903a3e5931e3156f00ef7))
* the TimescaleDB lifecycle completes - the policy floor, the disable mirror, the columnstore adopt, and the standing-up proofs ([#548](https://github.com/AZX-PBC-OSS/TaskQ/issues/548)) ([b7aa216](https://github.com/AZX-PBC-OSS/TaskQ/commit/b7aa216a63356de7f0f4361072ec18a77f51c22f))
* the TimescaleDB lifecycle completes - the policy floor, the disable mirror, the columnstore adopt, and the standing-up proofs ([#552](https://github.com/AZX-PBC-OSS/TaskQ/issues/552)) ([635a3ff](https://github.com/AZX-PBC-OSS/TaskQ/commit/635a3fff9b28fff3815214f2186ea097794f54f3))
* the worker's loop-idle and windowed stall signals, and the per-attempt due_at stamp the wait analytics need ([#562](https://github.com/AZX-PBC-OSS/TaskQ/issues/562)) ([fc9cf30](https://github.com/AZX-PBC-OSS/TaskQ/commit/fc9cf300ae5f0102c51ad09f37d37a32f7de8536))
* tors rev'd to 0.15.0 - the parked ADOPT lands, the secrets pre-pass adopts the new scrub family ([#545](https://github.com/AZX-PBC-OSS/TaskQ/issues/545)) ([466940f](https://github.com/AZX-PBC-OSS/TaskQ/commit/466940ff7cf4774dd1cd73ae94c2db155659d335))
* two-tier loop-lag watchdog, lease invariant, merge fallout fixes ([a48a17b](https://github.com/AZX-PBC-OSS/TaskQ/commit/a48a17b3b33ca516852fa0ff5c2125e7053ad4eb))
* **ui:** taskq ui serve rebuilds its admin pool on SIGHUP and on the lease-derived schedule ([7ca9fee](https://github.com/AZX-PBC-OSS/TaskQ/commit/7ca9feebb89bdec92f0cc3cf9ead6d156153ccad))
* unify time on the database clock across enqueue, cron, ratelimit ([1ab2340](https://github.com/AZX-PBC-OSS/TaskQ/commit/1ab234030de478f512a1a6dd962c9261c85b617f))
* **watchdog:** event-loop lag histogram; the watchdog instrument family documented ([e147898](https://github.com/AZX-PBC-OSS/TaskQ/commit/e147898d01681e9ef022ba42f092efd9fd8b4636))
* **web-admin,backend:** add operator snooze, capped bulk cancel, and live standalone UI backend wiring ([#1046](https://github.com/AZX-PBC-OSS/TaskQ/issues/1046)) ([1c62433](https://github.com/AZX-PBC-OSS/TaskQ/commit/1c624337e8dd91fc74205d1a96c3f7e8120cd7af))
* **web-admin,client:** add stream_pool isolation, deferred/client wiring, public CSRF helpers, and reliability fixes ([#906](https://github.com/AZX-PBC-OSS/TaskQ/issues/906)) ([6edff86](https://github.com/AZX-PBC-OSS/TaskQ/commit/6edff86bb79a5f23d2afabb4f1fa0e1e1139259e))
* **web-admin,progress:** export AdminPoolUnavailableError and allow dedicated admin pg_pool override alongside client= ([#1026](https://github.com/AZX-PBC-OSS/TaskQ/issues/1026)) ([484e2b6](https://github.com/AZX-PBC-OSS/TaskQ/commit/484e2b69fac7777bb461ccf0dd95a065c4b0d709))
* **web-admin:** export UI_POOL_MAX for connection-budget tooling ([#1018](https://github.com/AZX-PBC-OSS/TaskQ/issues/1018)) ([79e9abc](https://github.com/AZX-PBC-OSS/TaskQ/commit/79e9abcf5821069a55cfc32e5d6cd42ffe70483c)), closes [#994](https://github.com/AZX-PBC-OSS/TaskQ/issues/994)
* **web-admin:** isolate static assets, harden error pages, add embedded-host auth rerouting, return 403 for SSO group mismatch, and share /history status combobox ([#961](https://github.com/AZX-PBC-OSS/TaskQ/issues/961)) ([bf76c65](https://github.com/AZX-PBC-OSS/TaskQ/commit/bf76c6516745c81fecbc86b38d0208f2738702fa)), closes [#954](https://github.com/AZX-PBC-OSS/TaskQ/issues/954)
* **web-admin:** symmetric admin teardown, testing prune helper, cron orphan pruning, and public OTel span processor ([#958](https://github.com/AZX-PBC-OSS/TaskQ/issues/958)) ([83737ac](https://github.com/AZX-PBC-OSS/TaskQ/commit/83737ac462e63c7a2875eadc3df5292445a52dd4)), closes [#932](https://github.com/AZX-PBC-OSS/TaskQ/issues/932) [#933](https://github.com/AZX-PBC-OSS/TaskQ/issues/933) [#934](https://github.com/AZX-PBC-OSS/TaskQ/issues/934) [#938](https://github.com/AZX-PBC-OSS/TaskQ/issues/938)
* **web.progress:** add per-job authorize_job hook and heartbeat-bounded mid-stream rechecks ([#908](https://github.com/AZX-PBC-OSS/TaskQ/issues/908)) ([cf45709](https://github.com/AZX-PBC-OSS/TaskQ/commit/cf4570986d2cf2bcdbb6cf254f7999090fd65f4f))
* **web.progress:** follow rotated Redis and PostgreSQL resources in active SSE streams and add client= wiring ([#1030](https://github.com/AZX-PBC-OSS/TaskQ/issues/1030)) ([6a5c6d8](https://github.com/AZX-PBC-OSS/TaskQ/commit/6a5c6d8abb647320c49e90d4725462352860ae1e))
* **web:** add Admin UI error_class triage filters, worker liveness/detail page, and 01.00.51 triage indexes ([#870](https://github.com/AZX-PBC-OSS/TaskQ/issues/870)) ([5d3b4af](https://github.com/AZX-PBC-OSS/TaskQ/commit/5d3b4af8aec373ec3cacc1f70d49a93be094b7eb))
* **web:** the actors page shows per-actor executor stats and the history stats endpoint shares the aggregate read ([bb5686d](https://github.com/AZX-PBC-OSS/TaskQ/commit/bb5686d97a0c6cc9893a450cdb1587007af6e19d))
* **web:** the admin serves a batches overview and the nav links history and batches ([e59bb02](https://github.com/AZX-PBC-OSS/TaskQ/commit/e59bb027bd0ad30fa6dd83798e0db827a0264735))
* **web:** the jobs list sorts by started_at so an operator can page the longest-running jobs first ([e2d7477](https://github.com/AZX-PBC-OSS/TaskQ/commit/e2d747714d775deaf5318886388ccfbccaf3329a))
* **web:** the queues page shows per-queue live workers and stranded rows ([4889463](https://github.com/AZX-PBC-OSS/TaskQ/commit/4889463b761117f6a8be16c9ccae18fdd3eaea84))
* **web:** the workers overview renders the stall hotspots tally from the row metadata ([8d4a5fb](https://github.com/AZX-PBC-OSS/TaskQ/commit/8d4a5fbed455ce95664efd2c0b8cc1affa9ff637))
* **web:** the workers overview shows running jobs against the registered max and the loop-stall attribution counter is registered ([f30fea5](https://github.com/AZX-PBC-OSS/TaskQ/commit/f30fea5ae327cca41ad82d1aad409dd4a93eb1ff))
* widen JobFilter.status to accept multiple statuses, add active meta-filter ([e863850](https://github.com/AZX-PBC-OSS/TaskQ/commit/e863850c47fed6a9822a4e1b45b5544f6cee6fef)), closes [#22](https://github.com/AZX-PBC-OSS/TaskQ/issues/22)
* widen JobFilter.status to accept multiple statuses, add active meta-filter ([#28](https://github.com/AZX-PBC-OSS/TaskQ/issues/28)) ([c5ea971](https://github.com/AZX-PBC-OSS/TaskQ/commit/c5ea9716991fbf081f3fd6d41df46508a45510a9))
* **worker,client,auth:** harden credential factories, Redis DI sharing, transactional enqueue, and least-privilege worker controls ([#882](https://github.com/AZX-PBC-OSS/TaskQ/issues/882)) ([dbfcde2](https://github.com/AZX-PBC-OSS/TaskQ/commit/dbfcde2802c4bb5f4e7ee694a1f802cb555a31e0))
* **worker:** add capacity_owner opt-in for code-owned capacity sync ([#697](https://github.com/AZX-PBC-OSS/TaskQ/issues/697)) ([8283814](https://github.com/AZX-PBC-OSS/TaskQ/commit/828381485434350ca1d62906ce48ec19df562c29))
* **worker:** add drain_failures counter to WorkerDeps ([dbda072](https://github.com/AZX-PBC-OSS/TaskQ/commit/dbda072c80ec5ee7dd0a97ad4d62823a02a4c08b))
* **worker:** add opt-in strict worker boot guards and rolling-shrink-safe slot verification ([#947](https://github.com/AZX-PBC-OSS/TaskQ/issues/947)) ([dbc899e](https://github.com/AZX-PBC-OSS/TaskQ/commit/dbc899ed0093a595b44b43d32120c452e58af417))
* **worker:** add per-queue reserved slots, elastic DRR budgeted dispatch, and code-owned capacity convergence ([#907](https://github.com/AZX-PBC-OSS/TaskQ/issues/907)) ([ac95cb1](https://github.com/AZX-PBC-OSS/TaskQ/commit/ac95cb1c0a1349c4d9e1fd5bbc58512ca0c55dc2))
* **worker:** add pre-warmed process isolation pool for sync actors ([#922](https://github.com/AZX-PBC-OSS/TaskQ/issues/922)) ([f595225](https://github.com/AZX-PBC-OSS/TaskQ/commit/f595225adf53b235b7da3f050f6e421b113a77f0))
* **worker:** implement drain monitor loop in drain.py ([83bd758](https://github.com/AZX-PBC-OSS/TaskQ/commit/83bd7589eec1badb149dc66c251f69d34e0fd7a0))
* **worker:** record attempt failures at the failure handlers and abandonment at the abandon write ([6eb38aa](https://github.com/AZX-PBC-OSS/TaskQ/commit/6eb38aa641bfe0ba138362c9d2d5987bcaf9f3a0))
* **worker:** record job timeouts at the handler arms and label process duration with the outcome ([ed9941c](https://github.com/AZX-PBC-OSS/TaskQ/commit/ed9941ce8952819d6fed6a2fb254cdfaeb5dfe5a))
* **worker:** record the queue wait at dispatch from the claimed row ([c389c7c](https://github.com/AZX-PBC-OSS/TaskQ/commit/c389c7c5c59cd2c5fd6c2f85ae75e32b29315843))
* **worker:** return AttemptOutcome from dispatch_one_job, increment drain_failures ([9cf20e7](https://github.com/AZX-PBC-OSS/TaskQ/commit/9cf20e72fbcd5fd41db0645ab63006a398c2bc5e))
* **worker:** the lag watchdog attributes event-loop stalls to the actor holding the interpreter and classifies them blocking-call or gil-held ([6f6fd80](https://github.com/AZX-PBC-OSS/TaskQ/commit/6f6fd800a2c09f3e829a01baef0b3644c066a706))
* **worker:** the reload coordinator derives its timer from the granted lease ([f423191](https://github.com/AZX-PBC-OSS/TaskQ/commit/f423191649b10179446894a5f5ffeacf9050e1a0))
* **worker:** wire until_idle through _main/worker_main + CLI --until-idle ([ac569e0](https://github.com/AZX-PBC-OSS/TaskQ/commit/ac569e0668d1ea0bc5382ca11646aabc59f3a5bf))
* **workflows:** [#716](https://github.com/AZX-PBC-OSS/TaskQ/issues/716) chain policy, bounded retry, capability guard, durable terminal effects ([#727](https://github.com/AZX-PBC-OSS/TaskQ/issues/727)) ([4441dd6](https://github.com/AZX-PBC-OSS/TaskQ/commit/4441dd642fbd47501d2830eba3622869551d68d5))
* **workflows:** add max_active_runs admission, unique_for windowed dedupe, and run-level on_terminal hook ([#835](https://github.com/AZX-PBC-OSS/TaskQ/issues/835)) ([9e71613](https://github.com/AZX-PBC-OSS/TaskQ/commit/9e71613072eeadbd1451508e29b418b526a2478c))
* **workflows:** add priority to workflow enqueues ([#698](https://github.com/AZX-PBC-OSS/TaskQ/issues/698)) ([2a9c3c0](https://github.com/AZX-PBC-OSS/TaskQ/commit/2a9c3c0aa758460455cc6159f3290ef2d5bb55fb))
* **workflows:** add run-scoped workflow strict exclusion (run_reservations) ([#816](https://github.com/AZX-PBC-OSS/TaskQ/issues/816)) ([2b9a8c1](https://github.com/AZX-PBC-OSS/TaskQ/commit/2b9a8c130774c85503b01b4b8de8cb25ae768ee0))
* **workflows:** add transaction-joining emit and all-emitted chain barrier ([#824](https://github.com/AZX-PBC-OSS/TaskQ/issues/824)) ([a507098](https://github.com/AZX-PBC-OSS/TaskQ/commit/a507098a0227b2c814800b2c7171b04a579f57e7))
* **workflows:** add worker-scoped deps_factory for loop-bound dependencies ([#719](https://github.com/AZX-PBC-OSS/TaskQ/issues/719)) ([#794](https://github.com/AZX-PBC-OSS/TaskQ/issues/794)) ([ffb295e](https://github.com/AZX-PBC-OSS/TaskQ/commit/ffb295e8249abc7bab59034737ed8383430e7016))
* **workflows:** adoption hardening ([99e9a7d](https://github.com/AZX-PBC-OSS/TaskQ/commit/99e9a7d0e8ad972eabf385b14236b0b39e1b4f87))
* **workflows:** adoption hardening ([#715](https://github.com/AZX-PBC-OSS/TaskQ/issues/715)) ([99e9a7d](https://github.com/AZX-PBC-OSS/TaskQ/commit/99e9a7d0e8ad972eabf385b14236b0b39e1b4f87))
* **workflows:** expose StepContext cancellation state and cancel_origin parity ([#720](https://github.com/AZX-PBC-OSS/TaskQ/issues/720)) ([#795](https://github.com/AZX-PBC-OSS/TaskQ/issues/795)) ([cf6912f](https://github.com/AZX-PBC-OSS/TaskQ/commit/cf6912f2592a5a178bd805194a0f9eb28dd7d29b))
* **workflows:** honor Snooze/RetryAfter body signals on wf steps ([#702](https://github.com/AZX-PBC-OSS/TaskQ/issues/702)) ([90944e8](https://github.com/AZX-PBC-OSS/TaskQ/commit/90944e8b6e9ddac550e948c524c443472faef099))
* **workflows:** per-run fairness cohorts, keyed capacity limits, verified scenario grounds, and the reliability and documentation cures ([#713](https://github.com/AZX-PBC-OSS/TaskQ/issues/713)) ([ca3cca6](https://github.com/AZX-PBC-OSS/TaskQ/commit/ca3cca6b498b7f6672cfe3d19eee4436cbe227ba))
* **workflows:** record identity is no longer capped by a smallint map_index ([#717](https://github.com/AZX-PBC-OSS/TaskQ/issues/717)) ([#737](https://github.com/AZX-PBC-OSS/TaskQ/issues/737)) ([ffcb61f](https://github.com/AZX-PBC-OSS/TaskQ/commit/ffcb61fb37d63e2bb1f96314e8d76fa097b1a7f8))
* **workflows:** start_to_close, wf telemetry spans, and the integrated quality cures ([#707](https://github.com/AZX-PBC-OSS/TaskQ/issues/707)) ([d31f0b2](https://github.com/AZX-PBC-OSS/TaskQ/commit/d31f0b25840dbd37a9f6e0bd08408d19dbcdc84a))
* **workflows:** the capacity surface, the retention arms, and the admin's flow support — the consumers' blockers cured, three red-team rounds landed ([#693](https://github.com/AZX-PBC-OSS/TaskQ/issues/693)) ([f71763d](https://github.com/AZX-PBC-OSS/TaskQ/commit/f71763df129d724859acf7253a7c05a52c161a69))
* **workflows:** the strict gate's app-declared face — WorkflowApp(queues_strict=True) ([#695](https://github.com/AZX-PBC-OSS/TaskQ/issues/695)) ([ce94e13](https://github.com/AZX-PBC-OSS/TaskQ/commit/ce94e138c91b1fa16b6f55daa2175bbe410916b7))


### Bug Fixes

* 01.00.05_01 returns to its released bytes - the manifest is not a knob; prod's ledger and the release population agree again ([#593](https://github.com/AZX-PBC-OSS/TaskQ/issues/593)) ([e3696f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/e3696f1a85ed629deb671ab6a23e978ecfd2ba2a))
* a bare string queue list is one queue, not twenty characters; the wake listener's module docstring names the payload contract ([cb3dd85](https://github.com/AZX-PBC-OSS/TaskQ/commit/cb3dd85a91dadd8bc48a383ed1556d3cf411239c))
* a batch completion delayed by an in-flight append no longer aborts the caller's transaction ([d68647f](https://github.com/AZX-PBC-OSS/TaskQ/commit/d68647f5e211375ebf2e48fd41311fc8a9b6e0c6))
* a batch counter write skips its count instead of parking behind a held batches row ([8954064](https://github.com/AZX-PBC-OSS/TaskQ/commit/89540646f0e004ed818cdd424bdeb4f22a3229d5))
* a budget cut that detaches the abandon drain's write still delivers the cancellation ([#472](https://github.com/AZX-PBC-OSS/TaskQ/issues/472)) ([f83d668](https://github.com/AZX-PBC-OSS/TaskQ/commit/f83d668b4242835123c593825ecf98a8e10e2145))
* a COPY-enqueued batch wakes the fleet only for rows it made runnable ([9de360e](https://github.com/AZX-PBC-OSS/TaskQ/commit/9de360e098fa4297d5d2e609cdd2a856f9e55c7a))
* a delivered cancellation is never weather - the ratelimit retry's conversion guard ([#541](https://github.com/AZX-PBC-OSS/TaskQ/issues/541)) ([a0b1525](https://github.com/AZX-PBC-OSS/TaskQ/commit/a0b15253cf4129bb11dd3a4906cc44f507f4c0ae))
* a discarded progress message or a vanished job row is logged with its job id ([bbc1f93](https://github.com/AZX-PBC-OSS/TaskQ/commit/bbc1f9388bf8e503aa7a2d095623cd10d4719604))
* a factory's sys.exit() kills the worker - the typed carrier reaches every resolution seam ([#550](https://github.com/AZX-PBC-OSS/TaskQ/issues/550)) ([d5c605d](https://github.com/AZX-PBC-OSS/TaskQ/commit/d5c605d3f806754b34116f6a18cb3a112d06a9dd))
* a failed admin clock-offset probe is reported once per back-off window ([b4bf040](https://github.com/AZX-PBC-OSS/TaskQ/commit/b4bf04019f1ad34dac2ceceeefcc774be1df859d))
* a member insert refuses a terminal batch row ([#410](https://github.com/AZX-PBC-OSS/TaskQ/issues/410)) ([94fd622](https://github.com/AZX-PBC-OSS/TaskQ/commit/94fd6228997c070c0153e0fc7d2478f86005f330))
* a misscoped ErrorReporter fails worker startup with a DIError, pinned through the real bootstrap ([ab12ab1](https://github.com/AZX-PBC-OSS/TaskQ/commit/ab12ab10247a5f9298d13cc2c43932503e402439))
* a panic-grade actor exception is an attempt outcome, not worker death ([#399](https://github.com/AZX-PBC-OSS/TaskQ/issues/399)) ([dd0d391](https://github.com/AZX-PBC-OSS/TaskQ/commit/dd0d391fe6f7640f6a0770292b159ea263c82122))
* a phase-2 forced cancel kills the job, not the slot's consumer loop ([#420](https://github.com/AZX-PBC-OSS/TaskQ/issues/420)) ([727958c](https://github.com/AZX-PBC-OSS/TaskQ/commit/727958c0a22bda1cbc14b765d27d2b9a364956fa))
* a retry the deadline refuses is reported as the terminal failure it is ([a08ecc0](https://github.com/AZX-PBC-OSS/TaskQ/commit/a08ecc0052aa3fa15c7529b28bba37411961665c))
* a shutting-down worker never wins or holds leadership; the handover moves to shutdown START ([#518](https://github.com/AZX-PBC-OSS/TaskQ/issues/518)) ([490e40c](https://github.com/AZX-PBC-OSS/TaskQ/commit/490e40cfc5de9d71a967d5a6bcde438342754ff0))
* a sync actor's SystemExit is a typed attempt outcome, not worker death ([#459](https://github.com/AZX-PBC-OSS/TaskQ/issues/459)) ([#470](https://github.com/AZX-PBC-OSS/TaskQ/issues/470)) ([3b6cdaf](https://github.com/AZX-PBC-OSS/TaskQ/commit/3b6cdaf269b41212b8f470de9b0d8a05088e20c1))
* a transient redis connection error gets a bounded retry before the fail-closed decision; the store lies never do ([#533](https://github.com/AZX-PBC-OSS/TaskQ/issues/533)) ([cc611f0](https://github.com/AZX-PBC-OSS/TaskQ/commit/cc611f098eb5a9bcdde80f6ef3092d12709440b5))
* a username-bearing credential is one issued pair pinned for the pool's life ([e99e902](https://github.com/AZX-PBC-OSS/TaskQ/commit/e99e902bbff81db277a03ff5f677a1a9681a2435))
* a username-bearing credential provider with no reload schedule warns at pool build ([815f268](https://github.com/AZX-PBC-OSS/TaskQ/commit/815f268da403d5c5b32b64855112806c393f9cf5))
* a worker stops renewing the lease of a job whose terminal write it could not land ([525d457](https://github.com/AZX-PBC-OSS/TaskQ/commit/525d457b4d4965c7049fc3fc25ccc475ca8b0a7d))
* **aad:** the default credential a provider creates is released at shutdown ([a62bc68](https://github.com/AZX-PBC-OSS/TaskQ/commit/a62bc68bbb7c3c1928423eb080bd2cbfb49d17a8))
* actor existence check first, job_events on cancel, canonical status sets, force-aware error message ([80c6ff3](https://github.com/AZX-PBC-OSS/TaskQ/commit/80c6ff32ff202d13431aff1e9f0a3e2a5db3e1e9))
* actor overloads infer P and R; the documented example paths run against today's tree ([5e001b2](https://github.com/AZX-PBC-OSS/TaskQ/commit/5e001b263caa0b3e3012e5b2e6bb8bf20263dd61))
* actor_config writes the declared retry contract; server-side fires stop using the DDL defaults ([#419](https://github.com/AZX-PBC-OSS/TaskQ/issues/419)) ([fa1eb54](https://github.com/AZX-PBC-OSS/TaskQ/commit/fa1eb5419557fb86ec644a04e286430cbadf0c20))
* **actor-config:** address review — result_ttl completion fallback, validation guards, cache hardening ([9d917df](https://github.com/AZX-PBC-OSS/TaskQ/commit/9d917dfc405a17cd6f7cf920d79ffed3d8cbf531))
* address adversarial review findings ([a9d6ffe](https://github.com/AZX-PBC-OSS/TaskQ/commit/a9d6ffe68f2f6a3e2a90f774a051205a1de0342c))
* address adversarial review findings ([47e9eed](https://github.com/AZX-PBC-OSS/TaskQ/commit/47e9eed8b32853ee2bdcc5b5e3ee93781d663a70))
* address adversarial review findings ([a479656](https://github.com/AZX-PBC-OSS/TaskQ/commit/a4796560364281785fde23795b5bc33bcf3cff62))
* address adversarial review findings — code quality, DRY, test gaps ([8706290](https://github.com/AZX-PBC-OSS/TaskQ/commit/8706290da86288a6eb9aa95e7115f36ec3abfcf6))
* address all review findings (C1-C2, H1, M1-M11, Low) ([20245b1](https://github.com/AZX-PBC-OSS/TaskQ/commit/20245b1b608a9481b4f6686dab5b258c70c08f1a))
* address approved-review follow-ups — clock_timestamp, read_timeout validation, hasattr gap, stale docs ([b72b790](https://github.com/AZX-PBC-OSS/TaskQ/commit/b72b790d8f494fbc0566917ffd33f637f20185e8))
* address PR [#37](https://github.com/AZX-PBC-OSS/TaskQ/issues/37) review — bound all remaining closes, fix shutdown race ([87474a2](https://github.com/AZX-PBC-OSS/TaskQ/commit/87474a2dde78c675b838da780972a1ea710b1b0e))
* admin operator mutations record the principal and an audit trail ([#429](https://github.com/AZX-PBC-OSS/TaskQ/issues/429)) ([1de7a0e](https://github.com/AZX-PBC-OSS/TaskQ/commit/1de7a0e0b537e4f1f690a992dd8378d45e31e67c))
* admin run-now honors the stored max_pending and carries schedule provenance; the DST gap contract matches production ([#411](https://github.com/AZX-PBC-OSS/TaskQ/issues/411)) ([3ecc93c](https://github.com/AZX-PBC-OSS/TaskQ/commit/3ecc93c95226c8ce802492b1f904aaae3d8ffc85))
* **admin-ui:** paused freezes the jobs table, and an SSE error is left to reconnect ([44bff37](https://github.com/AZX-PBC-OSS/TaskQ/commit/44bff37f87f07614b3b87d3a76963d0ff21b5a83))
* **admin:** a failed live peek or slot sync is reported on the page, not logged at debug ([b37a2c5](https://github.com/AZX-PBC-OSS/TaskQ/commit/b37a2c5b0e76cf508e22cebca41248593378cfc4))
* **admin:** a NUL in a queue or actor path parameter is a 400, not a driver 500 ([aaa627b](https://github.com/AZX-PBC-OSS/TaskQ/commit/aaa627bf21de07fb233dd11213944033807c65ec))
* **admin:** age timestamps in the database clock domain, not the app's ([123acfd](https://github.com/AZX-PBC-OSS/TaskQ/commit/123acfd8d5d804843c2599decc8ab1a5a91517d7))
* **admin:** answer a pg-only bucket reset with an explanatory 404, not a 500 ([6a27c5f](https://github.com/AZX-PBC-OSS/TaskQ/commit/6a27c5f0dcfde148b8cf7b0167659cd39cbc37cb))
* **admin:** bound the job list's status and tags filter inputs ([e7c00ef](https://github.com/AZX-PBC-OSS/TaskQ/commit/e7c00efff62221bbbbd5ed6ded3f91fcc332fd01))
* **admin:** compute schedule skip with the row's stored dst_strategy ([ed4209c](https://github.com/AZX-PBC-OSS/TaskQ/commit/ed4209cffa5441e3262d17a0bf18ce1149093abc))
* **admin:** gate schedule enable/disable/skip on admin_actions_enabled ([1a3a4c9](https://github.com/AZX-PBC-OSS/TaskQ/commit/1a3a4c900cb3f9f4afc463cb4600da51fd1dea41))
* **admin:** keyset pagination must follow the sort direction, and bind the cursor at its column type ([2569da5](https://github.com/AZX-PBC-OSS/TaskQ/commit/2569da538056c37a586047db7c488af702963eeb))
* **admin:** reject NUL in text filters with a clean 400 ([6423aa8](https://github.com/AZX-PBC-OSS/TaskQ/commit/6423aa850e6c0bc7fdb7fbfed64a6b0d68e6b5f0))
* **admin:** remove the duplicate /jobs/sse/live route; document the poll-plus-accelerator refresh model ([8cd12ce](https://github.com/AZX-PBC-OSS/TaskQ/commit/8cd12ce8261d271b9d73f51c6f8d4a4b15b475a4))
* **admin:** stop the holds SSE listener on every cancelled exit ([#724](https://github.com/AZX-PBC-OSS/TaskQ/issues/724)) ([#726](https://github.com/AZX-PBC-OSS/TaskQ/issues/726)) ([70bcfd1](https://github.com/AZX-PBC-OSS/TaskQ/commit/70bcfd1d7692169d48c16bc6f5b7a0a7a2eed0b0))
* **admin:** the consolidated admin-UI/API fix wave — the dead buttons work, the errors render, one envelope ([#663](https://github.com/AZX-PBC-OSS/TaskQ/issues/663)) ([e2df8d7](https://github.com/AZX-PBC-OSS/TaskQ/commit/e2df8d78c28ea603506ad2e4317a606bb28e8cf3))
* **admin:** the rate-limits and reservations pages' backend passes are bounded by admin_acquire_timeout ([ae2d0dc](https://github.com/AZX-PBC-OSS/TaskQ/commit/ae2d0dcf6192cdfcaf029d50aaf16908d37b834c))
* **admin:** the reviewed lifespan-order error-handler fix + the reset-route doc truth ([#666](https://github.com/AZX-PBC-OSS/TaskQ/issues/666)) ([549a929](https://github.com/AZX-PBC-OSS/TaskQ/commit/549a929b5951929414c0c06434e3be8f3dcc2e37))
* **admin:** warn when the admin UI is served with no authentication ([2e162ef](https://github.com/AZX-PBC-OSS/TaskQ/commit/2e162ef96358e6499948e7abe94b4035c7dc1e60))
* **admin:** warn when the admin UI is served with no authentication ([07a6c8f](https://github.com/AZX-PBC-OSS/TaskQ/commit/07a6c8ff99719945f5e57d729fd3acacb14a1496))
* adopter-path and residual hardening — boot without the redis extra, phase-split manifest, wired metrics endpoint, reservation-aware claim capacity, bounded backlog samplers, retry past a stale deadline, harness fidelity, and import-boundary repair ([8311854](https://github.com/AZX-PBC-OSS/TaskQ/commit/8311854ecd92f7926b569f9619e31becd8fd1516))
* all remaining L findings — CSRF test, notice whitelist, exit codes, schema assertion, edge-case tests ([048da63](https://github.com/AZX-PBC-OSS/TaskQ/commit/048da631196c2c5545bb1578b5098332f445329c))
* an archived job answers reads with archived=true; the commit gate hooks each connection ([#422](https://github.com/AZX-PBC-OSS/TaskQ/issues/422)) ([cf15fb2](https://github.com/AZX-PBC-OSS/TaskQ/commit/cf15fb29874cad65eb84d23f263cbccc77dcc34d))
* an in-batch idempotency mismatch reports the batch collision instead of a stored job id ([d8b0547](https://github.com/AZX-PBC-OSS/TaskQ/commit/d8b0547e774035157014dd9f91720cbf385c67b4))
* **api:** export the sanitized validate_actor_payload from the public API ([a24f697](https://github.com/AZX-PBC-OSS/TaskQ/commit/a24f697154265be1a1b0d1a59148cf4613986ad6))
* **area3-review:** the execution/retry review - two consumer map-hygiene fixes, the kill-9 + max-attempts attack pins, the retry-floor docs line ([#601](https://github.com/AZX-PBC-OSS/TaskQ/issues/601)) ([1d61c21](https://github.com/AZX-PBC-OSS/TaskQ/commit/1d61c21cff7fb5223a59e391953bd213fd725572))
* **attempts:** measure duration_ms on the database clock, drop the freed params ([dbb19eb](https://github.com/AZX-PBC-OSS/TaskQ/commit/dbb19eb9ae5d3958f38b212998bf23ba85e0fe5c))
* attestations gate via explicit input, stale now() in docs, misleading test docstring ([328600f](https://github.com/AZX-PBC-OSS/TaskQ/commit/328600f0a89a5bff8c6a483481a64b3a7b2699c0))
* **auth:** refresh Postgres credentials per physical connection ([9111d9b](https://github.com/AZX-PBC-OSS/TaskQ/commit/9111d9b2945ccbd335ba6ed6304bca95a7360943))
* **auth:** strip static URL userinfo in make_redis_client_factory() ([#1022](https://github.com/AZX-PBC-OSS/TaskQ/issues/1022)) ([3c90f92](https://github.com/AZX-PBC-OSS/TaskQ/commit/3c90f92673525d1b82b1e6f46ec4bee2522c88d5)), closes [#1016](https://github.com/AZX-PBC-OSS/TaskQ/issues/1016)
* **aws:** the RDS client-build lock is created at construction ([02f49dd](https://github.com/AZX-PBC-OSS/TaskQ/commit/02f49dda5897d0bb2b635f91edae44f25e10fd37))
* **backend:** bound BatchFilter.limit at 500 ([68c8236](https://github.com/AZX-PBC-OSS/TaskQ/commit/68c8236686e43363201499ef4676d170bf1ac7c1))
* **backend:** bound the pool release on every read, schedule, and batch checkout ([f02b1e6](https://github.com/AZX-PBC-OSS/TaskQ/commit/f02b1e6163892a9a7cbfdadd78184f92d5407f76))
* **backend:** bound the pool release on every read, schedule, and batch checkout ([9224985](https://github.com/AZX-PBC-OSS/TaskQ/commit/9224985b3a35bbd045888628d4d419cde0e0799f))
* **backend:** exact in-batch duplicate attribution and operator lock-wait budgets ([f437472](https://github.com/AZX-PBC-OSS/TaskQ/commit/f43747253a9c824ac47125cd9ed2a748dfdfbc42))
* **backend:** expand the claim window under lock contention so dispatchers scale ([6f2549b](https://github.com/AZX-PBC-OSS/TaskQ/commit/6f2549b9c3067c4b4a1acd5dbf5d1dfae308002b))
* **backend:** fence the deferral arms against in-flight cancels and stop the interrupt arm's attempt refund ([#278](https://github.com/AZX-PBC-OSS/TaskQ/issues/278), [#287](https://github.com/AZX-PBC-OSS/TaskQ/issues/287)) ([56b2ad8](https://github.com/AZX-PBC-OSS/TaskQ/commit/56b2ad867d3fb44c6734a1bd4e06153f9da61bf2))
* **backend:** keyset-paginate the bulk-cancel drain so batch cost stays flat ([52c8b5a](https://github.com/AZX-PBC-OSS/TaskQ/commit/52c8b5a893760a76d5e3370fd124c1d2f9a09fc2))
* **backend:** reclaim expired and heartbeat-dead jobs through their own retry policy ([4002b54](https://github.com/AZX-PBC-OSS/TaskQ/commit/4002b545910c2d2f98151d2c0100b431a6cdc71a))
* **backend:** reject a NUL in JobFilter's text predicates ([8ac867a](https://github.com/AZX-PBC-OSS/TaskQ/commit/8ac867a9721222eab0bfdd22f256831081442bc4))
* **backend:** reject a NUL in ScheduleCreateArgs caller text ([7572073](https://github.com/AZX-PBC-OSS/TaskQ/commit/75720732c5b910b0c193fe7e21a8e67e5983b741))
* **backend:** scope check_reclaim_visibility_delay_risk pg_locks query to current database ([#801](https://github.com/AZX-PBC-OSS/TaskQ/issues/801)) ([19fc8fc](https://github.com/AZX-PBC-OSS/TaskQ/commit/19fc8fc8a2675d437ba20d12ea956e620096046a))
* **backend:** the cancel and snooze release arms stop laundering operator intent and spent attempts ([4be0977](https://github.com/AZX-PBC-OSS/TaskQ/commit/4be09775a8d148d44b330af66df7edc440850b6f))
* **backend:** validate dst_strategy and DRY the strategy set ([9c8710c](https://github.com/AZX-PBC-OSS/TaskQ/commit/9c8710c79712c74aa30bcb6be087de983e8f66d4))
* base62 identifiers draw their random integer with modulo headroom ([8900a10](https://github.com/AZX-PBC-OSS/TaskQ/commit/8900a1072a8ff923b08c11990202cad7888e61a2))
* batch completion costs one index seek per terminal write, not a walk over every member ([30983de](https://github.com/AZX-PBC-OSS/TaskQ/commit/30983de1818770f3d0911e8bc6f099a5fc86f1fd))
* batch counter writes keep their member count, sourced from the open-members index ([d477c4d](https://github.com/AZX-PBC-OSS/TaskQ/commit/d477c4d10605535ad01a8c91bb6511d088647d00))
* **batch:** address adversarial review findings — docs, bugs, tests, types ([e066ce0](https://github.com/AZX-PBC-OSS/TaskQ/commit/e066ce03804d2fdd0984aea44d77a2f1d978b556))
* **batch:** resolve all PR [#62](https://github.com/AZX-PBC-OSS/TaskQ/issues/62) review findings — C1-C3, H1-H6, M1-M19 ([28c665b](https://github.com/AZX-PBC-OSS/TaskQ/commit/28c665bcc0f73f68d93133bb8624b93125fbde24))
* bearer tokens can never reach the audit ledger - the credential mask runs at the binding choke point ([#555](https://github.com/AZX-PBC-OSS/TaskQ/issues/555)) ([c882e9e](https://github.com/AZX-PBC-OSS/TaskQ/commit/c882e9e399faf9dd0f5c0152ef7f290d01ddc233))
* **benchmarks:** the fake job record carries every column the row decoder reads ([311da03](https://github.com/AZX-PBC-OSS/TaskQ/commit/311da0376322a7a81ff5f92a4754fc525b8c3c92))
* **benchmarks:** the stress dispatch record carries the retry and routing columns the decoder reads ([0b97b60](https://github.com/AZX-PBC-OSS/TaskQ/commit/0b97b601b5694312c7385272294df525615e08a7))
* boot recovery covers the mixed-version deploy's unmarked cron auto-disable ([#460](https://github.com/AZX-PBC-OSS/TaskQ/issues/460)) ([#467](https://github.com/AZX-PBC-OSS/TaskQ/issues/467)) ([61567ae](https://github.com/AZX-PBC-OSS/TaskQ/commit/61567ae51772b142131cc05789513cf749148e6b))
* bound a transactional migration's table-lock wait ([0455be4](https://github.com/AZX-PBC-OSS/TaskQ/commit/0455be4cec8babcdfc8912c1bc6c2cc6ee30b6fc))
* bound add_listener calls with wait_for timeout ([2f19188](https://github.com/AZX-PBC-OSS/TaskQ/commit/2f191882264196c72b4b5918efe39257d860e029))
* bound maintenance sweeps and cron ticks, close redaction and registration gaps ([#120](https://github.com/AZX-PBC-OSS/TaskQ/issues/120)) ([07487b6](https://github.com/AZX-PBC-OSS/TaskQ/commit/07487b6d292d4bfba785c325c41e8285aa48713d))
* bound mid-run error-path closes ([#38](https://github.com/AZX-PBC-OSS/TaskQ/issues/38)) ([4768920](https://github.com/AZX-PBC-OSS/TaskQ/commit/47689205f75ee2edd9cbb71c6fa3bdb2014f7e25))
* bound the bootstrap ensure-slots wait ([#293](https://github.com/AZX-PBC-OSS/TaskQ/issues/293)) and size the lock_lease cascade with command timeouts ([#284](https://github.com/AZX-PBC-OSS/TaskQ/issues/284)) ([c0cb45c](https://github.com/AZX-PBC-OSS/TaskQ/commit/c0cb45c06f3f50e6b9fca246c24338fabd4da2c9))
* bound the bootstrap ensure-slots wait ([#293](https://github.com/AZX-PBC-OSS/TaskQ/issues/293)) and size the lock_lease cascade with command timeouts ([#284](https://github.com/AZX-PBC-OSS/TaskQ/issues/284)) ([5385ffd](https://github.com/AZX-PBC-OSS/TaskQ/commit/5385ffd4b2c7a243a174c589c114a1466454a823))
* bound worker teardown closes with wait_for + terminate-on-timeout ([fc5559a](https://github.com/AZX-PBC-OSS/TaskQ/commit/fc5559a08c3578a7a833cc9743e665905d9d214f))
* bound worker teardown closes with wait_for + terminate-on-timeout ([#37](https://github.com/AZX-PBC-OSS/TaskQ/issues/37)) ([5d65b42](https://github.com/AZX-PBC-OSS/TaskQ/commit/5d65b422d986ea5e204169c999de530d4d02b83c))
* budget non-transient dispatch failures in the producer loop; record dispatch telemetry on the pool-acquire stage ([af4812c](https://github.com/AZX-PBC-OSS/TaskQ/commit/af4812cbe80b4ba3e660e6b53b6ed74c3e00cc12))
* bump BACKEND_PROTOCOL_VERSION to 3 for the list_jobs contract change ([8a1896b](https://github.com/AZX-PBC-OSS/TaskQ/commit/8a1896b34700889802ef9021d94b9cbe2383b2dd))
* **cancel:** clear cancel state on every retry arm, both backends ([c06ba0e](https://github.com/AZX-PBC-OSS/TaskQ/commit/c06ba0eac09f383695a02d0ba6d5dd6e676546b2))
* cancelling worker main now terminates it; the coverage lane no longer times the enqueue benchmark ([a16d25d](https://github.com/AZX-PBC-OSS/TaskQ/commit/a16d25d4ab8a3dfaef278adcda6d389038897b61))
* cap-refusal logic is one pure kernel, not two hand-maintained implementations ([#417](https://github.com/AZX-PBC-OSS/TaskQ/issues/417)) ([4f38d02](https://github.com/AZX-PBC-OSS/TaskQ/commit/4f38d02aec516b19c1c71229da19cd9e415b7e8a))
* **ci,deps:** floor urllib3 at 2.8.0 and pre-pull CI test images ([#1025](https://github.com/AZX-PBC-OSS/TaskQ/issues/1025)) ([9fbb5a0](https://github.com/AZX-PBC-OSS/TaskQ/commit/9fbb5a0b2a88ade1c4e41a91798fc1876798911f))
* **ci:** eliminate month-boundary cron flake and tmpfs WAL exhaustion ([#808](https://github.com/AZX-PBC-OSS/TaskQ/issues/808)) ([548d797](https://github.com/AZX-PBC-OSS/TaskQ/commit/548d797d9ba25318b347bae7d05c0d589e1c3d1c))
* **ci:** isolate cluster-global doctor test roles and pre-pull TimescaleDB on integration shards ([#811](https://github.com/AZX-PBC-OSS/TaskQ/issues/811)) ([96559b2](https://github.com/AZX-PBC-OSS/TaskQ/commit/96559b2c2bd44897dc91b803f74e87fee641da8d))
* **ci:** non-vacuous redlog provenance guard, ancestry check, and shard discovery ([#771](https://github.com/AZX-PBC-OSS/TaskQ/issues/771)) ([#774](https://github.com/AZX-PBC-OSS/TaskQ/issues/774)) ([99a6241](https://github.com/AZX-PBC-OSS/TaskQ/commit/99a624122655ef4d9c24967823be4ca3fe2a2fb6))
* **ci:** remove global faulthandler_timeout from pyproject.toml ([#864](https://github.com/AZX-PBC-OSS/TaskQ/issues/864)) ([c5f8c98](https://github.com/AZX-PBC-OSS/TaskQ/commit/c5f8c98e9d0eeda0cc384e556d147791921882bc))
* **ci:** run the [prometheus] extra's own tests + pin the docs' no-exec API surface ([#662](https://github.com/AZX-PBC-OSS/TaskQ/issues/662)) ([37f7df8](https://github.com/AZX-PBC-OSS/TaskQ/commit/37f7df8725b966fc43379be78c0406e6f9b0fd35))
* **ci:** the examples smoke resolves the trigger app's settings from the test's own env — no hardcoded-default-port dependency ([#668](https://github.com/AZX-PBC-OSS/TaskQ/issues/668)) ([dca2b08](https://github.com/AZX-PBC-OSS/TaskQ/commit/dca2b08620089adaf9e1a991b36af00778e2f0b3))
* **ci:** the head-stamp verifier exempts non-behavioral paths; docs-derived stems keep the strict law ([#700](https://github.com/AZX-PBC-OSS/TaskQ/issues/700)) ([f0d8e25](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0d8e25822199d27ddfab395ab4b7b417327bb75))
* classify the live-migration cached-statement family as transient infra ([#508](https://github.com/AZX-PBC-OSS/TaskQ/issues/508)) ([e747a43](https://github.com/AZX-PBC-OSS/TaskQ/commit/e747a4325d99866c09bb80cc600da1ebfad2c82f))
* **client,tests:** guard ActorCapacityCache against non-dict snapshots and eliminate AsyncMock leak ([#923](https://github.com/AZX-PBC-OSS/TaskQ/issues/923)) ([0f50d51](https://github.com/AZX-PBC-OSS/TaskQ/commit/0f50d51961c2418621d615da51a61e7e4923cb00))
* **client:** a progress message that fails validation is logged by location and count, not by payload ([65a0e32](https://github.com/AZX-PBC-OSS/TaskQ/commit/65a0e32e3c890eeec17736b2de29b62eb5f53c98))
* **client:** bound the schedule seed clock read on the pool ([3e724cf](https://github.com/AZX-PBC-OSS/TaskQ/commit/3e724cf2d0d8d678b9d311b69a784248a84a6d28))
* **client:** cap sub-job batches, and bound two unindexed admin filters ([a9ebcaf](https://github.com/AZX-PBC-OSS/TaskQ/commit/a9ebcaf7360b6afc5c416416f28bc574be6181cc))
* **client:** gate progress_stream on a backend capability instead of isinstance-on-test-double ([#631](https://github.com/AZX-PBC-OSS/TaskQ/issues/631)) ([ec448ce](https://github.com/AZX-PBC-OSS/TaskQ/commit/ec448ce7bdbf90c6816f82bbcb70d3f80b87f89d))
* **client:** hand back a cursor for every ordering, and finish two dedupes ([a01ddb9](https://github.com/AZX-PBC-OSS/TaskQ/commit/a01ddb9e08dc41904973a58f4b1ee78bddecf293))
* **client:** honour an explicit trace_id/span_id on JobsClient.enqueue ([79ef633](https://github.com/AZX-PBC-OSS/TaskQ/commit/79ef63362f13e4c7773009556ce99c33a6a7adc8))
* **client:** next_cursor is None exactly on the last page, and a list page has a ceiling ([b8735b5](https://github.com/AZX-PBC-OSS/TaskQ/commit/b8735b563522b9484ec4d7cd568af4bc976f70ab))
* **client:** report capacity has_snapshot from refresh success, not row count ([af22922](https://github.com/AZX-PBC-OSS/TaskQ/commit/af22922defc602fba2d220415aa8317b5951aa66))
* **client:** the list page ceiling is enforced at JobsClient.list, not on JobFilter ([0ad8223](https://github.com/AZX-PBC-OSS/TaskQ/commit/0ad822305c0c9fb72d5ff87d325a1b4abccbb011))
* **client:** the PG poll stream gives up after a bounded failure run, floors and jitters its cadence ([ba362bd](https://github.com/AZX-PBC-OSS/TaskQ/commit/ba362bd9ec4594d9c9c1b8d6c9e50f77adc92f26))
* **client:** the red-team findings — the actor-scoped verdict, the ledger readback, the honest cap age ([6186fd2](https://github.com/AZX-PBC-OSS/TaskQ/commit/6186fd24914643f92e17cb7b3a5ceca88d2ee9d6))
* **cli:** read-only doctor, atomic queue migrate, assignment-routed re-pend marker ([0eeead4](https://github.com/AZX-PBC-OSS/TaskQ/commit/0eeead4c7c03dab21a93f327545ea5f5cb26a7b9))
* **cli:** reject queue max_concurrent=0 before it hits the DB CHECK ([c50205b](https://github.com/AZX-PBC-OSS/TaskQ/commit/c50205bf198400eb75bc18beb56f14878e230385))
* **cli:** route the doctor's metadata parse through _json per the orjson-only doctrine ([#633](https://github.com/AZX-PBC-OSS/TaskQ/issues/633)) ([549d426](https://github.com/AZX-PBC-OSS/TaskQ/commit/549d426e19b66317cd1a68d12167db9fee5b1477))
* **cli:** run enable_hypertables inside migration advisory lock during migrate up ([#888](https://github.com/AZX-PBC-OSS/TaskQ/issues/888)) ([dbb1af4](https://github.com/AZX-PBC-OSS/TaskQ/commit/dbb1af4805830774d0420989e5d94446a9fbcb85))
* close every remaining gate finding — identifier sweep, lint and type cleanliness across the tree, and the context-mirror parity registration ([4ac8cd1](https://github.com/AZX-PBC-OSS/TaskQ/commit/4ac8cd1da6b6256d55212ab58a2ac4b475373a13))
* close redis client on initialize() failure + tighten bounded-close tests ([cd059d8](https://github.com/AZX-PBC-OSS/TaskQ/commit/cd059d88b7091314e6c205f51eac38f76067c177))
* close remaining unbounded closes and shutdown double-close race ([2247801](https://github.com/AZX-PBC-OSS/TaskQ/commit/22478013286b449510a861367db2e8326fe06741))
* code review findings L1-L3 ([8223898](https://github.com/AZX-PBC-OSS/TaskQ/commit/8223898cdd4cb3a2b4fa045e7bf03f002e7a48f2))
* complete the clock_timestamp() database-clock invariant ([bc5c395](https://github.com/AZX-PBC-OSS/TaskQ/commit/bc5c395310d178928005e3e83d969b8daa1631cd))
* complete three half-applied invariants (dispatcher acquire timeout, CLI close bound, single-job tags NUL guard) ([dfb41f4](https://github.com/AZX-PBC-OSS/TaskQ/commit/dfb41f4ea520b812099ae36dfafcd4000cf9beb9))
* complete two half-applied invariants (schema re-validation, jsonb NUL guard) ([0690e51](https://github.com/AZX-PBC-OSS/TaskQ/commit/0690e5155f84b8ea9688ae6e37c1b5cc472afeca))
* concurrent deregistration safety, 404 for unknown actor, RETURNING for purge, spec doc fixes ([8bf4c13](https://github.com/AZX-PBC-OSS/TaskQ/commit/8bf4c13ab1cc028cd9fc52d96318d180991c53e3))
* concurrent test with real interleaving, audit trail assertions, fixture convergence, template/doc fixes ([39a5767](https://github.com/AZX-PBC-OSS/TaskQ/commit/39a576704537092ca4df23f19836cc2a1ace4837))
* **constants:** anchor _IDENT_RE with \A/\Z so a trailing newline is rejected ([e222be2](https://github.com/AZX-PBC-OSS/TaskQ/commit/e222be2cf7c6db67b29fcfb7979dcc7ffe40a996))
* **constants:** deduplicate MAX_ATTEMPTS_SMALLINT_CEILING/MAX_ENQUEUABLE_MAX_ATTEMPTS ([b80ff35](https://github.com/AZX-PBC-OSS/TaskQ/commit/b80ff3590c64973eb21b83ee23e38a5b3894febc))
* **consumer:** always pass validated_payload to acquire_for_actor ([12fd571](https://github.com/AZX-PBC-OSS/TaskQ/commit/12fd5717efa87af8bf06f5b2571f54db645b9e39))
* **consumer:** validate payload before acquire; pass the validated model ([b3f0bd4](https://github.com/AZX-PBC-OSS/TaskQ/commit/b3f0bd4085070884f0a919f815e425c84184b2ad))
* count unexpected heartbeat failures toward the isolate threshold; route sibling crashes to the interrupt path ([c1bcd91](https://github.com/AZX-PBC-OSS/TaskQ/commit/c1bcd91d452bfe242bdbe1c72144bc904905a4ce))
* cron auto-disable gains an ownership model; code-owned schedules recover on boot ([#412](https://github.com/AZX-PBC-OSS/TaskQ/issues/412)) ([3f9641c](https://github.com/AZX-PBC-OSS/TaskQ/commit/3f9641cd574ec6678e00907742d8843f78697576))
* cron fires and admin run-now re-pend on the actor's declared retry curve ([92a7ece](https://github.com/AZX-PBC-OSS/TaskQ/commit/92a7ece2d654a5f1f5680bebfe6e8f2e2976ec41))
* cron fires and admin run-now re-pend on the actor's declared retry curve ([fd9ee24](https://github.com/AZX-PBC-OSS/TaskQ/commit/fd9ee24e4a0bd7292f862215e53ebe22369509a9))
* **cron,admin:** unify actor fire defaults across cron dispatch, DST twins, and admin run-now ([#879](https://github.com/AZX-PBC-OSS/TaskQ/issues/879)) ([e8c0ba8](https://github.com/AZX-PBC-OSS/TaskQ/commit/e8c0ba8faad8640e968dec2866521971cab99c9a))
* **cron:** a factory the tick could not fund defers its peers instead of striking them toward auto-disable ([#235](https://github.com/AZX-PBC-OSS/TaskQ/issues/235)) ([fd3752f](https://github.com/AZX-PBC-OSS/TaskQ/commit/fd3752fc32042b51dd1a3d3af3cdd8238aa6468d))
* **cron:** bound the catch-up skip-count walk by a tick-scoped budget ([#612](https://github.com/AZX-PBC-OSS/TaskQ/issues/612)) ([7a24408](https://github.com/AZX-PBC-OSS/TaskQ/commit/7a244081f71436a5e10af927705efcbea0a37b16))
* **cron:** detect and warn on cron schedule drift at startup ([474600a](https://github.com/AZX-PBC-OSS/TaskQ/commit/474600af01f757268b14d9cd19f7e856f88a273e))
* **cron:** make a contended cron tick observable ([eee9265](https://github.com/AZX-PBC-OSS/TaskQ/commit/eee926595be9f1f7a8848a5262215823f3a38806))
* **cron:** read dst_strategy back, so 'allof' and 'firstof' actually apply ([7d7e01c](https://github.com/AZX-PBC-OSS/TaskQ/commit/7d7e01cb710b5d74975c42a0f5768dd9f1b959a0))
* **cron:** the due read follows the lock instead of sharing its statement ([fe41e32](https://github.com/AZX-PBC-OSS/TaskQ/commit/fe41e320e77514ac2ca24b6a280b5a82bb014254))
* **cron:** use C collation for singleton blocker UUID minimum ([#799](https://github.com/AZX-PBC-OSS/TaskQ/issues/799)) ([61dad34](https://github.com/AZX-PBC-OSS/TaskQ/commit/61dad345bea66712d25192797865ce4434378437))
* **deps:** bump opentelemetry-api to 1.45.2 for CVE-2026-126360 ([#734](https://github.com/AZX-PBC-OSS/TaskQ/issues/734)) ([5577c46](https://github.com/AZX-PBC-OSS/TaskQ/commit/5577c46a7e11e4b629ef64bef60a76a953a44325))
* **deps:** clear PYSEC-2026-3552 and PYSEC-2026-3721 from pip-audit ([308478b](https://github.com/AZX-PBC-OSS/TaskQ/commit/308478b51ee81e1c800b06f465bceb42eaadc178))
* **deps:** lower opentelemetry-api floor to 1.30.0 for Azure Monitor ([7064035](https://github.com/AZX-PBC-OSS/TaskQ/commit/7064035f13176009bb4bfe8ec446983fd086415c))
* **deps:** move the uv required-version pin to the 0.12.x line ([9959123](https://github.com/AZX-PBC-OSS/TaskQ/commit/9959123528016b1889f2d9c04039ee3a5d4801f2))
* **deps:** raise floors for two CVEs the security lane is failing on ([6b19690](https://github.com/AZX-PBC-OSS/TaskQ/commit/6b19690373dc3d0c39aaed5b0a0c2c3fb7a5d6f4))
* **deps:** rev joserfc 1.7.5 -&gt; 1.7.7 — CVE-2026-119284 cleared ([#694](https://github.com/AZX-PBC-OSS/TaskQ/issues/694)) ([b40d189](https://github.com/AZX-PBC-OSS/TaskQ/commit/b40d189190d7d7b609fb6815d2c26532f77de993))
* **deps:** rev the audited lock — authlib 1.9.1, msgpack 1.2.4; the census dies; the head-stamp law moves to CI ([#690](https://github.com/AZX-PBC-OSS/TaskQ/issues/690)) ([a10da36](https://github.com/AZX-PBC-OSS/TaskQ/commit/a10da360d34d97ee439f482202390290ff771eea))
* **deps:** widen uv floor to 0.12.7 for Dependabot, track compose with docker-compose ([4426288](https://github.com/AZX-PBC-OSS/TaskQ/commit/44262887bdb629bc972ed666709edbe1f3dd862b))
* derive NOTIFY channel names from a fixed-width schema tag ([aca69ff](https://github.com/AZX-PBC-OSS/TaskQ/commit/aca69ff63ff0f5250ee9c31aabee22568ceddb08))
* discover() refuses two bundled migrations on one ledger identity ([#443](https://github.com/AZX-PBC-OSS/TaskQ/issues/443)) ([ec51930](https://github.com/AZX-PBC-OSS/TaskQ/commit/ec5193009889b0c265cda909bd829040f80aff91))
* dispatch resolves the registered ErrorReporter and hands it to the consumer ([78b05c7](https://github.com/AZX-PBC-OSS/TaskQ/commit/78b05c71a1eb015632d987e7ae2124d79ec725f5))
* **dispatch:** bound the producer's pool acquire and re-validate its schema ([61cd656](https://github.com/AZX-PBC-OSS/TaskQ/commit/61cd656dc4bf8a853814461496c41a62329fc55e))
* **dispatch:** collect the cohort-key expression statistics so the deep re-pended probe stays an ordered walk ([#622](https://github.com/AZX-PBC-OSS/TaskQ/issues/622)) ([fff8cd7](https://github.com/AZX-PBC-OSS/TaskQ/commit/fff8cd70287549be0fb941c045782c01c10e64fe))
* **dispatch:** drop the dead boolean_gate column from eligible_candidates ([#597](https://github.com/AZX-PBC-OSS/TaskQ/issues/597)) ([8e5662a](https://github.com/AZX-PBC-OSS/TaskQ/commit/8e5662acd85a98b5d423cfc0837ebd64b6b1af18))
* **dispatch:** enforce queue concurrency caps against claim-time routing queue for re-pended jobs ([#871](https://github.com/AZX-PBC-OSS/TaskQ/issues/871)) ([63b6791](https://github.com/AZX-PBC-OSS/TaskQ/commit/63b6791a92e07e9e41d8568c266f43e107498ed1))
* **dispatch:** exclude live flow roots from wf actor max_concurrent and reserve __flow__ key ([#747](https://github.com/AZX-PBC-OSS/TaskQ/issues/747), [#768](https://github.com/AZX-PBC-OSS/TaskQ/issues/768)) ([#756](https://github.com/AZX-PBC-OSS/TaskQ/issues/756)) ([0c788aa](https://github.com/AZX-PBC-OSS/TaskQ/commit/0c788aa32270c24a7516a29e8e58b8b21cabf3e6))
* **dispatch:** the CI red cures — the EXPLAIN pins ride the resolved plain lateral, the perf supply loads bulk ([2e79db0](https://github.com/AZX-PBC-OSS/TaskQ/commit/2e79db022a43482267df43cc4c3385813edc4fae))
* **dlq:** enforce database-owned redrive/retry mutual exclusion and hot-source prune retention (01.00.52) ([#874](https://github.com/AZX-PBC-OSS/TaskQ/issues/874)) ([97351a3](https://github.com/AZX-PBC-OSS/TaskQ/commit/97351a33f2edd59aa24fe0ed3b4a69e27b73d9d0))
* **docker:** align uv image pins to 0.12.21 with compose ([#648](https://github.com/AZX-PBC-OSS/TaskQ/issues/648)) ([40e897d](https://github.com/AZX-PBC-OSS/TaskQ/commit/40e897d448329ba621ff7620a869724cdd7db441))
* docs carry the spent-attempt contract everywhere; hot-path logs stop taxing the event loop ([9a77603](https://github.com/AZX-PBC-OSS/TaskQ/commit/9a77603edbec563624138116f83613e661b391e7))
* **docs:** address review findings on the step retry budgets ([#746](https://github.com/AZX-PBC-OSS/TaskQ/issues/746)) ([57cd060](https://github.com/AZX-PBC-OSS/TaskQ/commit/57cd060a86b3d1bb96ec3b2a97b521496d75da0f))
* **docs:** scope the manual retry's crash claim to transient steps ([#746](https://github.com/AZX-PBC-OSS/TaskQ/issues/746)) ([37666bc](https://github.com/AZX-PBC-OSS/TaskQ/commit/37666bc85e93d35f2526ad2ee0df014f67aa02ad))
* **docs:** superfences relaxed_headers — the no-exec fence convention rendered 227 broken code blocks across 24 pages ([#660](https://github.com/AZX-PBC-OSS/TaskQ/issues/660)) ([fbc9de7](https://github.com/AZX-PBC-OSS/TaskQ/commit/fbc9de768e7df1fe01e82c531fe1f2d690d7ab59))
* drain tests model leadership, storm pins follow the deterministic curve, and small doc/typing follow-ups ([42e7977](https://github.com/AZX-PBC-OSS/TaskQ/commit/42e79772d8d3bca6a82265fa87cf01d878ea0399))
* e2e schemas migrate all phases, the lifecycle pin follows the events diet, and the leadership-lease upgrade note is restored ([51f0448](https://github.com/AZX-PBC-OSS/TaskQ/commit/51f04488e51273e14ee46044a60ead14eabefb50))
* **e2e:** align finalizer snooze_interval with test settings and fix gather anti-pattern ([4888b10](https://github.com/AZX-PBC-OSS/TaskQ/commit/4888b10b5c7cb0adcb03900745bd66af687a4698))
* **e2e:** correct stage-2 tag count in test_sub_job_explicit_tags_merge_with_parent ([2d310f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/2d310f197b90f6695e1f4721ea4e23064ce91501))
* **e2e:** poll for cron job succeeded status instead of one-shot check ([bcd1584](https://github.com/AZX-PBC-OSS/TaskQ/commit/bcd1584a39a06d8460da85697c92f2940b5cf8f9))
* **e2e:** the drain fixtures pass the worker env and the chaos worker keeps its fixture decorator ([ad8ebea](https://github.com/AZX-PBC-OSS/TaskQ/commit/ad8ebea44aea04744db3ac7b28d58ff95899d311))
* **e2e:** widen the heartbeat tick budget and poll the drain test's terminal row ([002aac7](https://github.com/AZX-PBC-OSS/TaskQ/commit/002aac71db78398fe592d7de32f7fb9dc76bea6d))
* enable_hypertables refuses the NULL finished_at archive tail before any DDL - the failure used to strand a keyless archive ([#569](https://github.com/AZX-PBC-OSS/TaskQ/issues/569)) ([7dc4a71](https://github.com/AZX-PBC-OSS/TaskQ/commit/7dc4a71efdee92498b5a4661d5994dd2196c1363))
* enforced contracts and observable failures — heartbeat, SSO binding, workgroup credentials, silent-failure guards (stacked on [#148](https://github.com/AZX-PBC-OSS/TaskQ/issues/148)) ([#170](https://github.com/AZX-PBC-OSS/TaskQ/issues/170)) ([4a5da1e](https://github.com/AZX-PBC-OSS/TaskQ/commit/4a5da1eae3005eaca52e9b906b8287d6423420f6))
* **enqueue:** enforce NUL rejection at the EnqueueArgs chokepoint ([9a4178a](https://github.com/AZX-PBC-OSS/TaskQ/commit/9a4178a34e12fb00b528b8de991eca59b4d3b723))
* **enqueue:** make unique_for + identity_key actually single-flight ([92d1d93](https://github.com/AZX-PBC-OSS/TaskQ/commit/92d1d933d2367a31c7665d8c58f7493ab9c6477f))
* **enqueuer:** explicit empty tags suppress inheritance instead of inheriting ([5f01da5](https://github.com/AZX-PBC-OSS/TaskQ/commit/5f01da51c6c1e9a23d0b68806d906740104172be))
* **enqueuer:** reject an empty sub-job batch before any connection use ([97ef4af](https://github.com/AZX-PBC-OSS/TaskQ/commit/97ef4afdd838c4310a06b8606a2bb9b0fcd975cd))
* every bare-keyed remove on a shared-keyed map is identity-scoped (the issue-461 class) ([#480](https://github.com/AZX-PBC-OSS/TaskQ/issues/480)) ([44906e1](https://github.com/AZX-PBC-OSS/TaskQ/commit/44906e1c2192f89f72d4252158d91f4864005b4a))
* every lease renewal carries the disowned exclusion, from one template ([425462a](https://github.com/AZX-PBC-OSS/TaskQ/commit/425462a3e82fa7a5efe5e3e78423c4bc659b8072))
* extend_reservation_leases counts slot rows, not held jobs - the twin parity the mirror owed ([#616](https://github.com/AZX-PBC-OSS/TaskQ/issues/616)) ([8611eca](https://github.com/AZX-PBC-OSS/TaskQ/commit/8611eca195b94c82afa528150b0d9df6afd117b3))
* fail fast on ambiguous rate_limit_registry explicit+DI co-presence ([3898267](https://github.com/AZX-PBC-OSS/TaskQ/commit/389826784976e381dc053b65b040462ec1a10017))
* fence terminal writes on a non-saturating claim epoch ([#369](https://github.com/AZX-PBC-OSS/TaskQ/issues/369)) ([59a4758](https://github.com/AZX-PBC-OSS/TaskQ/commit/59a475825f424dbd742a580cb4b3c92a6b3773fd))
* **first-run:** close the four audited silent-failure code findings ([#667](https://github.com/AZX-PBC-OSS/TaskQ/issues/667)) ([40aa707](https://github.com/AZX-PBC-OSS/TaskQ/commit/40aa70796465be7e35bf2a0432f6d293139f4ff2))
* fit the retry jitter band under the cap instead of clipping the draw ([06d9d75](https://github.com/AZX-PBC-OSS/TaskQ/commit/06d9d75d2a4114ac4b5a51a20c8b1f5e88ee3129))
* H1+M1+M5+M6 — wrap registry ValidationError, extract shared helper, fix runner ([d018398](https://github.com/AZX-PBC-OSS/TaskQ/commit/d018398e784ab066b110d3875aff44d494c62cb1))
* hardcoded terminal statuses, missing actor registration, count_batch_non_terminal connection param ([e297a3f](https://github.com/AZX-PBC-OSS/TaskQ/commit/e297a3fae05681d6f359f5073c7ad578589ba898))
* harden JobFilter list path — schema re-validation, sort tie-break parity, input validation ([7b15ed6](https://github.com/AZX-PBC-OSS/TaskQ/commit/7b15ed657ca179cc46ba4e8a0b8540a5ba665129))
* harden queue-stranding warning, top-level status exports, in-memory expiry pins ([96884d8](https://github.com/AZX-PBC-OSS/TaskQ/commit/96884d80aac4abb56fd93e4807e0839f5f6d81d0))
* hardening pass across the merged wave — connection-loss recovery, typed refusals, deterministic reclaim jitter, dispatch fairness and rotation, cancel auditability, observability repairs ([77ccbb2](https://github.com/AZX-PBC-OSS/TaskQ/commit/77ccbb27a740801ee34c6627197cfe053f95efda))
* **heartbeat:** always run run_post_tx, and heal a rolled-back phase-2 write ([329acad](https://github.com/AZX-PBC-OSS/TaskQ/commit/329acad2084596d7033949634bdc4b374b36eb88))
* **heartbeat:** the lock-TTL histogram records the measured lease left at each renewal ([a508be4](https://github.com/AZX-PBC-OSS/TaskQ/commit/a508be4ed7e714018391ea3929774364ee1cd203))
* idempotency_scope migration test handles 01.00.02_01 ([#40](https://github.com/AZX-PBC-OSS/TaskQ/issues/40)) ([b39f5cb](https://github.com/AZX-PBC-OSS/TaskQ/commit/b39f5cb4c783cb1e2bfa5cc7328f72f0f0f47f7f))
* importing taskq no longer steals the global structlog chain an embedding app configured before the import ([d22826a](https://github.com/AZX-PBC-OSS/TaskQ/commit/d22826a1a5efbf8b423b00893d549922e41a57f2))
* in-memory result expiry, queue-stranding warning, grace default 75s ([d0fcd79](https://github.com/AZX-PBC-OSS/TaskQ/commit/d0fcd7907718a5d3bf5c7b14ec1508ad7fb9c36c))
* isolate every process-global gauge cache per test, fail loudly on leaked asyncio tasks, and split the slow wall-clock lane out of the per-push test matrix ([aaa7d9a](https://github.com/AZX-PBC-OSS/TaskQ/commit/aaa7d9a20ca1cbe490227c0cb1e61bd9808d5418))
* isolate excludes claim intents and per-buffer flush serialization ([01afc04](https://github.com/AZX-PBC-OSS/TaskQ/commit/01afc04e4a9aee50cedd9922e666dbfdec621c20))
* isolate excludes claim intents and per-buffer flush serialization ([3ff5619](https://github.com/AZX-PBC-OSS/TaskQ/commit/3ff56192026f44cf506971e57487c0a88855159f))
* isolate invalid actor retention overrides ([#578](https://github.com/AZX-PBC-OSS/TaskQ/issues/578)) ([485a4e4](https://github.com/AZX-PBC-OSS/TaskQ/commit/485a4e42d0d532b4b885921518b779d954eaed2e))
* isolate_self stops re-pending live claims; the same-tick abandon survives a heartbeat rollback ([#431](https://github.com/AZX-PBC-OSS/TaskQ/issues/431)) ([4effa2f](https://github.com/AZX-PBC-OSS/TaskQ/commit/4effa2f998cc8198e6382f1f48f528881abd1ef3))
* job handle fixes ([9744c96](https://github.com/AZX-PBC-OSS/TaskQ/commit/9744c96ff4828045493e073253eef1ddc4c3177f))
* JobsClient.list never emits an unusable cursor for non-default order_by ([041c9c4](https://github.com/AZX-PBC-OSS/TaskQ/commit/041c9c4e6d2b6107636c1b21887293eb542ebf41))
* **jobs:** emit batch-streaming-enqueued in kebab case ([6fe38ce](https://github.com/AZX-PBC-OSS/TaskQ/commit/6fe38ce1837d005729bd96dc3a62878929e9b18b))
* **jobs:** seed schedule next_fire_at from the due-check's clock domain ([7183318](https://github.com/AZX-PBC-OSS/TaskQ/commit/7183318e19ea5071b4174fb24583cfd383e885ef))
* keep every persisted/compared timestamp in the database clock domain ([7565d3f](https://github.com/AZX-PBC-OSS/TaskQ/commit/7565d3f3dfd398e5724f879828f4d9759c18efc3))
* **leader:** clear leader-only gauges on demotion ([a742d13](https://github.com/AZX-PBC-OSS/TaskQ/commit/a742d135ef15e51d6a6290dee90d2421434b760c))
* **leader:** keep the stranded-jobs detector reporting after the first tick ([d9df857](https://github.com/AZX-PBC-OSS/TaskQ/commit/d9df857db133d3434eec3768de7781c7d114a920))
* **leader:** log a schema-muted sampler as an error-level *-disabled event ([36fd840](https://github.com/AZX-PBC-OSS/TaskQ/commit/36fd8407d3b2094999e277c9e13cb5cfac6ab670))
* **leader:** run the stale-batch sweep leader-gated, not under keyed-RL state ([db1e28a](https://github.com/AZX-PBC-OSS/TaskQ/commit/db1e28a598af2e8d677e2e48d158598f72ceefcb))
* M4+M7+M8+H2+L1-L8 — DRY helpers, docs, changelog, test hardening ([a5120da](https://github.com/AZX-PBC-OSS/TaskQ/commit/a5120da04805c4c059d951f52847769cc3ceb4c8))
* main's post-572 tree accounts for every consolidation artifact - the SQL guard registers PROGRESS_MERGE_SQL with the two arbiters that interpolate it, the insights contract renders through the module's own _build_* composition, and the insights attack pin fires its second view on the observed slot-hold instead of a raced stagger ([#590](https://github.com/AZX-PBC-OSS/TaskQ/issues/590)) ([4eef910](https://github.com/AZX-PBC-OSS/TaskQ/commit/4eef910c7a1a4c04770fd861b99445825cc7e08a))
* make every in-memory get() return an isolated row copy ([0b2b20a](https://github.com/AZX-PBC-OSS/TaskQ/commit/0b2b20a62c3751b3d2c9343809990b8ffd2e9399))
* **migrate:** address PR [#35](https://github.com/AZX-PBC-OSS/TaskQ/issues/35) review feedback ([caa3695](https://github.com/AZX-PBC-OSS/TaskQ/commit/caa3695c77598e857bc1053ca136ed5ab3eea791))
* **migrate:** bound apply_pending(target=...) before ledger filtering and report pre-execution refusals truthfully ([#926](https://github.com/AZX-PBC-OSS/TaskQ/issues/926)) ([cbe5f96](https://github.com/AZX-PBC-OSS/TaskQ/commit/cbe5f96509219eca7b3df7490ec37b5b44285774))
* **migrate:** lock `migrate up` and bound the advisory-lock wait ([b9d080b](https://github.com/AZX-PBC-OSS/TaskQ/commit/b9d080bb8831aa46ef3002cbd62c2190b0426e67))
* **migrate:** report the truth for transaction-control guard rejections ([c6fb4db](https://github.com/AZX-PBC-OSS/TaskQ/commit/c6fb4dbbd7d45eda6040facb377802c9d5a36cfa))
* **migrate:** tag the phase-ordering guard's exception with the offending migration ([c722c26](https://github.com/AZX-PBC-OSS/TaskQ/commit/c722c2601d72778287444ec8ec4ee842880f877a))
* **migrate:** warn when the lock_timeout reset fails on a caller-owned conn ([3d43fc3](https://github.com/AZX-PBC-OSS/TaskQ/commit/3d43fc3a05c828f41609fb07adbf4f57a03eaf2b))
* **migrations:** the assignment-routed round never holds ACCESS EXCLUSIVE across table-sized work, and the label-routed probes get marker-partial indexes while the dead repended-probe pair never ships ([#250](https://github.com/AZX-PBC-OSS/TaskQ/issues/250), [#243](https://github.com/AZX-PBC-OSS/TaskQ/issues/243)) ([e2963a5](https://github.com/AZX-PBC-OSS/TaskQ/commit/e2963a5ed4fc7329f08c3a4904bd72d67ec9dc82))
* None-safe sweep fallback; drop dead store; stale provider module docstring ([e8279b4](https://github.com/AZX-PBC-OSS/TaskQ/commit/e8279b4f21268e36a1e0aa2620908d01bffa00f8))
* **obs:** clear wf_progress gauge on leader demotion/failure and correct worker scrape surface ([#962](https://github.com/AZX-PBC-OSS/TaskQ/issues/962)) ([c67c7b0](https://github.com/AZX-PBC-OSS/TaskQ/commit/c67c7b0338188bc23f0725ea910eeb464de1dda4))
* **obs:** drop identity values from metric dimensions before they throttle ingestion ([6a7368d](https://github.com/AZX-PBC-OSS/TaskQ/commit/6a7368d6d6d9bdec76cb20689c3bb893cb929666))
* **obs:** finalize kebab-case event names and job-failed docstrings ([0c3132f](https://github.com/AZX-PBC-OSS/TaskQ/commit/0c3132f41b220b8992d53ded4d798b4db91fc187))
* **obs:** log the worker/workgroup identity that cron and supervisor events dropped ([bb5a2cf](https://github.com/AZX-PBC-OSS/TaskQ/commit/bb5a2cf9069c829c893915c68d7ac17ffa57fcbb))
* **obs:** one event name for a state change, whichever backend logged it ([bf3cfc7](https://github.com/AZX-PBC-OSS/TaskQ/commit/bf3cfc7e01b514be04cceae996143b24377186d6))
* **obs:** redact last_error in cron auto-disable span event ([fe425dc](https://github.com/AZX-PBC-OSS/TaskQ/commit/fe425dcfd1b5e38f0db5d14e5d77bce061bf99e3))
* **obs:** render redacted exception detail on the JSON log channel ([6f3aa16](https://github.com/AZX-PBC-OSS/TaskQ/commit/6f3aa162fe264b489af6a739e989f081077ba7e9))
* **obs:** replace an arbitrary 512-char message cap with the bound already in the tree ([349c51b](https://github.com/AZX-PBC-OSS/TaskQ/commit/349c51b301c4ffdfddf6084fe1cb5d3d925a480c))
* **obs:** resolve the otlp exporter name through the sdk's own protocol mapping so OTEL_EXPORTER_OTLP_PROTOCOL is honored ([cf89d5a](https://github.com/AZX-PBC-OSS/TaskQ/commit/cf89d5a343f891fef94b2185980ace2d16dd8178))
* **obs:** scheduled-backlog growth alert with compatible series and per-actor depth ([0057036](https://github.com/AZX-PBC-OSS/TaskQ/commit/005703603e898c6f4095a693744a31df0714b23b))
* **obs:** scrub DETAIL/HINT/CONTEXT lines flattened by repr() ([91412b5](https://github.com/AZX-PBC-OSS/TaskQ/commit/91412b5145232f40530be19de6616c9e514cf96e))
* **obs:** scrub exception text before the LogRecord reaches ANY root handler ([010a60a](https://github.com/AZX-PBC-OSS/TaskQ/commit/010a60aef37de1065d6848b54c2b568286e49b8d))
* **obs:** scrub exception-bearing log fields through the redaction helpers ([067ab80](https://github.com/AZX-PBC-OSS/TaskQ/commit/067ab80983bb0390894894ec5566553254ad7b5b))
* **obs:** scrub secrets through exception groups and cross-site SAML login ([926e13e](https://github.com/AZX-PBC-OSS/TaskQ/commit/926e13e7ffd07915ecc776fc4a8bc69e3e400308))
* **obs:** scrub the terminal-write log's job/infra error fields ([5c745ea](https://github.com/AZX-PBC-OSS/TaskQ/commit/5c745eae865c98062fbbffe80fa9b0ae0dd80f3d))
* **obs:** stop deleting HINT and CONTEXT, and let an operator turn redaction off ([76a10cc](https://github.com/AZX-PBC-OSS/TaskQ/commit/76a10cc633cc3df3015e85a7a2bb16156db1429d))
* **obs:** stop the OTel SDK re-emitting the exception text spans just scrubbed ([87a47ab](https://github.com/AZX-PBC-OSS/TaskQ/commit/87a47abaf4fd4d45033f9dfc96fda0044fad76de))
* **obs:** surface capacity-cache fail-open as a metric, not just a log ([cdef3ee](https://github.com/AZX-PBC-OSS/TaskQ/commit/cdef3ee853d9f5d5d882098e0d5bc16d0c5e9927))
* **obs:** the DETAIL scrub matches in one pass, sampler failures count on the metric plane, and the running-lease-expired gauge carves out cancel-in-flight rows ([#248](https://github.com/AZX-PBC-OSS/TaskQ/issues/248), [#249](https://github.com/AZX-PBC-OSS/TaskQ/issues/249), [#200](https://github.com/AZX-PBC-OSS/TaskQ/issues/200)) ([a2597fb](https://github.com/AZX-PBC-OSS/TaskQ/commit/a2597fbeeb09226cd5794874e52e7e1bb9d15a09))
* **obs:** the scrape listener is independently placeable, its env write is scoped, and every cited series is pinned to a real instrument ([c7cb3e5](https://github.com/AZX-PBC-OSS/TaskQ/commit/c7cb3e525d80aefe7daf51f2553ccb077d384cdf))
* operator intent outranks the deadline on every deferral arm, the batch abort drains in bounded pages, and the unique preflight probe keeps its index at any configured status set ([4d7dc79](https://github.com/AZX-PBC-OSS/TaskQ/commit/4d7dc793ad4bc9975808cbc79c92015596b8a5fa))
* **ops:** keep the queues row while non-terminal jobs still reference it ([ebd61c3](https://github.com/AZX-PBC-OSS/TaskQ/commit/ebd61c3aaafaf25f1d4f803ae60adfc627d2e537))
* **ops:** record each force-cancelled job's real prev status in its event ([b594fdc](https://github.com/AZX-PBC-OSS/TaskQ/commit/b594fdc5d6dbedde9347e50957d6144d66509725))
* page every job-list ordering, by ordering id with the sort column ([d8e9b20](https://github.com/AZX-PBC-OSS/TaskQ/commit/d8e9b20a747f82a3dcc2709cc41be4f234128e75))
* pass resolved_rl_registry to _served_redis_rate_limits instead of module singleton ([758ac78](https://github.com/AZX-PBC-OSS/TaskQ/commit/758ac7880e495d98458c76b444484a6d5110b916))
* **pg:** correct reservation_slots NULL-lease semantics and reclaim buckets whole or not at all ([#806](https://github.com/AZX-PBC-OSS/TaskQ/issues/806)) ([4318eec](https://github.com/AZX-PBC-OSS/TaskQ/commit/4318eecc2a4c234b825669ee2573fc0b1cdcc2b5))
* pool-path terminal writes retry transient infra errors before giving up ([8017fec](https://github.com/AZX-PBC-OSS/TaskQ/commit/8017fec8d5f6471e68363af5c6672f13b0f21934))
* pooled-dsn statement hygiene, a TASKQ_PG_IS_POOLED knob and 26000 as a pooled-transient error ([c247c71](https://github.com/AZX-PBC-OSS/TaskQ/commit/c247c71fa510bd75000da72faf397dc2d3fcbe68))
* **progress:** a malformed Last-Event-ID is rejected with 400 instead of read as no cursor ([440c3e6](https://github.com/AZX-PBC-OSS/TaskQ/commit/440c3e6e330bf29b27ca5834b1961266b8f36ece))
* **ratelimit,client,docs:** harden Redis sliding-window denials, PG bucket-kind isolation, and backpressure reads ([#1031](https://github.com/AZX-PBC-OSS/TaskQ/issues/1031)) ([ea6a5a2](https://github.com/AZX-PBC-OSS/TaskQ/commit/ea6a5a245673617d6f24b83d99aab7089f7321b6))
* **ratelimit:** bound cancellation rollback and tighten numeric validation ([#873](https://github.com/AZX-PBC-OSS/TaskQ/issues/873)) ([c34d2aa](https://github.com/AZX-PBC-OSS/TaskQ/commit/c34d2aa3711ebaa8bce0aa9effa2da0e803b9422))
* **ratelimit:** bound the unbounded 1/refill quantities in TokenBucket ([87a3df1](https://github.com/AZX-PBC-OSS/TaskQ/commit/87a3df1c1fd1d5d89f10f32c944b50f73ed55921))
* **ratelimit:** drop payload embedding from key_fn ValueError messages ([6b54fd5](https://github.com/AZX-PBC-OSS/TaskQ/commit/6b54fd565878e3c192039d97820b98136efcfd80))
* **ratelimit:** keyed buckets stop zeroing the actor's claim headroom, PG fixed-quota keys idle-evict, and the PG fallback acquires in one fused round trip ([#242](https://github.com/AZX-PBC-OSS/TaskQ/issues/242), [#244](https://github.com/AZX-PBC-OSS/TaskQ/issues/244), [#228](https://github.com/AZX-PBC-OSS/TaskQ/issues/228)) ([bd5e401](https://github.com/AZX-PBC-OSS/TaskQ/commit/bd5e401cd0c0bfbd6955a2d289478de0494181b4))
* **ratelimit:** operator-configurable lock-wait budgets with unchanged defaults ([8a97273](https://github.com/AZX-PBC-OSS/TaskQ/commit/8a972736382c1442609f9e869f9131a177e864f2))
* **ratelimit:** refund the store that actually paid, not the configured one ([1e860fb](https://github.com/AZX-PBC-OSS/TaskQ/commit/1e860fb1b3badb1f241b83810043302e7644c6fd))
* read contracted columns by subscript, not by defaulting .get() ([baaeec0](https://github.com/AZX-PBC-OSS/TaskQ/commit/baaeec0f2381d5736165248ecb14c275e15aa8ee))
* reap every test-started task at teardown, join the SSE shutdown watcher, stop the workgroup supervisor the way an operator does, seed due rows past the clock-domain gap, and correct the clock-delta narration ([230fb94](https://github.com/AZX-PBC-OSS/TaskQ/commit/230fb94dcd9283593d3615e0c3cc80bd4dd28d92))
* reconcile the last twelve full-suite ordering and audit-registry residues ([28a2424](https://github.com/AZX-PBC-OSS/TaskQ/commit/28a242407622d6a80b02ec4995d60085cba1d383))
* **redis:** resolve fork-guard connection class from URL scheme ([#857](https://github.com/AZX-PBC-OSS/TaskQ/issues/857)) ([4a7fb30](https://github.com/AZX-PBC-OSS/TaskQ/commit/4a7fb308c480df5006e1b1080117ad347284a065))
* redteam findings — clock completeness, concurrency guards, test robustness ([246dc46](https://github.com/AZX-PBC-OSS/TaskQ/commit/246dc463807bf7eed1c871cda2caf29a27c6ab2c))
* refuse an idempotency hit that resolves to another actor's job ([70308a6](https://github.com/AZX-PBC-OSS/TaskQ/commit/70308a64950d5a6303c45c3b9f388a673757adb9))
* register batch_abort_finalizer actor in e2e worker entry ([af2ee48](https://github.com/AZX-PBC-OSS/TaskQ/commit/af2ee483106b351ab6c1f6bd9e2fe8ea5f6938ea))
* registry deregister is attempt-scoped; a stale attempt's exit can no longer evict the live attempt ([#471](https://github.com/AZX-PBC-OSS/TaskQ/issues/471)) ([f3d60e5](https://github.com/AZX-PBC-OSS/TaskQ/commit/f3d60e51d867a546ad6ba5389fd1ee2ba6da46da))
* reject a NUL in a job payload at enqueue instead of looping forever ([6dd167c](https://github.com/AZX-PBC-OSS/TaskQ/commit/6dd167c8f9e014a4c45348a3f38ae782e90c13b5))
* reject a NUL in a job payload at enqueue instead of looping forever ([a394047](https://github.com/AZX-PBC-OSS/TaskQ/commit/a39404793729224afe615a0a488ad4a994060f7f))
* reject non-LOOP RateLimitRegistry value provider at bootstrap ([fa5f038](https://github.com/AZX-PBC-OSS/TaskQ/commit/fa5f03895825cf827ffa00d2819c5516f4ea6f12))
* release portal SSE listen connections on every exit path ([#484](https://github.com/AZX-PBC-OSS/TaskQ/issues/484)) ([d724227](https://github.com/AZX-PBC-OSS/TaskQ/commit/d724227202e86af480eacae446599dbdaffb9c62))
* **release,workflows:** track uv.lock in release-please and serialize outbox consumer bindings through one writer ([#1054](https://github.com/AZX-PBC-OSS/TaskQ/issues/1054)) ([9cf8b26](https://github.com/AZX-PBC-OSS/TaskQ/commit/9cf8b26978c8d2ce511e31323ee83a542289d32d))
* remove _revive_uuids from JSON deserialization — Pydantic owns type coercion ([1e8aeaf](https://github.com/AZX-PBC-OSS/TaskQ/commit/1e8aeaf69cf490bac306db2fd21896b9311a5420))
* remove dead `now` parameter from PG sweep functions ([94b85e4](https://github.com/AZX-PBC-OSS/TaskQ/commit/94b85e4e31e3359b8c7c00d09ea5a8e1295cd780))
* remove invented caps, and two bugs they were hiding ([40fdcd9](https://github.com/AZX-PBC-OSS/TaskQ/commit/40fdcd92a5e27027f339c90ee0655d709daac2e9))
* **reservation:** fence slot release to the lease that acquired it ([7230a1e](https://github.com/AZX-PBC-OSS/TaskQ/commit/7230a1e92690cdee95100c0dfad5a93d2095f9a3))
* reset-handler owned-registry round-trip test; None-safe setup_admin_state fallback ([b2c3417](https://github.com/AZX-PBC-OSS/TaskQ/commit/b2c3417015110d381b2099434797cfcd64fbe593))
* resolve integration merge conflicts — lint, typecheck, and test fixes ([4eea47a](https://github.com/AZX-PBC-OSS/TaskQ/commit/4eea47a0ef52425a128abb14e27f4175642b9d18))
* resolve pyright type error in test_batch_enqueue result attribute access ([21c3cac](https://github.com/AZX-PBC-OSS/TaskQ/commit/21c3cac6e46072442a5f3c2ab949297054bcc6ff))
* restore released migration files to their main content so deployed checksums keep matching the package ([8552e1f](https://github.com/AZX-PBC-OSS/TaskQ/commit/8552e1f0c3ed2df58931abef14b36e81694e0026))
* **retry:** fold the reviewed taxonomy-adoption fixes — the curated client timeout names + the docs-contract enforcement ([#661](https://github.com/AZX-PBC-OSS/TaskQ/issues/661)) ([3d4ecfb](https://github.com/AZX-PBC-OSS/TaskQ/commit/3d4ecfb7c4cd8ab8745141bd36780f7b32d8fa82))
* **retry:** override delays are honored exactly — jitter spreads the computed curve only ([#657](https://github.com/AZX-PBC-OSS/TaskQ/issues/657)) ([4810545](https://github.com/AZX-PBC-OSS/TaskQ/commit/4810545052115db9573286e6af76631d1056a550))
* **retry:** saturate exponential backoff instead of raising OverflowError ([88726c7](https://github.com/AZX-PBC-OSS/TaskQ/commit/88726c7ae2468b077cd86eee31dc3f0c5ed7169f))
* **retry:** the taxonomy's suffix inference is opt-in — exact curated names by default ([#658](https://github.com/AZX-PBC-OSS/TaskQ/issues/658)) ([5f82d3f](https://github.com/AZX-PBC-OSS/TaskQ/commit/5f82d3f8e056b0206d61aadc0d99346abfecea76))
* review findings + add full-stack client integration tests ([f924c39](https://github.com/AZX-PBC-OSS/TaskQ/commit/f924c399b0b7d26c5356aab92ed9f0d29245454b))
* review follow-ups for the migration lock bound, the cron tick render and the fast-tier mismatch error ([8077362](https://github.com/AZX-PBC-OSS/TaskQ/commit/807736251e214da0f81e0a566a04bce6ebd39fdb))
* ruff __all__ sort in actor_config_ops.py ([de3ebc6](https://github.com/AZX-PBC-OSS/TaskQ/commit/de3ebc687d7bb745965f960ec4cb2395b651b397))
* ruff format ([76abb7f](https://github.com/AZX-PBC-OSS/TaskQ/commit/76abb7f151eff70b7e80c4c9fa70051573a8c168))
* ruff format on test files ([63c25ed](https://github.com/AZX-PBC-OSS/TaskQ/commit/63c25ed0faf828b830f9d5b8c9fce8d18150589d))
* SAML assertion replay and answered-request state live in Postgres, not per-process memory ([#430](https://github.com/AZX-PBC-OSS/TaskQ/issues/430)) ([cb3aaea](https://github.com/AZX-PBC-OSS/TaskQ/commit/cb3aaeac1e7797083df98ecd96bcdb7d892bab37))
* scope the cron commit-gate channel to the schema and guard the wake debug log ([50f4cce](https://github.com/AZX-PBC-OSS/TaskQ/commit/50f4ccee49cc5e77536d0013159d3bcfd5a13f5f))
* second-wave hardening from the red-team and adopter sweeps ([87048c9](https://github.com/AZX-PBC-OSS/TaskQ/commit/87048c9b2339bb1eaed22afaafdc5a8d1d2a6b46))
* **security:** replace orjson with meteorjson&gt;=3.13.0 to remediate PYSEC-2026-4403..4406 ([#956](https://github.com/AZX-PBC-OSS/TaskQ/issues/956)) ([84a8121](https://github.com/AZX-PBC-OSS/TaskQ/commit/84a81216925288d8145aa3c2a0bcb25cdd870188))
* **settings,cli,connections,doctor:** unify split-DSN resolution and is_dsn_configured() on TaskQSettings ([#909](https://github.com/AZX-PBC-OSS/TaskQ/issues/909)) ([b25324b](https://github.com/AZX-PBC-OSS/TaskQ/commit/b25324b9adb842597d077932cb605bf0d9286448))
* **settings:** cap schema_name at Postgres' 63-byte identifier limit ([7905fea](https://github.com/AZX-PBC-OSS/TaskQ/commit/7905fea7e058635a74884a87f2e91113f2f4be10))
* **settings:** validate schema_name via a hook so validate=False cannot skip it ([2538325](https://github.com/AZX-PBC-OSS/TaskQ/commit/2538325752a16e9ff060e879981db5b5b3824fbf))
* **settings:** validate worker identity fields at load time ([deddb16](https://github.com/AZX-PBC-OSS/TaskQ/commit/deddb1645a95ea735b0064b590628e5b3ab458c9))
* seven input monsters - NaN's forever-dirty buffer, NUL's blind skip, the seq overflow's immortal job, the JS precision freeze, the depth freeze, the name cap, the TOAST drag ([#521](https://github.com/AZX-PBC-OSS/TaskQ/issues/521)) ([dd65276](https://github.com/AZX-PBC-OSS/TaskQ/commit/dd652762fbf66cf19f7933f5b7e1d3b46f69f656))
* shared actor summaries, export ActorConfigRow, CLI schema test, e2e purge assertion, doc gaps ([e609b16](https://github.com/AZX-PBC-OSS/TaskQ/commit/e609b1613ddc664f0d2903ec8767b5b670c8ac8c))
* **shutdown:** model the bounded-close tail in the shutdown budget ([270f169](https://github.com/AZX-PBC-OSS/TaskQ/commit/270f1697b65841854e60999759510548a47a86da))
* SSE streams re-verify the session per tick; rotation and revocation reach live streams ([#428](https://github.com/AZX-PBC-OSS/TaskQ/issues/428)) ([0513034](https://github.com/AZX-PBC-OSS/TaskQ/commit/05130341f734a75d6ff806d7cc4e0d495470ebf7))
* **sso:** cache OIDC discovery/JWKS per issuer, scope the state cookie to the callback, and take logout to a CSRF-guarded POST ([#265](https://github.com/AZX-PBC-OSS/TaskQ/issues/265), [#266](https://github.com/AZX-PBC-OSS/TaskQ/issues/266), [#267](https://github.com/AZX-PBC-OSS/TaskQ/issues/267)) ([99ff254](https://github.com/AZX-PBC-OSS/TaskQ/commit/99ff2541f2a42d9e84e834fb7f039cbbb250adeb))
* **sso:** cache OIDC discovery/JWKS per issuer, scope the state cookie to the callback, and take logout to a CSRF-guarded POST ([#265](https://github.com/AZX-PBC-OSS/TaskQ/issues/265), [#266](https://github.com/AZX-PBC-OSS/TaskQ/issues/266), [#267](https://github.com/AZX-PBC-OSS/TaskQ/issues/267)) ([d86af70](https://github.com/AZX-PBC-OSS/TaskQ/commit/d86af707e7f7775660ecf65222b12594472e8a1c))
* **sso:** thread session_max_age_seconds into the SAML config ([1125953](https://github.com/AZX-PBC-OSS/TaskQ/commit/112595399d0003e6b0dc9a7875de5e850c122549))
* standardize 3 remaining non-kebab-case event names in _leader_sweeps.py ([1ead8f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/1ead8f1c4da603efa5089b7994bfde890a3e6a04))
* standardize leader connection close/keepalive labels ([aaae997](https://github.com/AZX-PBC-OSS/TaskQ/commit/aaae99753fa62448f49291a811b5038b4533f0ff))
* standardize structured log event names to kebab-case ([80dbf30](https://github.com/AZX-PBC-OSS/TaskQ/commit/80dbf30d7a5b458a60f8ba46b6b98f9d73e2c11a))
* state-change events consume the progress seq (the stream's total order) ([cbc9a33](https://github.com/AZX-PBC-OSS/TaskQ/commit/cbc9a33b86934f617b67265b320d903c6bfd3534))
* **sweeps:** a crash reclaim never wipes an in-flight operator cancel, the bulk-cancel drain runs as bounded fixpoint rounds, and queue overrides are documented first-placement-only ([#237](https://github.com/AZX-PBC-OSS/TaskQ/issues/237), [#238](https://github.com/AZX-PBC-OSS/TaskQ/issues/238), [#241](https://github.com/AZX-PBC-OSS/TaskQ/issues/241)) ([af7dd21](https://github.com/AZX-PBC-OSS/TaskQ/commit/af7dd2183b7826f00ea545918d979d6965dfb7dc))
* **sweeps:** the reclaim arm's deferral curve floors at MIN_DEFERRAL_INTERVAL ([6757839](https://github.com/AZX-PBC-OSS/TaskQ/commit/6757839bddfca7acc71c40431214e79aa5172f94))
* TaskQ.stream() on Postgres polls the job row through the pool every half second ([0f0d036](https://github.com/AZX-PBC-OSS/TaskQ/commit/0f0d036f36b8122e620b8a24ad1b7d8593197787))
* terminal-write retries get a third backoff step and a wall-time budget ([e9f26a6](https://github.com/AZX-PBC-OSS/TaskQ/commit/e9f26a60e70ca49027a281355bb484976f00f0ae))
* **test:** clear the SSE slot registry on BOTH sides of every test ([8dd2aec](https://github.com/AZX-PBC-OSS/TaskQ/commit/8dd2aec98d6639ef5d7d042328a66ad18d34c55b))
* **test:** drop the shadowed _ACQUIRE_TIMEOUT the watchdog commit left behind ([b21dcdf](https://github.com/AZX-PBC-OSS/TaskQ/commit/b21dcdfa47a10a0c31d7d6d458afc9382c39e382))
* **testing:** bound teardown schema drops and close pools before DROP to stop teardown self-deadlock ([#832](https://github.com/AZX-PBC-OSS/TaskQ/issues/832)) ([70fc11f](https://github.com/AZX-PBC-OSS/TaskQ/commit/70fc11f96fd9a3220ff5dee2975ff9f5844153d9))
* **testing:** close shared-container leak windows, surface teardown diagnostics, and add make_job_context() and worker_id ([#1000](https://github.com/AZX-PBC-OSS/TaskQ/issues/1000)) ([399f5a5](https://github.com/AZX-PBC-OSS/TaskQ/commit/399f5a5b6906b76190e7298219d137f702019d39))
* **testing:** fail closed on shared-container inspect, holder-registry, and teardown errors ([#1048](https://github.com/AZX-PBC-OSS/TaskQ/issues/1048)) ([d1b28b6](https://github.com/AZX-PBC-OSS/TaskQ/commit/d1b28b60ebb7a882073442a92a7acaf1fec319ef))
* **testing:** ignore removed containers in stale sweep and inherit ActorRef policy in register_stub ([#1023](https://github.com/AZX-PBC-OSS/TaskQ/issues/1023)) ([137e1ce](https://github.com/AZX-PBC-OSS/TaskQ/commit/137e1ce710fd842dc8cbc46c2005b1d2f8f59b11)), closes [#1008](https://github.com/AZX-PBC-OSS/TaskQ/issues/1008) [#1015](https://github.com/AZX-PBC-OSS/TaskQ/issues/1015)
* **testing:** make ChaosPool honour acquire(timeout=) with real asyncpg semantics ([235f32e](https://github.com/AZX-PBC-OSS/TaskQ/commit/235f32ebc9ac9ea9f18665da368ce0599298649d))
* **testing:** make otel/fixtures __all__ the true public surface ([#652](https://github.com/AZX-PBC-OSS/TaskQ/issues/652)) ([207c58c](https://github.com/AZX-PBC-OSS/TaskQ/commit/207c58cb2233fce461947d13bdee99dec233ed96))
* **testing:** mirror PG's bind-time NUL guard for payload/metadata on InMemory enqueue ([f7b3b23](https://github.com/AZX-PBC-OSS/TaskQ/commit/f7b3b239a290f33edc2cd4a8f804b32c9c28959a))
* **testing:** read sweep-guard images live from docker-compose.yml ([ebb90b2](https://github.com/AZX-PBC-OSS/TaskQ/commit/ebb90b2019b6532e491c6b6d50b1bed232dd68e4))
* **testing:** scope the shared test pair and holder registry per invocation ([350b0f0](https://github.com/AZX-PBC-OSS/TaskQ/commit/350b0f0501abae28d780710b146a6818138c04ed))
* **testing:** seed full ActorRef configuration in seed_actors and template helpers ([#1044](https://github.com/AZX-PBC-OSS/TaskQ/issues/1044)) ([95da632](https://github.com/AZX-PBC-OSS/TaskQ/commit/95da632fc5c6f9b31885398e7a50d95c714c2344))
* **testing:** the row-visit counter role create survives a lost cluster-level duplicate race ([#295](https://github.com/AZX-PBC-OSS/TaskQ/issues/295)) ([2dc6b1b](https://github.com/AZX-PBC-OSS/TaskQ/commit/2dc6b1b762f9c50f77aea788be01776b6789bd7c))
* **testing:** track shared-pair references by live holder pid, not creator labels ([c6ee1cc](https://github.com/AZX-PBC-OSS/TaskQ/commit/c6ee1cc424ca4b02dd3ce610a437ad7b8ad3f470))
* **test:** pass validated_payload in queue cap saturation test ([950502b](https://github.com/AZX-PBC-OSS/TaskQ/commit/950502ba0dc0935d74453b74a959c979ae01ddf2))
* **tests:** accept either unsettled-hook partial index in archive-candidate plan pins ([#842](https://github.com/AZX-PBC-OSS/TaskQ/issues/842)) ([746df4b](https://github.com/AZX-PBC-OSS/TaskQ/commit/746df4bb8078bc83793d9ee60f32dd7ee9e47d9c))
* **tests:** async child teardown suppresses ProcessLookupError like the supervisor ([926357c](https://github.com/AZX-PBC-OSS/TaskQ/commit/926357cebc7c624f6b32f2ab179d7af3f0eb6b97))
* **tests:** cron seeds come from the server clock, never the test process's ([d358696](https://github.com/AZX-PBC-OSS/TaskQ/commit/d3586962b0c2dfd60c3d7ad059fe906ad6ebea84))
* **tests:** don't return from finally in throwaway-schema fixture, add PEP 765 CI gate ([#867](https://github.com/AZX-PBC-OSS/TaskQ/issues/867)) ([a2dbbfb](https://github.com/AZX-PBC-OSS/TaskQ/commit/a2dbbfb8fbae9486278f9ff6dee0f0a36ff13934))
* **tests:** eliminate 100 Hz poller interference and single-tick noise in assembled worker idle test ([#859](https://github.com/AZX-PBC-OSS/TaskQ/issues/859)) ([27cb310](https://github.com/AZX-PBC-OSS/TaskQ/commit/27cb310893bae90837ac5c2bbb11ce962ad496ea))
* **tests:** eliminate EPQ two-waiter race and widen red-drill command timeout ([#924](https://github.com/AZX-PBC-OSS/TaskQ/issues/924)) ([2f53581](https://github.com/AZX-PBC-OSS/TaskQ/commit/2f535812248c315d41a961128ee0ebc4c3fb8b2b))
* **tests:** eliminate HITL pubsub LISTEN race and sync-body deadline CI flakes ([#783](https://github.com/AZX-PBC-OSS/TaskQ/issues/783)) ([66e5edf](https://github.com/AZX-PBC-OSS/TaskQ/commit/66e5edf4c7588129914735e9b4b6be90ec16ca25))
* **tests:** eliminate tree-stream and template-session test races and harden meteorjson guardrails ([#957](https://github.com/AZX-PBC-OSS/TaskQ/issues/957)) ([acce000](https://github.com/AZX-PBC-OSS/TaskQ/commit/acce0000420d60027bc1dba6e04964cffbde51f4))
* **tests:** evidence pin helpers no longer inherit CI GITHUB_EVENT_PATH ([#763](https://github.com/AZX-PBC-OSS/TaskQ/issues/763)) ([#773](https://github.com/AZX-PBC-OSS/TaskQ/issues/773)) ([dd59a60](https://github.com/AZX-PBC-OSS/TaskQ/commit/dd59a60aa1db7a734caa80c5e44d74ddd9c046db))
* **tests:** harden heartbeat overrun scheduling, sweep root deferral, and e2e heartbeat budget ([#833](https://github.com/AZX-PBC-OSS/TaskQ/issues/833)) ([8df02a4](https://github.com/AZX-PBC-OSS/TaskQ/commit/8df02a4949b20d1cd341473d8e0ecf612482d6e3))
* **tests:** honor TASKQ_TEST_PG_IMAGE and pre-pull postgres:18-alpine in CI ([#997](https://github.com/AZX-PBC-OSS/TaskQ/issues/997)) ([4e98dfe](https://github.com/AZX-PBC-OSS/TaskQ/commit/4e98dfe18fee3983390148fb9f0a290b15024d01))
* **tests:** key pg_locks handshake on delayed child xid and commit child 0 first in emit wake recovery test ([#861](https://github.com/AZX-PBC-OSS/TaskQ/issues/861)) ([6ef1c3d](https://github.com/AZX-PBC-OSS/TaskQ/commit/6ef1c3defdb36310b0764a374cfddf1c9d8aa7f5))
* **tests:** make visibility-map completion deterministic for plan-pin fixtures ([#834](https://github.com/AZX-PBC-OSS/TaskQ/issues/834)) ([c78f88a](https://github.com/AZX-PBC-OSS/TaskQ/commit/c78f88a0f38ebb66b1eb069f3823374425ac6e63))
* **tests:** register web_admin fixtures from the root conftest so interleaved args resolve (issue [#273](https://github.com/AZX-PBC-OSS/TaskQ/issues/273)) ([262f5c0](https://github.com/AZX-PBC-OSS/TaskQ/commit/262f5c09a68a1a604316a1512e1d641c6c179690))
* **tests:** register web_admin fixtures from the root conftest so interleaved args resolve (issue [#273](https://github.com/AZX-PBC-OSS/TaskQ/issues/273)) ([2ef0e90](https://github.com/AZX-PBC-OSS/TaskQ/commit/2ef0e906d57f96131a6e468ea73862baafba452c))
* **tests:** teardowns that follow forced server-side aborts close bounded ([3ceaab2](https://github.com/AZX-PBC-OSS/TaskQ/commit/3ceaab29aa81e6c362065782b9271fc2ab1c500d))
* **tests:** the breaking-change accuracy pins assert over the release range ([#255](https://github.com/AZX-PBC-OSS/TaskQ/issues/255)) ([ef359c2](https://github.com/AZX-PBC-OSS/TaskQ/commit/ef359c25c30eec5b6c000c169959cf2b1a608ec0))
* **tests:** the differential's memory clock is co-driven to the PG side's elapsed ([6d1cda9](https://github.com/AZX-PBC-OSS/TaskQ/commit/6d1cda93ce22c3822fdcfed1005d49d0bea86218))
* **tests:** the interrupt's own session read carries the datname scope ([1b54277](https://github.com/AZX-PBC-OSS/TaskQ/commit/1b54277aca25f3d52f7ae99e9b7ca0fc8fde2b37))
* **tests:** the interruption harness stops killing other workers, and the retry band matches the shipped jitter ([3acb50b](https://github.com/AZX-PBC-OSS/TaskQ/commit/3acb50bc1ac4b2a93af4f87c393d4fe04a004fd3))
* **tests:** the pins survive the CI environment, not just the dev one ([79916db](https://github.com/AZX-PBC-OSS/TaskQ/commit/79916db9c520426a114b0da304f521d7462b7cf8))
* **tests:** the re-review's six mechanical findings — the parent_id projection, the seeder's ledger key, the index pin, the dead lint directives, the tracked artifact, the honest wording ([b518316](https://github.com/AZX-PBC-OSS/TaskQ/commit/b518316dc9870e697a02c533aadb5561c296ae92))
* **tests:** the saturation-isolation throughput band survives a slow runner ([bdbe43a](https://github.com/AZX-PBC-OSS/TaskQ/commit/bdbe43a5c0b68c9ba79d652d639dd76892d37d8e))
* **tests:** the web_admin package init never skips: a skip there poisons any transitive importer, and the root conftest's import of the fixture module died at collection in the single-extra legs that install no fastapi (the modules gate themselves, the three the SSO round added now do too); the state-machine pins carry the sweep's running-to-pending arc the map now encodes ([1534d65](https://github.com/AZX-PBC-OSS/TaskQ/commit/1534d65a872e7a8ba7a238efb6b3d66d9798a35b))
* **tests:** wait for PG backend teardown in drop diagnostics and widen in-process health connect timeout ([#925](https://github.com/AZX-PBC-OSS/TaskQ/issues/925)) ([c2939a4](https://github.com/AZX-PBC-OSS/TaskQ/commit/c2939a4abbec7226d76e08bf8ae55d03d56f8a9e))
* **test:** the pgbouncer topology pin rides the production heartbeat budget — the 0.1s chaos-tier timer has no lane that survives it ([866a43f](https://github.com/AZX-PBC-OSS/TaskQ/commit/866a43f6665053f21250b44bf5bf24c469e63fc2))
* **test:** use None instead of MagicMock for finalizer_handle (type-safe) ([5a4c869](https://github.com/AZX-PBC-OSS/TaskQ/commit/5a4c869ea27b7be9bec4a84011a8a5cd5e09a9f6))
* the admin /history keyset seam covers every sort key; a refused cancel names the refusal ([#482](https://github.com/AZX-PBC-OSS/TaskQ/issues/482)) ([7144421](https://github.com/AZX-PBC-OSS/TaskQ/commit/7144421b2a2fe14a416f37f0a447738252e93164))
* the admin jobs page derives its pagination state from the cursor actually applied ([e4af40e](https://github.com/AZX-PBC-OSS/TaskQ/commit/e4af40e9dadb7937558a574e8f9b6ec521e7a202))
* the admin jobs page polls in live mode and SSE only brings a refresh forward ([296e191](https://github.com/AZX-PBC-OSS/TaskQ/commit/296e19114272c35c16609ca1a2bde5290ac60959))
* the admin LISTEN feed reports every reconnect with its cause ([a5c2cc4](https://github.com/AZX-PBC-OSS/TaskQ/commit/a5c2cc4f85d7150b51b02eba91be1d96aeb7ecd9))
* the admin live-mode poll refetches the page the operator is on instead of page one ([9a9bbd6](https://github.com/AZX-PBC-OSS/TaskQ/commit/9a9bbd66e48051050cdf2e4536d27b9251dd09ab))
* the admin run-now path reads the declared retry curve without breaking the admin import boundary ([75a98a0](https://github.com/AZX-PBC-OSS/TaskQ/commit/75a98a0e7b5e7fe79cbb42cb06a84fdcf7e504bc))
* the admin UI review - 9 pages frozen in real-time mode, an XSS-shaped inline handler, four unbounded renders, and the offline chrome repaired ([#570](https://github.com/AZX-PBC-OSS/TaskQ/issues/570)) ([7595b37](https://github.com/AZX-PBC-OSS/TaskQ/commit/7595b37ce1ce0c62f12948be25356f20ff742c27))
* the admin UI's remaining hygiene defects - archived detail reads its events, batches get a drilldown, the queues page stops double-fetching and lying about filters ([#558](https://github.com/AZX-PBC-OSS/TaskQ/issues/558)) ([9478dda](https://github.com/AZX-PBC-OSS/TaskQ/commit/9478dda29a7e6fb6e46c237a82f23b91e160cd03))
* the admin's prev-page turn stops stranding a row - the display truncation knows its direction ([#568](https://github.com/AZX-PBC-OSS/TaskQ/issues/568)) ([030bf50](https://github.com/AZX-PBC-OSS/TaskQ/commit/030bf50e656f9e9047d4e82c68206c95e56ed00e))
* the ANSI-grammar recovery - plain_cli_output strips rich's full escape grammar, every raw CLI matcher routes through the idiom ([#586](https://github.com/AZX-PBC-OSS/TaskQ/issues/586)) ([44e01ac](https://github.com/AZX-PBC-OSS/TaskQ/commit/44e01ac260bc18b938613525f80dc1c8f766195a))
* the archive candidate index is non-partial so the prune's generic plan stays bounded ([6c2b538](https://github.com/AZX-PBC-OSS/TaskQ/commit/6c2b53834a8f5450255c542a93934a66cd5bb693))
* the archive CTEs carry the status guards without the candidate row locks ([04fe933](https://github.com/AZX-PBC-OSS/TaskQ/commit/04fe933cd563be12c14af3e60ec9e7506d01044d))
* the batch reset's per-job batches-row write becomes a guarded skip ([#589](https://github.com/AZX-PBC-OSS/TaskQ/issues/589)) ([32787f3](https://github.com/AZX-PBC-OSS/TaskQ/commit/32787f3240eba39e0a9ca01f5db2f62d63bcce33))
* the batch-fast copy tier's stale wake pin expects the trigger's wake the fixup now carries ([4a431f8](https://github.com/AZX-PBC-OSS/TaskQ/commit/4a431f8a3fa1039089807d595f8db48be2b96dcf))
* the batch-fast tier classifies a cross-actor idempotency hit by one shared rule on both backends ([9b8aeaa](https://github.com/AZX-PBC-OSS/TaskQ/commit/9b8aeaadbdfbdd9d1ffdb16b200d968897ddff24))
* the browser-clock overlap guard and the meta-refresh floor ([#503](https://github.com/AZX-PBC-OSS/TaskQ/issues/503)) ([e5e9b66](https://github.com/AZX-PBC-OSS/TaskQ/commit/e5e9b6644bbe3b7e6c92a1272e7c1d362ea3d848))
* the cancel ladder owns every row its poll selects, registry entry or not ([#488](https://github.com/AZX-PBC-OSS/TaskQ/issues/488)) ([4a0ab54](https://github.com/AZX-PBC-OSS/TaskQ/commit/4a0ab540a052c485aa5d1a233b03b66239594832))
* the cancel-path terminal writes ride the same bounded retry as every other state write ([96ce0c1](https://github.com/AZX-PBC-OSS/TaskQ/commit/96ce0c1e30f62c95d0ceec9562dab5fd4a6c16c2))
* the canonical transition map carries the lease-expiry sweep's running-to-pending edge, and the ordering docs name the cross-actor rotation that cuts a dispatch round ([5f00d0c](https://github.com/AZX-PBC-OSS/TaskQ/commit/5f00d0c6855647c0dbbeb423effddb82afa4b03e))
* the cardinality soak's sweep counters accept the reclaim cap argument ([cbf21b0](https://github.com/AZX-PBC-OSS/TaskQ/commit/cbf21b04d67ed05dee6b7d6a3e427a2b4cd2c82a))
* the CI-runner robustness class - the post-SIGTERM body start, the clock-grid race, the refill race, the transport budgets ([#536](https://github.com/AZX-PBC-OSS/TaskQ/issues/536)) ([9275984](https://github.com/AZX-PBC-OSS/TaskQ/commit/927598485392c596d165701a56bfd9c03c05cacc))
* the claim-loss reconcile refunds the phantom attempt and un-stamps the never-started execution ([#469](https://github.com/AZX-PBC-OSS/TaskQ/issues/469)) ([3c1e10a](https://github.com/AZX-PBC-OSS/TaskQ/commit/3c1e10a0ed434b7c52d6e2114678d3adb234d771))
* the clock-skew walk serves the lock_expired tail exactly once; the ceiling's own stamp-lie bound disclosed ([#504](https://github.com/AZX-PBC-OSS/TaskQ/issues/504)) ([6c2be8b](https://github.com/AZX-PBC-OSS/TaskQ/commit/6c2be8bf0faf293e609fbf41498bc34d4431eb25))
* the completion handshake holds the batches row across the write, and the consumer honors the reissue (Area-7 review) ([#607](https://github.com/AZX-PBC-OSS/TaskQ/issues/607)) ([c12591e](https://github.com/AZX-PBC-OSS/TaskQ/commit/c12591e19bc1f52bfcd67ac877fd43318d7b7697))
* the consumer's queue dead-ends and the actor-config validation edge - the tutorial's digests queue consumed by no default worker, the result_ttl str that slipped past the guard ([#614](https://github.com/AZX-PBC-OSS/TaskQ/issues/614)) ([4643226](https://github.com/AZX-PBC-OSS/TaskQ/commit/464322623d7a48452d4cc3c70c0ceafc1a7dc801))
* the cron poison-calendar gate lands, progress_stream stops hanging on terminal jobs - wave-2 hardening ([#549](https://github.com/AZX-PBC-OSS/TaskQ/issues/549)) ([474ffe9](https://github.com/AZX-PBC-OSS/TaskQ/commit/474ffe98df33b0b66487b34b327499a2621457cc))
* the cron schedule never re-fires through a DST fall-back hour, and the admin cursor parse bounds its ints ([d093010](https://github.com/AZX-PBC-OSS/TaskQ/commit/d09301013d7f91cea3cdf16eef431cd0837836b5))
* the cron takeover recovery repairs a dead leader's auto-disables at ASSUME ([#506](https://github.com/AZX-PBC-OSS/TaskQ/issues/506)) ([5620651](https://github.com/AZX-PBC-OSS/TaskQ/commit/5620651953b49a4c44614737420f92b2212734ab))
* the decode boundary partitions user content from the row contract; the lying hmget container fails closed ([#510](https://github.com/AZX-PBC-OSS/TaskQ/issues/510)) ([2a4ac70](https://github.com/AZX-PBC-OSS/TaskQ/commit/2a4ac7016e4082f280deaa2ebbc63fcd10be8286))
* the dispatch ceiling - the denied claim re-probes locally, the empty round wakes on slot release, availability counts claim intents ([#530](https://github.com/AZX-PBC-OSS/TaskQ/issues/530)) ([3871762](https://github.com/AZX-PBC-OSS/TaskQ/commit/3871762c70d4528c8b333d523e83496abcbf09c0))
* the dogfood audit - the consumer's journey proven end-to-end, the PyPI name trap marked, the quickstart's dead ends closed ([#581](https://github.com/AZX-PBC-OSS/TaskQ/issues/581)) ([41422dd](https://github.com/AZX-PBC-OSS/TaskQ/commit/41422dd50183d80688e5658abe4cbbcc8c1d6d5d))
* the drain captures its exclusion after the pool acquire; the reconcile pin gets a co-tenancy tick budget ([#534](https://github.com/AZX-PBC-OSS/TaskQ/issues/534)) ([76d1229](https://github.com/AZX-PBC-OSS/TaskQ/commit/76d12290e4744f2b7950c09b11fea1a0f207149d))
* the drain's cancel fence lands; the claim-to-register window closes; the isolate transaction gets a command budget ([1564411](https://github.com/AZX-PBC-OSS/TaskQ/commit/1564411fa4b6104da92dd2ec15e1f6b4a441c2d9))
* the drain's exclusion list carries JobId where pyright's invariance demands it, and the fence pin's SQL seeds carry their noqa on the flagged line ([0993371](https://github.com/AZX-PBC-OSS/TaskQ/commit/0993371cf881cc41ab1e0d4e185bc3ce4bba917c))
* the drift guard accepts a migration's published history - the two-population deploy blocker removed for every downstream database ([#594](https://github.com/AZX-PBC-OSS/TaskQ/issues/594)) ([2822284](https://github.com/AZX-PBC-OSS/TaskQ/commit/2822284f3d4036c1c27e9a1ad9249fad8fa60cb2))
* the DST twin-coverage walk stops dropping claimed and cancelled twins - no more re-fires of delivered or operator-refused occurrences ([#556](https://github.com/AZX-PBC-OSS/TaskQ/issues/556)) ([820642d](https://github.com/AZX-PBC-OSS/TaskQ/commit/820642ddb9167eef0c1bc9c1ed53abe7e80e6c94))
* the event retention gap fails visible - the prune watermark gate with the EventRetentionGapError tripwire ([#513](https://github.com/AZX-PBC-OSS/TaskQ/issues/513)) ([6e9ca1d](https://github.com/AZX-PBC-OSS/TaskQ/commit/6e9ca1d2c1b7636811c2d51d69f9d654ac00d8cb))
* the evolved client delivers a trailing-seq terminal and closes the stream at poll-discovered terminal; the 486 attack pins salvaged onto it ([#489](https://github.com/AZX-PBC-OSS/TaskQ/issues/489)) ([e5e3b55](https://github.com/AZX-PBC-OSS/TaskQ/commit/e5e3b55865f3c8f84f6596f2eb95c2cc51512137))
* the float-constraint gate accepts non-class payload annotations ([8eefa58](https://github.com/AZX-PBC-OSS/TaskQ/commit/8eefa58446b12a26765091122080458956c3ed0c))
* the fork guard closes the fd/pipe/codec/pipeline bypasses; the child cannot touch the parent's wires ([#514](https://github.com/AZX-PBC-OSS/TaskQ/issues/514)) ([6950459](https://github.com/AZX-PBC-OSS/TaskQ/commit/6950459ecab259001389ba14fb88a7f87d3545a8))
* the four post-ship migration rewrites are restored byte-exact; the improvements they carried ship as new carrier migrations ([#592](https://github.com/AZX-PBC-OSS/TaskQ/issues/592)) ([fbb6db3](https://github.com/AZX-PBC-OSS/TaskQ/commit/fbb6db3961cb58acadde8f04b5fe90830c227050))
* the heartbeat's gated lease renewal rides jobs_running_lock_expires_idx instead of visiting the worker's whole running fleet every beat ([#623](https://github.com/AZX-PBC-OSS/TaskQ/issues/623)) ([d33e12c](https://github.com/AZX-PBC-OSS/TaskQ/commit/d33e12c3b7225a7b2b507ce6d9a6b6625a3d08bb))
* the idempotency round 2 - the drain's double refund, the popped pair's re-registration, the poll's 304 hiding a terminal ([#492](https://github.com/AZX-PBC-OSS/TaskQ/issues/492)) ([9daf804](https://github.com/AZX-PBC-OSS/TaskQ/commit/9daf804c134fa5ddaf3c1d73c8cdd88d3cb35382))
* the interaction repairs - the insights page's one-transport-per-mode contract, the release walk depth, and the mode truth named in the docs ([#579](https://github.com/AZX-PBC-OSS/TaskQ/issues/579)) ([f415da6](https://github.com/AZX-PBC-OSS/TaskQ/commit/f415da6fabf4bac6b8b34bd14c4beae42b176c65))
* the isolate cascade's wall-clock floor covers the teardown's close and the last good beat's tail ([20d0997](https://github.com/AZX-PBC-OSS/TaskQ/commit/20d09972a8fbd5729780d066a7fff5e20d3ea8c0))
* the job_row_decode bench feeds the fence epoch today's decoder reads ([#619](https://github.com/AZX-PBC-OSS/TaskQ/issues/619)) ([c5268ba](https://github.com/AZX-PBC-OSS/TaskQ/commit/c5268baf59e6889dc278e6a5278b9f094e76f4f9))
* the knob's classification table catches up to [#596](https://github.com/AZX-PBC-OSS/TaskQ/issues/596)'s rename - the shutdown pg-write-failure family classified, the key-log-events table un-drifted ([#608](https://github.com/AZX-PBC-OSS/TaskQ/issues/608)) ([3af00b9](https://github.com/AZX-PBC-OSS/TaskQ/commit/3af00b97f32ab1b7e14ae50a55a1170167f47a95))
* the leader gaps' bound is the either-signal predicate; the demotion-cut ladder in both loops; the archive copy pinned ([#505](https://github.com/AZX-PBC-OSS/TaskQ/issues/505)) ([1e7bba4](https://github.com/AZX-PBC-OSS/TaskQ/commit/1e7bba45b9176fb66af1257dc75a103c4e6b78c9))
* the lease-renewal gate is judged in the lease domain; the skew-band renewal pin tightened ([#502](https://github.com/AZX-PBC-OSS/TaskQ/issues/502)) ([b3057cf](https://github.com/AZX-PBC-OSS/TaskQ/commit/b3057cf81e480060908725958d6a41513a439535))
* the lifecycle edges' retry tells the truth - the rowcount gate, the outcome-reported deregister, the gated flag clear ([#509](https://github.com/AZX-PBC-OSS/TaskQ/issues/509)) ([d66c0fe](https://github.com/AZX-PBC-OSS/TaskQ/commit/d66c0fe19fa9ac50799db3c8a8855c64dccd64ee))
* the log scrub masks bearer tokens, JWT shapes, and AWS signatures ([#413](https://github.com/AZX-PBC-OSS/TaskQ/issues/413)) ([9b85b25](https://github.com/AZX-PBC-OSS/TaskQ/commit/9b85b25a8f29195315d5684c2f4f67dc2a5ef86c))
* the memory twin drops a key's index entry when its row archives; 13 idempotency pins ([#456](https://github.com/AZX-PBC-OSS/TaskQ/issues/456)) ([0d84b53](https://github.com/AZX-PBC-OSS/TaskQ/commit/0d84b53ebee06f14f269a5418d1fa21766769f1a))
* the memory twin enforces the Layer-2 singleton unique constraint; the differential pins the refusal shape ([#448](https://github.com/AZX-PBC-OSS/TaskQ/issues/448)) ([41054af](https://github.com/AZX-PBC-OSS/TaskQ/commit/41054afec660e1a16a8e330ca4b8185c587bca54))
* the metrics review - TaskQDispatchLatencyHigh fired permanently on a healthy fleet; all 22 alerts evaluated by promtool; cardinality pinned at fleet scale ([#576](https://github.com/AZX-PBC-OSS/TaskQ/issues/576)) ([c78f236](https://github.com/AZX-PBC-OSS/TaskQ/commit/c78f236d80c83c5b93989914538d2b5f01348310))
* the migration freeze's three stale pins catch up to [#592](https://github.com/AZX-PBC-OSS/TaskQ/issues/592)'s carrier - the manifest pinned 01.00.05's post-ship amendment (38b328db) while the file's released bytes (f8a5496c) are what [#592](https://github.com/AZX-PBC-OSS/TaskQ/issues/592) restored and the carrier now carries the constraints; the all-transactional pin allowlists the framework's first intentional no-transaction user; the no-transaction ledger pin asserts the recorded path matches each migration's declared one ([b626fd5](https://github.com/AZX-PBC-OSS/TaskQ/commit/b626fd51d89e18029be949e82db739ccb720cad2))
* the migration runner's ledger upgrade waits for its table lock under the DDL bound ([0cc822a](https://github.com/AZX-PBC-OSS/TaskQ/commit/0cc822a7e2933306f7731814eb17826119ba2be6))
* the never-started refund arms enforce their premise with data - the ledger cannot be charged for an attempt that never ran ([#493](https://github.com/AZX-PBC-OSS/TaskQ/issues/493)) ([bab8c1f](https://github.com/AZX-PBC-OSS/TaskQ/commit/bab8c1fde1e1a2995b067a355f06975b48764219))
* the operator's flows reviewed end-to-end - doctor's stranded scan honours worker liveness again, and every documented flow runs as a test ([#573](https://github.com/AZX-PBC-OSS/TaskQ/issues/573)) ([13a8c95](https://github.com/AZX-PBC-OSS/TaskQ/commit/13a8c95d39705be1ad266c37b53d8702351c185c))
* the opt-in tier gate ignores tier directories at collection and reports the files it strips ([2e750b3](https://github.com/AZX-PBC-OSS/TaskQ/commit/2e750b36082f0caee5084f0305ec83fce21f794b))
* the PG poll stream survives a transient pool error instead of killing the stream ([10d409e](https://github.com/AZX-PBC-OSS/TaskQ/commit/10d409ed0938ab5dfb625b4da7f243cb5a070015))
* the PG state boundary - the row IS the reply ([#610](https://github.com/AZX-PBC-OSS/TaskQ/issues/610)) ([b060c12](https://github.com/AZX-PBC-OSS/TaskQ/commit/b060c129190185a3da38d5ffaaef71400750b29e))
* the progress flush and the once-a-day sweeps RESUME after an unexpected error ([#507](https://github.com/AZX-PBC-OSS/TaskQ/issues/507)) ([1ef1ad7](https://github.com/AZX-PBC-OSS/TaskQ/commit/1ef1ad7cd221e7e5b02345dcb63d37b948a5cbe2))
* the prune's archive CTE cannot delete a row a concurrent retry just brought back to life ([98b5c31](https://github.com/AZX-PBC-OSS/TaskQ/commit/98b5c31db1adbe8426140d2a6f55f0c076ed17d9))
* the prune's archive CTE cannot delete a row a concurrent retry retried, and its generic plan stays index-bounded ([6b63d52](https://github.com/AZX-PBC-OSS/TaskQ/commit/6b63d52bc4f9768709410b1731a6c97864c0b24e))
* the prune's archive write re-checks the terminal status at lock time, so a retried job cannot be archived as a ghost ([54e9651](https://github.com/AZX-PBC-OSS/TaskQ/commit/54e9651a0c38030d4d18f77030e54bba65cdb9f3))
* the prune's reduced tier arms on any repeated failure; the lease-floor warning fires without the watchdog ([#423](https://github.com/AZX-PBC-OSS/TaskQ/issues/423)) ([9ae5061](https://github.com/AZX-PBC-OSS/TaskQ/commit/9ae506170f6a38917a73f9f14fad66505de09d75))
* the queue-wait and stranded-queue docstrings describe the behavior in taskq's own terms and the dispatch payload-validation spy reads its re-export cleanly ([b68ec17](https://github.com/AZX-PBC-OSS/TaskQ/commit/b68ec17980ef5c015e21548606fd8aaee6dda4ee))
* the RDS IAM provider builds its boto3 client once ([ffee57e](https://github.com/AZX-PBC-OSS/TaskQ/commit/ffee57e468ffab7cc72bc74263ef4806204a0271))
* the real-pool differential rides the suite's Postgres; a dead lane can no longer hide behind a skip ([#449](https://github.com/AZX-PBC-OSS/TaskQ/issues/449)) ([72ce50e](https://github.com/AZX-PBC-OSS/TaskQ/commit/72ce50e0c583e28470056390117bdb6d2f55aebf))
* the red-team re-attack wave closed — audit-truthful reclaim arms, whole-bucket slot reclamation, monotone keyed marks, derived-scope shadowing, bounded DI first-use, and assignment-routed re-pend tails ([3fbe36d](https://github.com/AZX-PBC-OSS/TaskQ/commit/3fbe36d62d8436dd356cc6b096077198ea84b145))
* the red-team re-attack wave closed — audit-truthful reclaim arms, whole-bucket slot reclamation, monotone keyed marks, derived-scope shadowing, bounded DI first-use, and assignment-routed re-pend tails ([#203](https://github.com/AZX-PBC-OSS/TaskQ/issues/203)) ([2d01761](https://github.com/AZX-PBC-OSS/TaskQ/commit/2d0176160696a619e3dfbd1720f8fdeb35874cfc))
* the redis fallback absorbs readonly and oom rejections; the health token docs state their real scope ([#421](https://github.com/AZX-PBC-OSS/TaskQ/issues/421)) ([4a8e919](https://github.com/AZX-PBC-OSS/TaskQ/commit/4a8e91982aff5e2d5bad819b6d6ef9647c65c505))
* the refund races the reclaim writers' ledger INSERTs - the standing-claim fence (the un-stamped started_at is the void marker) ([#543](https://github.com/AZX-PBC-OSS/TaskQ/issues/543)) ([2a1b60f](https://github.com/AZX-PBC-OSS/TaskQ/commit/2a1b60fac601ccf93ff187b032507b9169d3965b))
* the retention-policy floor's ownership claim - a paused policy job owns nothing and both sweeps run full range ([#615](https://github.com/AZX-PBC-OSS/TaskQ/issues/615)) ([b1f1b1e](https://github.com/AZX-PBC-OSS/TaskQ/commit/b1f1b1e9b9fb947e50fec23a50fe64790c0ae18f))
* the retry budget is the enqueue declaration and no registration moves it; the rule-file audit maps the flush-failure series; the field-count and double-signature pins carry the new surface ([155d13a](https://github.com/AZX-PBC-OSS/TaskQ/commit/155d13ad6fd426d4f12f55c0a6eb3e3924f3729f))
* the saturation pins skip their measurements under coverage tracing ([ba8b6cf](https://github.com/AZX-PBC-OSS/TaskQ/commit/ba8b6cfa531dba2c0b2ce6c10c061f947a11770f))
* the settings env cascade rejects empty and non-finite values; the CLI's older-than parse catches overflow ([39245b8](https://github.com/AZX-PBC-OSS/TaskQ/commit/39245b84253170829ad7857e033392142c42aa85))
* the shutdown's operator verdict - a cancel racing a SIGTERM can no longer terminalise abandoned ([#596](https://github.com/AZX-PBC-OSS/TaskQ/issues/596)) ([56e97ed](https://github.com/AZX-PBC-OSS/TaskQ/commit/56e97ed3fd3ea0ac84b7b7c2f117cf673974a3fd))
* the snoozer counts deferral cycles ([55f1c77](https://github.com/AZX-PBC-OSS/TaskQ/commit/55f1c77e1c4759e1e9427cb00098ea105dc01a76))
* the SQL error families route - the deadline/probe tuples, the decode audit's BaseException fallbacks ([#517](https://github.com/AZX-PBC-OSS/TaskQ/issues/517)) ([8dec37d](https://github.com/AZX-PBC-OSS/TaskQ/commit/8dec37de8ac563e38d98552683112833a19bdc61))
* the SSE cursor validation gap + the pubsub leak window; the lifecycle fail-visible contracts pinned ([#547](https://github.com/AZX-PBC-OSS/TaskQ/issues/547)) ([9064d22](https://github.com/AZX-PBC-OSS/TaskQ/commit/9064d223d512b46c26e1efca33eee8ee976f3306))
* the supervisor forwards SIGHUP instead of dying, the default shutdown_grace covers the children's 82s worst case, and migration checksum drift fails closed ([17bc93d](https://github.com/AZX-PBC-OSS/TaskQ/commit/17bc93d6db84d6d2add1dedbce66674dc68350a2))
* the sweep-stall health bound anchors on the monotonic domain ([#495](https://github.com/AZX-PBC-OSS/TaskQ/issues/495)) ([7d3a990](https://github.com/AZX-PBC-OSS/TaskQ/commit/7d3a990fe5155654a4416e9ddb04cc0a66c79fbc))
* the testing surfaces match the production call contract ([96daded](https://github.com/AZX-PBC-OSS/TaskQ/commit/96daded709b6cb39b3a999f750120075658fc242))
* the testing twin's in-batch idempotency refusal is atomic with a compensating rollback ([5b07769](https://github.com/AZX-PBC-OSS/TaskQ/commit/5b07769494ac6048e78db480b6574400e69106df))
* the three storage modes are first-class - TSL, Apache-license, and vanilla — the Azure deployment blocker is closed ([#574](https://github.com/AZX-PBC-OSS/TaskQ/issues/574)) ([bea355f](https://github.com/AZX-PBC-OSS/TaskQ/commit/bea355f7cbcb94e19f037404393c1e4b49351430))
* the transition map carries the lease-expiry sweep's running-to-pending edge; the ordering docs name the cross-actor rotation ([#310](https://github.com/AZX-PBC-OSS/TaskQ/issues/310)) ([25b41a6](https://github.com/AZX-PBC-OSS/TaskQ/commit/25b41a6a72cf22ab31cf41c2107fc57f1734633a))
* the twin's attempt ledger keeps first per epoch like PostgreSQL; the state machine gets its fuzzing property suite ([#398](https://github.com/AZX-PBC-OSS/TaskQ/issues/398)) ([d539bc4](https://github.com/AZX-PBC-OSS/TaskQ/commit/d539bc4ba3db19204ab85aea0dfd6d2e6473efe1))
* the unheld walk never abandons parked or intent-held rows ([#494](https://github.com/AZX-PBC-OSS/TaskQ/issues/494)) ([5c17ce4](https://github.com/AZX-PBC-OSS/TaskQ/commit/5c17ce4e6455a15f2584fca7f110211a16f3bd96))
* the vulnerability hardening - both images to zero known Python CVEs, every floating pin closed, the supply chain verified ([#571](https://github.com/AZX-PBC-OSS/TaskQ/issues/571)) ([686dc6c](https://github.com/AZX-PBC-OSS/TaskQ/commit/686dc6cf5189ddae3deab5365124a9206fc1e58e))
* the worker warns at startup when progress fanout cannot publish ([#424](https://github.com/AZX-PBC-OSS/TaskQ/issues/424)) ([dd827ce](https://github.com/AZX-PBC-OSS/TaskQ/commit/dd827ced085523de75bb26a456398467568a1332))
* the workgroup monitor keeps ticking while one child backs off; the review's fake registries carry the claim-intent surface ([278ea65](https://github.com/AZX-PBC-OSS/TaskQ/commit/278ea65560ab4f28a94d23c74c1a264e981ae458))
* the zombie ack-lost read-back + the relay's half-close discipline - the close is on every exit path ([#520](https://github.com/AZX-PBC-OSS/TaskQ/issues/520)) ([69bcd50](https://github.com/AZX-PBC-OSS/TaskQ/commit/69bcd503893df76b234a2bf0b057e388fdccb8ad))
* **timescale:** apply write-arm retention floor, custom-plan pruning, and bounded timeout to sweep_expired_events ([#949](https://github.com/AZX-PBC-OSS/TaskQ/issues/949)) ([e742c50](https://github.com/AZX-PBC-OSS/TaskQ/commit/e742c505a53d1f5c4eb5b446325f2a541ea2e53a))
* truthful cancel origins and isolate reclaims on the reclaim feed ([a36fabc](https://github.com/AZX-PBC-OSS/TaskQ/commit/a36fabc968ecd0be3632804c39f97edb4397cba9))
* two cross-PR holes on the combined main - the run-now singleton bypass and the rate-limit-reset outage shape ([#454](https://github.com/AZX-PBC-OSS/TaskQ/issues/454)) ([e3ea1db](https://github.com/AZX-PBC-OSS/TaskQ/commit/e3ea1dbe01d38b472e85db7c7a0b2a4c1ba5f25d))
* **types:** satisfy pyright strict on the hardening changes ([8ea5677](https://github.com/AZX-PBC-OSS/TaskQ/commit/8ea5677b28ceb5f003111f0ef3b6954efa5b41b8))
* **ui:** the admin pool rotation is armed after app.state is populated ([b10207b](https://github.com/AZX-PBC-OSS/TaskQ/commit/b10207b6139185b7a63ca32daaea5de48bd1015b))
* use gt=0 instead of ge=0.1 for interval settings ([f4a1bf2](https://github.com/AZX-PBC-OSS/TaskQ/commit/f4a1bf2565a238f5ac95b1b94812e30072fc7648))
* validate settings that crash at runtime instead of load time ([1b19d01](https://github.com/AZX-PBC-OSS/TaskQ/commit/1b19d0181ea79b8386d8b907a003f0bb2abbbced))
* **validation:** re-anchor the queue/tag/keyed-key regexes with \A...\Z ([83ab3da](https://github.com/AZX-PBC-OSS/TaskQ/commit/83ab3dab05a20f239764c65c2ecd97f5daa7a77f))
* **validation:** run the queue-name validator at the enqueue and actor chokepoints ([2470b2f](https://github.com/AZX-PBC-OSS/TaskQ/commit/2470b2f6a925a81fdc134e823a777fccbe5fa5ef))
* **web-admin:** fix sub-app mount prefix, gate flow SSE sessions, support strict style CSP, and add post-auth hooks and workflow opt-out ([#996](https://github.com/AZX-PBC-OSS/TaskQ/issues/996)) ([0f0109e](https://github.com/AZX-PBC-OSS/TaskQ/commit/0f0109eac5353ab20942cba7d5af8034a939b6dc))
* **web-admin:** isolate bare-prefix redirect from dynamic dependencies and reject unsafe query bytes ([#1020](https://github.com/AZX-PBC-OSS/TaskQ/issues/1020)) ([b12471d](https://github.com/AZX-PBC-OSS/TaskQ/commit/b12471d27ecc084aa141ba3c488c01c81d5f561c)), closes [#1012](https://github.com/AZX-PBC-OSS/TaskQ/issues/1012)
* **web-admin:** isolate embedded host exception handlers and per-app caches ([#872](https://github.com/AZX-PBC-OSS/TaskQ/issues/872)) ([827ccf7](https://github.com/AZX-PBC-OSS/TaskQ/commit/827ccf76d0981772386ca0788b0450693e6f2dde))
* **web-admin:** remove inline scripts and switch to @alpinejs/csp for strict host CSP compatibility ([#951](https://github.com/AZX-PBC-OSS/TaskQ/issues/951)) ([d8d5a7b](https://github.com/AZX-PBC-OSS/TaskQ/commit/d8d5a7b692fe127e99866def1857e2c4191e29f3))
* **web-admin:** suppress admin-ui-no-redis-client warning when wired client sets enable_redis=False ([#1032](https://github.com/AZX-PBC-OSS/TaskQ/issues/1032)) ([b194014](https://github.com/AZX-PBC-OSS/TaskQ/commit/b194014b61cc030993daa74f70848705c81c4583))
* **web,backend,workflows:** enforce TASKQ_ADMIN_ACQUIRE_TIMEOUT across all admin pool checkouts ([#910](https://github.com/AZX-PBC-OSS/TaskQ/issues/910)) ([ae44ae6](https://github.com/AZX-PBC-OSS/TaskQ/commit/ae44ae6c5993a290d47d34fd0d4070bdd38319a6))
* **web:** admin pages could be framed and UI-redressed; CSRF cookie lost Secure behind TLS termination ([6d1b615](https://github.com/AZX-PBC-OSS/TaskQ/commit/6d1b615c124dd49bfa4b31bca2814d4950ab0bde))
* **web:** admin session cookie was sent to the whole host origin, and an empty group allowlist was silent ([b137be8](https://github.com/AZX-PBC-OSS/TaskQ/commit/b137be888833feb532b0d45239af10d1e73bb706))
* **web:** cap concurrent SSE connections on both uncapped streams ([1195d61](https://github.com/AZX-PBC-OSS/TaskQ/commit/1195d61779ab0998683237b821af86ee9c6c8d76))
* **web:** every request handler's pool checkout and Redis read is bounded ([66e5bcc](https://github.com/AZX-PBC-OSS/TaskQ/commit/66e5bcc7aa7b6323a85e0206c7b0f97bff3f9963))
* **web:** harden embedded FastAPI admin mount state, SSE lease budgets, and routing ([#868](https://github.com/AZX-PBC-OSS/TaskQ/issues/868)) ([d338b9d](https://github.com/AZX-PBC-OSS/TaskQ/commit/d338b9d5fad05c96fe9c8eca783e24f38d526985))
* **web:** progress recovery skips empty snapshots ([#478](https://github.com/AZX-PBC-OSS/TaskQ/issues/478)) ([358ec23](https://github.com/AZX-PBC-OSS/TaskQ/commit/358ec238772dd56e9b49d1f04bc9740c388cbdb8))
* **web:** the admin /jobs lease_expired flag carves out rows with a cancel in flight ([e271577](https://github.com/AZX-PBC-OSS/TaskQ/commit/e2715772193577a2d07ad0ea724a325f920f725a))
* **web:** the admin /jobs lease_expired flag carves out rows with a cancel in flight, the same carve-out the running-lease-expired gauge applies ([10fd682](https://github.com/AZX-PBC-OSS/TaskQ/commit/10fd6828a9fc675b1ec9f6b48cdbe0a5c384db88))
* **web:** the admin progress driver loads in polling mode and the redis probe answers from the mounted router ([11e4e09](https://github.com/AZX-PBC-OSS/TaskQ/commit/11e4e09b5358fc69a9e553799400ae881ef76ad4))
* **web:** the admin templates keep header and cell alignment, styled history, contrast pairs and disabled pagination ends ([eae5759](https://github.com/AZX-PBC-OSS/TaskQ/commit/eae5759179735e5d90f7f494608bac53538defee))
* **web:** the batches page checks out through the bounded admin pool and the scripted test pools accept the checkout timeout ([e323691](https://github.com/AZX-PBC-OSS/TaskQ/commit/e323691acf17f4b403be853ad992a3a18fbf99d1))
* **web:** the job cancel redirect carries the host base path ([22c20b5](https://github.com/AZX-PBC-OSS/TaskQ/commit/22c20b51305cc7aee4b1cebbc8e5ca6f73d1abd8))
* **web:** the portal's polling fallback gets loud degradation logs and a flicker-free first-class poll ([#487](https://github.com/AZX-PBC-OSS/TaskQ/issues/487)) ([51f2628](https://github.com/AZX-PBC-OSS/TaskQ/commit/51f2628e8aa2c99bb4978a738bee090f127510c7))
* worker startup refuses an unsupportable ErrorReporter scope and the dispatch guard degrades instead of failing every job ([5a9c33d](https://github.com/AZX-PBC-OSS/TaskQ/commit/5a9c33d098c2853e330c77192d827f12c0dbdeb0))
* **worker,client,testing:** unify heartbeat loop clock, skip Redis subscribe acks, and harden test reliability ([#1027](https://github.com/AZX-PBC-OSS/TaskQ/issues/1027)) ([e45b5a7](https://github.com/AZX-PBC-OSS/TaskQ/commit/e45b5a789a2544c4efc88efdeccd55708804a517))
* **worker,obs:** recover committed terminal writes after lost acknowledgements and guard OTLP notify registries ([#1029](https://github.com/AZX-PBC-OSS/TaskQ/issues/1029)) ([7ca014f](https://github.com/AZX-PBC-OSS/TaskQ/commit/7ca014f1b7c0e093b250fc48cbf0769210f805b0))
* **worker:** a shutdown release is held back until the interrupted actor has provably exited — the sync-actor double-run across deploys is closed, and the cancellation always propagates ([#232](https://github.com/AZX-PBC-OSS/TaskQ/issues/232), [#233](https://github.com/AZX-PBC-OSS/TaskQ/issues/233)) ([f352cea](https://github.com/AZX-PBC-OSS/TaskQ/commit/f352ceabfb8f96ecd0b3f866c620484763de1dac))
* **worker:** a tcp probe port that cannot bind refuses the startup; a unix-socket collision warns and boots ([1e522e6](https://github.com/AZX-PBC-OSS/TaskQ/commit/1e522e6a9f9466a58e008f586c6eeef9deb90c97))
* **worker:** a won-but-unassumable leader hands the lease back once its trust window is spent, and a health socket collision still binds the TCP probe ([#234](https://github.com/AZX-PBC-OSS/TaskQ/issues/234), [#245](https://github.com/AZX-PBC-OSS/TaskQ/issues/245)) ([3c6f949](https://github.com/AZX-PBC-OSS/TaskQ/commit/3c6f9490d1924718cf2f7c1266b1480731a4d9b4))
* **worker:** address PR [#39](https://github.com/AZX-PBC-OSS/TaskQ/issues/39) follow-up findings + parallel review fixes ([c906187](https://github.com/AZX-PBC-OSS/TaskQ/commit/c906187251a32c41ad90efb7e1c0fbecd8ab822e))
* **worker:** address XBeg9's PR [#39](https://github.com/AZX-PBC-OSS/TaskQ/issues/39) follow-up findings ([7d27029](https://github.com/AZX-PBC-OSS/TaskQ/commit/7d27029224926bf2d3d1f99898c67cb6f3a71c00))
* **worker:** admission denials reschedule without spending retry budget or writing rows ([25545c2](https://github.com/AZX-PBC-OSS/TaskQ/commit/25545c2a2d84c4843805d6a7bd8377fd592da3e4))
* **worker:** bound cron ticks against hung payload factories with committed telemetry ([9f8f45d](https://github.com/AZX-PBC-OSS/TaskQ/commit/9f8f45dfd0fb779f02b49e7f72e124c28533f9bd))
* **worker:** bound the Redis drain retry instead of hanging on a wedged socket ([188bcb2](https://github.com/AZX-PBC-OSS/TaskQ/commit/188bcb2981019112486c118cb0d665bad2700cd0))
* **worker:** bounded job_events retention sweep and fail-closed idle-bucket veto ([ed7d1be](https://github.com/AZX-PBC-OSS/TaskQ/commit/ed7d1be3d4e0ab21115418639287535f70fa649c))
* **worker:** carry slot-pool init hooks without proxy setattr and apply dedicated-conn setup inside the factory ([839bb97](https://github.com/AZX-PBC-OSS/TaskQ/commit/839bb97ad119a2816ed3aa162cd53616c86d3c7d))
* **worker:** exit-code contract, CLI rename, handler return values, validation ([1348597](https://github.com/AZX-PBC-OSS/TaskQ/commit/13485977a6fd6685492ee990155067771a83f9ba))
* **worker:** forget drain monitor liveness registration on exit ([09e3774](https://github.com/AZX-PBC-OSS/TaskQ/commit/09e3774c0fcd62a0f727a9cabf64a61dc11afce4))
* **worker:** hold maintenance leadership on a row-borne lease with a bounded failover ([5f51b28](https://github.com/AZX-PBC-OSS/TaskQ/commit/5f51b28eba795097eb2369221d3ea1547d343917))
* **worker:** interrupt leader, heartbeat, and notify sleeps on shutdown ([#817](https://github.com/AZX-PBC-OSS/TaskQ/issues/817)) ([1d20193](https://github.com/AZX-PBC-OSS/TaskQ/commit/1d2019333705ffb6f3a28edfe6770766efc3ade9))
* **worker:** make isolate_self and non-orchestrator shutdowns park the election loop ([#823](https://github.com/AZX-PBC-OSS/TaskQ/issues/823)) ([a08e607](https://github.com/AZX-PBC-OSS/TaskQ/commit/a08e607fc6da9067ca1ee3c5eb358f3f043eb918))
* **worker:** phase-aware migration boot guard and slot connection session state ([717cea6](https://github.com/AZX-PBC-OSS/TaskQ/commit/717cea60b30bb90331489f6a8bfd838aa3f54e70))
* **worker:** register the drain monitor's worst-case tick gap ([a3fe701](https://github.com/AZX-PBC-OSS/TaskQ/commit/a3fe7014a3ec931ab688deb9a2a349985bee372c))
* **worker:** release in-flight work with a refunded attempt on shutdown ([f0694e3](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0694e38a609e75e1dac654154690135fac662fd))
* **worker:** resolve operator cancel vs SIGTERM races and post-drain SIGTERM exit ([#786](https://github.com/AZX-PBC-OSS/TaskQ/issues/786)) ([72d9f22](https://github.com/AZX-PBC-OSS/TaskQ/commit/72d9f227f5c5c094361d904ee5b35bf3f30a40a7))
* **worker:** scope shutdown hand-back and self-isolation to (job_id, claim_epoch) ([#791](https://github.com/AZX-PBC-OSS/TaskQ/issues/791)) ([c6c2c85](https://github.com/AZX-PBC-OSS/TaskQ/commit/c6c2c8595b3603fde98d9d965891113828e3d2a7))
* **worker:** stop() never unlinks a socket path this server never bound ([3a429b5](https://github.com/AZX-PBC-OSS/TaskQ/commit/3a429b51daf7d85d1d0421f87dc878122824817a))
* **worker:** the credential providers a worker's factories declare are released at shutdown ([e7d2eb3](https://github.com/AZX-PBC-OSS/TaskQ/commit/e7d2eb36158ba3d6c08a625c8c9b4798815b96ec))
* **worker:** the cron tick's cut transaction is repaired, not inherited ([#735](https://github.com/AZX-PBC-OSS/TaskQ/issues/735)) ([e0447e3](https://github.com/AZX-PBC-OSS/TaskQ/commit/e0447e3f795df005e9775aa398f85b1d33ed6cf8))
* **worker:** the deadline path's row survives the rollback's collision with a hostile unwind ([#511](https://github.com/AZX-PBC-OSS/TaskQ/issues/511)) ([6a07ac5](https://github.com/AZX-PBC-OSS/TaskQ/commit/6a07ac5120b32919556dc557d32e0a9f372610ae))
* **worker:** the start_to_close timeout re-pend waits for a sync actor's provable exit ([#286](https://github.com/AZX-PBC-OSS/TaskQ/issues/286)) ([7232b96](https://github.com/AZX-PBC-OSS/TaskQ/commit/7232b96b474d797e5d1d96acc05f6e052223d510))
* **worker:** the start_to_close timeout re-pend waits for a sync actor's provable exit ([#286](https://github.com/AZX-PBC-OSS/TaskQ/issues/286)) ([7accd59](https://github.com/AZX-PBC-OSS/TaskQ/commit/7accd598304762ac51ccd152c757a34af233168e))
* **worker:** track slot-pool init hooks off __slots__-sealed proxies and apply dedicated-conn setup inside the factory ([3c16fc5](https://github.com/AZX-PBC-OSS/TaskQ/commit/3c16fc59c246ccf3322b04b574f84e59e8d9cdff))
* **worker:** wake failed-resign retry park on final shutdown ([#822](https://github.com/AZX-PBC-OSS/TaskQ/issues/822)) ([4868bad](https://github.com/AZX-PBC-OSS/TaskQ/commit/4868bad9f03792e0649b4a818c9b4244ca13712d))
* **worker:** warn instead of silently ignoring TASKQ_MIGRATE_ON_START ([4304558](https://github.com/AZX-PBC-OSS/TaskQ/commit/43045585e190552b001cedeab0d8d340c3f6708a))
* **workflows:** a map on a join no longer gets a second join row from the outbox ([#745](https://github.com/AZX-PBC-OSS/TaskQ/issues/745)) ([#751](https://github.com/AZX-PBC-OSS/TaskQ/issues/751)) ([840d8eb](https://github.com/AZX-PBC-OSS/TaskQ/commit/840d8eb678c27333e308c67c75d75fcc4d20dd8b))
* **workflows:** a map on a truncated join forks every collected item ([#744](https://github.com/AZX-PBC-OSS/TaskQ/issues/744)) ([#750](https://github.com/AZX-PBC-OSS/TaskQ/issues/750)) ([18c9950](https://github.com/AZX-PBC-OSS/TaskQ/commit/18c995002268473685af77af4630d21341609fa0))
* **workflows:** align sweep join accounting with terminal edge policies ([#818](https://github.com/AZX-PBC-OSS/TaskQ/issues/818)) ([4fdc298](https://github.com/AZX-PBC-OSS/TaskQ/commit/4fdc2989a18f92aa20665e89c824dcfb425d41a2))
* **workflows:** emit derived node-state classes from wf-progress sampler ([#789](https://github.com/AZX-PBC-OSS/TaskQ/issues/789)) ([6bc5aa3](https://github.com/AZX-PBC-OSS/TaskQ/commit/6bc5aa3a0c06238f2b1bb5555bf697c6557931f1))
* **workflows:** enforce chain_source-only emit contract on StepContext.emit_batch ([#803](https://github.com/AZX-PBC-OSS/TaskQ/issues/803)) ([43cd1bf](https://github.com/AZX-PBC-OSS/TaskQ/commit/43cd1bf8fc1ef1e512a3ef47b4f02d328a437315))
* **workflows:** enforce cooperative quiescence for fail-closed cascade and loop exhaust ([#807](https://github.com/AZX-PBC-OSS/TaskQ/issues/807)) ([300454c](https://github.com/AZX-PBC-OSS/TaskQ/commit/300454c06e387f64d5f1b09fcbcc54f8c4df64d1))
* **workflows:** fail deterministically when spawn_flow targets a terminal-less child workflow ([#770](https://github.com/AZX-PBC-OSS/TaskQ/issues/770)) ([#785](https://github.com/AZX-PBC-OSS/TaskQ/issues/785)) ([4a942f9](https://github.com/AZX-PBC-OSS/TaskQ/commit/4a942f9fb2868712f452ce2ae0461c799baf202d))
* **workflows:** fence fresh hold mints on claim_epoch to prevent stale-claim parks ([#769](https://github.com/AZX-PBC-OSS/TaskQ/issues/769)) ([#781](https://github.com/AZX-PBC-OSS/TaskQ/issues/781)) ([01728e3](https://github.com/AZX-PBC-OSS/TaskQ/commit/01728e3249b1ca3855dbdf8e091f4b2c85f93ad5))
* **workflows:** fence rootless workflow rows out of every claim door and hold roots during retention ([#766](https://github.com/AZX-PBC-OSS/TaskQ/issues/766)) ([#778](https://github.com/AZX-PBC-OSS/TaskQ/issues/778)) ([48cbb8d](https://github.com/AZX-PBC-OSS/TaskQ/commit/48cbb8d93ff986739157648112ff966f43c72070))
* **workflows:** guard force actor deregistration and batch abort against workflow rows ([#814](https://github.com/AZX-PBC-OSS/TaskQ/issues/814)) ([008166d](https://github.com/AZX-PBC-OSS/TaskQ/commit/008166dd103b388251e2ed99eb1e45844be9645d))
* **workflows:** guard tx2 join decrement zero transition against sweep races ([#815](https://github.com/AZX-PBC-OSS/TaskQ/issues/815)) ([be7bdac](https://github.com/AZX-PBC-OSS/TaskQ/commit/be7bdac91f6724205208cb0a75ab3a443eb74af1))
* **workflows:** harden workflow contracts, failure redaction, diagnostic codes, and read_map_aggregate ([#1028](https://github.com/AZX-PBC-OSS/TaskQ/issues/1028)) ([0f1b3dd](https://github.com/AZX-PBC-OSS/TaskQ/commit/0f1b3dd8822587c9f5ecb0a0e05b8f48c27697fb))
* **workflows:** held rows are never fleet-claimed, left running, or re-spawned ([#748](https://github.com/AZX-PBC-OSS/TaskQ/issues/748), [#761](https://github.com/AZX-PBC-OSS/TaskQ/issues/761)) ([#755](https://github.com/AZX-PBC-OSS/TaskQ/issues/755)) ([2c153ec](https://github.com/AZX-PBC-OSS/TaskQ/commit/2c153ec617e1b9a6cf811c2e1c58787b97196433))
* **workflows:** loop-sourced maps inherit the run's per-call priority override ([#765](https://github.com/AZX-PBC-OSS/TaskQ/issues/765)) ([#779](https://github.com/AZX-PBC-OSS/TaskQ/issues/779)) ([4aaa312](https://github.com/AZX-PBC-OSS/TaskQ/commit/4aaa312dcbd417dd27cfd2b94f224d46703c5212))
* **workflows:** new workflow declarations refuse retry_kind="indefinite" ([#759](https://github.com/AZX-PBC-OSS/TaskQ/issues/759)) ([#775](https://github.com/AZX-PBC-OSS/TaskQ/issues/775)) ([60fc6b6](https://github.com/AZX-PBC-OSS/TaskQ/commit/60fc6b652237d1f3fda8c87d3d2668607fe23539))
* **workflows:** partition generic job retry from workflow row ownership ([#841](https://github.com/AZX-PBC-OSS/TaskQ/issues/841)) ([ce13f86](https://github.com/AZX-PBC-OSS/TaskQ/commit/ce13f865ef35b303fa8e7f87155f1222b8869b12))
* **workflows:** re-called ctx.substep after failure records its own outcome ([#764](https://github.com/AZX-PBC-OSS/TaskQ/issues/764)) ([#782](https://github.com/AZX-PBC-OSS/TaskQ/issues/782)) ([9150c5b](https://github.com/AZX-PBC-OSS/TaskQ/commit/9150c5befa7993571be35f4be59a7bf8c4322990))
* **workflows:** record fork-join dep reservations so sweep honors unwritten edges ([#812](https://github.com/AZX-PBC-OSS/TaskQ/issues/812)) ([ec0bafa](https://github.com/AZX-PBC-OSS/TaskQ/commit/ec0bafa43c736943e77d922c82584f86f2c824f2))
* **workflows:** refuse a skip= predicate on a fan-out source ([#784](https://github.com/AZX-PBC-OSS/TaskQ/issues/784)) ([f7e491c](https://github.com/AZX-PBC-OSS/TaskQ/commit/f7e491c29c029cc4540d4d606e7f8f773c5fe3b4))
* **workflows:** scope ctx.substep records to the calling node execution ([#743](https://github.com/AZX-PBC-OSS/TaskQ/issues/743)) ([#753](https://github.com/AZX-PBC-OSS/TaskQ/issues/753)) ([56a70ca](https://github.com/AZX-PBC-OSS/TaskQ/commit/56a70ca0dfccb3678eb9eb703de1de3c6a5e73b1))
* **workflows:** scope wait, timer, and join replay markers to claim epoch ([#760](https://github.com/AZX-PBC-OSS/TaskQ/issues/760)) ([#780](https://github.com/AZX-PBC-OSS/TaskQ/issues/780)) ([f2a00af](https://github.com/AZX-PBC-OSS/TaskQ/commit/f2a00aff78aab0eee485211c0e07d96c5b5aa46c))
* **workflows:** spawn_flow refuses a non-model result= before the child exists ([#749](https://github.com/AZX-PBC-OSS/TaskQ/issues/749)) ([#754](https://github.com/AZX-PBC-OSS/TaskQ/issues/754)) ([1ce1d59](https://github.com/AZX-PBC-OSS/TaskQ/commit/1ce1d5933227b9b73a5950565be910d6968b3aac))
* **workflows:** status reconstruction reads current node rows, never ledger history ([#733](https://github.com/AZX-PBC-OSS/TaskQ/issues/733)) ([7f2bd32](https://github.com/AZX-PBC-OSS/TaskQ/commit/7f2bd32caa969643b3568911fdd79ffe74a25cbd))
* **workflows:** truncated joins rebuild recursively across all readers or fail closed ([#758](https://github.com/AZX-PBC-OSS/TaskQ/issues/758), [#757](https://github.com/AZX-PBC-OSS/TaskQ/issues/757)) ([#776](https://github.com/AZX-PBC-OSS/TaskQ/issues/776)) ([8e563c9](https://github.com/AZX-PBC-OSS/TaskQ/commit/8e563c9a8deb69845a1f61792fe51a2ba3120e48))
* **workflows:** typed route source returning non-list fails deterministically ([#767](https://github.com/AZX-PBC-OSS/TaskQ/issues/767)) ([#777](https://github.com/AZX-PBC-OSS/TaskQ/issues/777)) ([e59e4d6](https://github.com/AZX-PBC-OSS/TaskQ/commit/e59e4d6b56d5447082ee662ad47b3a0ef69837c7))
* **workgroup,health,obs:** isolate child TCP ports, neutralize OTel Prometheus pull, and add authenticated supervisor aggregate health ([#911](https://github.com/AZX-PBC-OSS/TaskQ/issues/911)) ([3af8101](https://github.com/AZX-PBC-OSS/TaskQ/commit/3af8101f24a311e61391afc8eff859cb314bb397))
* write_cancel_request decides in one locked statement and its events land in the legacy stream order ([079adbf](https://github.com/AZX-PBC-OSS/TaskQ/commit/079adbf4fd760b4c352b43f0c5fdf168d5a89e99))


### Performance Improvements

* a job's logger is bound once and shared by both of its contexts ([cb9685b](https://github.com/AZX-PBC-OSS/TaskQ/commit/cb9685b2f86ff787e4a588fb4849dcebc0566daf))
* **batch:** group list_batches member counts once instead of per batch ([#621](https://github.com/AZX-PBC-OSS/TaskQ/issues/621)) ([8c4f59e](https://github.com/AZX-PBC-OSS/TaskQ/commit/8c4f59ee2d514017eb0bc575a6d509a3b55c456e))
* **ci:** the measured lane split — per-module chaos groups, the compose stack to the slow lane, the staged -n 4 flip ([4cc6f3c](https://github.com/AZX-PBC-OSS/TaskQ/commit/4cc6f3c388e411cb6a27ea670b99b8942e4d6563))
* **ci:** the measured lane split — per-module chaos groups, the compose stack to the slow lane, the staged -n 4 flip ([3dd64a7](https://github.com/AZX-PBC-OSS/TaskQ/commit/3dd64a7ea6b4dfcdb289790a90263c8d95c2458a))
* dispatch resolves the Redis client type once at import, not per job ([1b26336](https://github.com/AZX-PBC-OSS/TaskQ/commit/1b26336123b3a89d2e064a193f503bafa1f6e7e6))
* **dispatch:** write state-change events in one statement, not one per job ([f66b53e](https://github.com/AZX-PBC-OSS/TaskQ/commit/f66b53e38a264ccc2c75019265560413e7ad094a))
* fold the cron tick's try-lock, clock and due read into one statement ([5758759](https://github.com/AZX-PBC-OSS/TaskQ/commit/5758759387f0db7d0572f1ede307e170be8dd5c6))
* group the in-memory dispatch population by actor in one pass ([60819b2](https://github.com/AZX-PBC-OSS/TaskQ/commit/60819b2746dc4e233c30c0a752fcfe2093bc7c28))
* make the jobs INSERT trigger the sole wake source for enqueue ([709944f](https://github.com/AZX-PBC-OSS/TaskQ/commit/709944f93a92e72e90791ef4bee4efe631fa970c))
* **notify:** filter notify_job_insert wakes to claimable pending rows (01.00.47) ([#838](https://github.com/AZX-PBC-OSS/TaskQ/issues/838)) ([8c4779d](https://github.com/AZX-PBC-OSS/TaskQ/commit/8c4779ddec1c37d1caa32771586dfbe75c85db96))
* production-readiness sweep — failed-job text dedup, round-trip cuts, stranded-row and channel fixes, exporter auto-configuration, loop-stall attribution ([5caf054](https://github.com/AZX-PBC-OSS/TaskQ/commit/5caf05475d1498fb72e6bcfd11a77ee2d0ccfc32))
* profiling campaign fixes, terminal-write hardening — stacked on [#120](https://github.com/AZX-PBC-OSS/TaskQ/issues/120) ([#148](https://github.com/AZX-PBC-OSS/TaskQ/issues/148)) ([170c621](https://github.com/AZX-PBC-OSS/TaskQ/commit/170c6212c66cf7867227aa1989a33cebc8379ca5))
* progress publish formats its failure-identity fields only on the failure path ([865565b](https://github.com/AZX-PBC-OSS/TaskQ/commit/865565b11c9d4ae606bfd8d628a43823dfe58d00))
* render and scrub a failed job's exception once for every sink ([6a807a5](https://github.com/AZX-PBC-OSS/TaskQ/commit/6a807a521e255129ab7fa58fc5e8631c84d7f331))
* return the full rows from the batch INSERT instead of re-reading them ([addc29a](https://github.com/AZX-PBC-OSS/TaskQ/commit/addc29a45d77570dcce878d70ade5c0a3afc514e))
* run the dispatch round in autocommit ([00577c3](https://github.com/AZX-PBC-OSS/TaskQ/commit/00577c35b7738ff7ea498a6a29c090d5ae51dd80))
* skip the savepoint and lock_timeout restore on an enqueue's own transaction ([51d86e9](https://github.com/AZX-PBC-OSS/TaskQ/commit/51d86e9342f54411cfb4851eef69dc223dc383a9))
* structlog drops sub-level events before running the processor chain ([921a33d](https://github.com/AZX-PBC-OSS/TaskQ/commit/921a33db77d0a263b82e2c071d6185ff8e8e858c))
* the actor scope exit skips the shielded close when the container has nothing to close ([ec5d8e1](https://github.com/AZX-PBC-OSS/TaskQ/commit/ec5d8e1ea11b840a9ee41617cb5b4c33f5210585))
* the consumer loop dispatches with the actor's own config view ([eb62b6a](https://github.com/AZX-PBC-OSS/TaskQ/commit/eb62b6a25f594551792957a8cc304e939e1cb812))
* the dispatch claim's capped-actor running count is precomputed once per round in a capped-actors-only CTE ([#435](https://github.com/AZX-PBC-OSS/TaskQ/issues/435)) ([8e4b4c6](https://github.com/AZX-PBC-OSS/TaskQ/commit/8e4b4c6704cf6ec984d08a3857acc5a19f459de8))
* the history page's archive sort drops 133ms to sub-ms via the expression index and per-branch sort ([#490](https://github.com/AZX-PBC-OSS/TaskQ/issues/490)) ([f660a3d](https://github.com/AZX-PBC-OSS/TaskQ/commit/f660a3dc6679445452761fef124a6955c7a5b4cd))
* the hot paths stop paying for what is off: spans, the unconfigured log chain, the per-call Redis publish, and the double payload encode ([ab6283a](https://github.com/AZX-PBC-OSS/TaskQ/commit/ab6283a4ce068fad187091071fce7b8c93da7ae8))
* the hot-path audit - the worker profiled four ways, the numbers committed, the one named fix landed, the speculative fixes refused ([#585](https://github.com/AZX-PBC-OSS/TaskQ/issues/585)) ([45f5166](https://github.com/AZX-PBC-OSS/TaskQ/commit/45f51662eb3b01f33abdebd27ba494a3624af351))
* the leader's sweep-statement renders are cached - 1142ns to 60ns per render on the ~1s tick ([#584](https://github.com/AZX-PBC-OSS/TaskQ/issues/584)) ([410edb4](https://github.com/AZX-PBC-OSS/TaskQ/commit/410edb4e2c9a602b4972ee01388564d7ecab9045))
* the NUL scan runs on tors when available, 30x on the worst shapes ([#401](https://github.com/AZX-PBC-OSS/TaskQ/issues/401)) ([b0eabeb](https://github.com/AZX-PBC-OSS/TaskQ/commit/b0eabeb7e3d74ffcc984f03b351c476afd9ecab0))
* the per-job transient scope open/close lines log at DEBUG ([c5211c2](https://github.com/AZX-PBC-OSS/TaskQ/commit/c5211c296f20f9a352da055ee3b78c45362f1989))
* the pre-terminal progress flush is shielded only when it has something to flush ([90ad7ce](https://github.com/AZX-PBC-OSS/TaskQ/commit/90ad7ce4965f73ad16a0c5347b9c9017b75e7b30))
* the producer coalesces claim triggers after a short round ([4749c64](https://github.com/AZX-PBC-OSS/TaskQ/commit/4749c64c5717dbcefd3af1ca40fff7bf2eeec606))
* the progress flush binds the data bytes ctx.progress already encoded ([294a1e7](https://github.com/AZX-PBC-OSS/TaskQ/commit/294a1e7b0af412d612c1f5ecc0d181e1ee4a04c6))
* the reservation acquire runs its single statement without an explicit transaction ([ad5530d](https://github.com/AZX-PBC-OSS/TaskQ/commit/ad5530d9d1c4280bed6587ce08b8daca216162ff))
* the sealed registry memoizes the shadow-derived provider closure ([37fc1e0](https://github.com/AZX-PBC-OSS/TaskQ/commit/37fc1e074893907e57709c83da77f2d6c5808efd))
* the stale-batch sweep probes members through the open-members index ([475718f](https://github.com/AZX-PBC-OSS/TaskQ/commit/475718f2ca9ef49db7f35a3bc711adc46173d088))
* the terminal-write fence probe gets its index column; the e2e bench stops measuring no-op writes ([#400](https://github.com/AZX-PBC-OSS/TaskQ/issues/400)) ([e6b8a93](https://github.com/AZX-PBC-OSS/TaskQ/commit/e6b8a93374a7eb6692e96a1280ddfdeb151296d5))
* the wake names its queue, and a worker stops claiming rounds for inserts it could never claim ([8797e32](https://github.com/AZX-PBC-OSS/TaskQ/commit/8797e327057d11e593fd563e3c14a43863a42984))
* **worker:** eliminate idle follower wakeups, thundering-herd NOTIFYs, and redundant heartbeat/watchdog/scrape work ([#810](https://github.com/AZX-PBC-OSS/TaskQ/issues/810)) ([734caf7](https://github.com/AZX-PBC-OSS/TaskQ/commit/734caf7df9daaf1a934653074c395d415eff206f))
* **workflows:** memoize reflection and validation, cache emit preflight, and cut per-step DB round trips ([#809](https://github.com/AZX-PBC-OSS/TaskQ/issues/809)) ([e1eab88](https://github.com/AZX-PBC-OSS/TaskQ/commit/e1eab88cb43adfa411568f07e8fde72b848ed0f6))


### Reverts

* **admin:** _time_ago's int/float branches are unreachable and unguessable ([1dcf9f9](https://github.com/AZX-PBC-OSS/TaskQ/commit/1dcf9f92f1f63973899ab85853aaee8bf76bb9e5))
* **admin:** the status-count cap only ever fired where the dedup already had ([08dffc5](https://github.com/AZX-PBC-OSS/TaskQ/commit/08dffc5e54f71bdbef759e035ab14d9f99531fda))
* **backend:** a limit cap on a listing with no cursor hides rows for good ([e48c5ba](https://github.com/AZX-PBC-OSS/TaskQ/commit/e48c5bacd4eb98e5038846c37a35ecfee380467d))
* **enqueuer:** keep tags=[] unioning with the parent's tags ([e7652f9](https://github.com/AZX-PBC-OSS/TaskQ/commit/e7652f9d85c225abbc740193c12f3e8e7178a34c))
* **obs:** schedule_id is a bounded operator-created set, not a per-process UUID ([9bb30bc](https://github.com/AZX-PBC-OSS/TaskQ/commit/9bb30bcd54aeb35b34419a9d68984519787a7bf1))


### Documentation

* **aad,auth,worker:** document worker teardown ownership of credential providers ([#1024](https://github.com/AZX-PBC-OSS/TaskQ/issues/1024)) ([b88ba82](https://github.com/AZX-PBC-OSS/TaskQ/commit/b88ba82922eda5e144105a2fd19240a20d4e194e))
* add actor deregistration documentation ([1042fcb](https://github.com/AZX-PBC-OSS/TaskQ/commit/1042fcbcbf2f82598358fbc36d0bc030382b2971))
* add configuration and troubleshooting guides to index Next Steps ([2b977cd](https://github.com/AZX-PBC-OSS/TaskQ/commit/2b977cd4a4c9c60fdb9cf23d3d9bce6bfac68ad4))
* add missing settings to configuration guide ([6f8cdd1](https://github.com/AZX-PBC-OSS/TaskQ/commit/6f8cdd137db409d32b62ca00a5fd84c68117eb54))
* add SUPPORT.md ([#649](https://github.com/AZX-PBC-OSS/TaskQ/issues/649)) ([99d8ab9](https://github.com/AZX-PBC-OSS/TaskQ/commit/99d8ab974e46b45758e74e544b70241b4fad5a20))
* add the landing doctrine — process contract, hard laws, incident pattern ([#654](https://github.com/AZX-PBC-OSS/TaskQ/issues/654)) ([b8ed4ad](https://github.com/AZX-PBC-OSS/TaskQ/commit/b8ed4ad6800836fb5f6608114142375c026c6c24))
* **admin-ui:** the actors executor stats and the queues live-worker and stranded columns are documented ([d1f9212](https://github.com/AZX-PBC-OSS/TaskQ/commit/d1f9212a7a6be11e38a2943e60a1c58cbf129986))
* **admin-ui:** the batches page, the started-at sort, the nav inventory, and the confirm dialogs on the write buttons are documented ([220112a](https://github.com/AZX-PBC-OSS/TaskQ/commit/220112acf4c68b512b80fda8b3062f3c289b7423))
* align denial and outbox-exemption operator surfaces with shipped semantics ([1d45ad0](https://github.com/AZX-PBC-OSS/TaskQ/commit/1d45ad0c0bcb15f646559442378eb30d9a9d929f))
* align keyed rate-limit growth phrasing with eviction scheduling ([829c02e](https://github.com/AZX-PBC-OSS/TaskQ/commit/829c02ea8e0dcf4f1c3ff1a2fbc812917bf0c4a1))
* architecture rewrap + uv pin comment accuracy ([15e8ee1](https://github.com/AZX-PBC-OSS/TaskQ/commit/15e8ee1d16de39df293315679e083a68041b87ed))
* clarify concurrency layers, capacity seeding and retry classification ([#103](https://github.com/AZX-PBC-OSS/TaskQ/issues/103)) ([5f69fa2](https://github.com/AZX-PBC-OSS/TaskQ/commit/5f69fa26257ea29fed56c331f872329bfecf8268))
* **client:** the ProgressEvent kind field joins the consumer guide's field table ([#684](https://github.com/AZX-PBC-OSS/TaskQ/issues/684)) ([66b8f36](https://github.com/AZX-PBC-OSS/TaskQ/commit/66b8f369dfee6ee77351f064749ebae06112dbfe))
* **close:** caveat the teardown-tail model for the sibling-crash path ([e1cc11e](https://github.com/AZX-PBC-OSS/TaskQ/commit/e1cc11ee65c52fff26e1da8a25e23089387a0df3))
* complete the examples tree's documentation and cross-link the flagship fleet demo ([#653](https://github.com/AZX-PBC-OSS/TaskQ/issues/653)) ([2a4cd8a](https://github.com/AZX-PBC-OSS/TaskQ/commit/2a4cd8a1b050b7f702304659943817bd02ed4c6e))
* correct the 01.00.09 post header's index claim in the design doc ([#425](https://github.com/AZX-PBC-OSS/TaskQ/issues/425)) ([1be4fbd](https://github.com/AZX-PBC-OSS/TaskQ/commit/1be4fbddb721566235b5f7511a9bca349182dfd0))
* describe the redaction and design citations in TaskQ's own terms ([bd76b54](https://github.com/AZX-PBC-OSS/TaskQ/commit/bd76b5426b5a86cddb5100412aee2adaa443f3ee))
* **dispatch:** stop documenting max_concurrent as a hard fleet-wide cap ([4b9414b](https://github.com/AZX-PBC-OSS/TaskQ/commit/4b9414b4ffdea8209107bf5ac53a2ea909707d7d))
* document cancel_where, sub-job tags, and tag inheritance ([fea6db3](https://github.com/AZX-PBC-OSS/TaskQ/commit/fea6db3df8d7da89332b54836743481b4846cbfd))
* document leader sweep interval settings added in [#39](https://github.com/AZX-PBC-OSS/TaskQ/issues/39) ([b01dd7b](https://github.com/AZX-PBC-OSS/TaskQ/commit/b01dd7b9a826e634ba703f2a15d53ec09d0657ba))
* document taskq.worker.actor_config → taskq.actor_config migration ([f0d6320](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0d6320ba8515b93063b46b119560a9b9851725a))
* document watchdog subsystem, transient errors, and SIGUSR2 dump in architecture guide ([9d17a7d](https://github.com/AZX-PBC-OSS/TaskQ/commit/9d17a7d0e84299860dbc27300fe1a1cd73b260ac))
* drop the stale pool-wrapper sentence from the enqueue savepoint note ([e75071a](https://github.com/AZX-PBC-OSS/TaskQ/commit/e75071a4359b03c509df625ba693bf9327296508))
* drop the state-change breaking entry -- the rename never touched production ([b9ec371](https://github.com/AZX-PBC-OSS/TaskQ/commit/b9ec3714f81daf9605ea3717cbb48629637ba910))
* **e2e:** reference the surviving chaos modules in the infra-free guard ([89783fe](https://github.com/AZX-PBC-OSS/TaskQ/commit/89783fe22f7672f9cdfa242fbd5762a66a655e00))
* every guide carries the shipped contracts and no sentence the sweep garbled ([0828ec3](https://github.com/AZX-PBC-OSS/TaskQ/commit/0828ec3ec180f786943a4b1491a1d1e5818c29a0))
* **fastapi:** add flagship FastAPI integration and testing guide with canonical example assembly ([#964](https://github.com/AZX-PBC-OSS/TaskQ/issues/964)) ([34adda4](https://github.com/AZX-PBC-OSS/TaskQ/commit/34adda475b0e12b97b4c60940cb628b8e14596c5))
* fix doc-vs-code drift across extras, protocol listing, and guides ([8018981](https://github.com/AZX-PBC-OSS/TaskQ/commit/8018981da90e257f47c4425c6d76c48ec64f7464))
* fix runnable snippets, operational accuracy, and public documentation hygiene ([ef5d3af](https://github.com/AZX-PBC-OSS/TaskQ/commit/ef5d3af2ecb978302dd994e9736d79f66e4bf614))
* fix stale keyed-eviction scheduling claim; robustify register snippet ([bb96b97](https://github.com/AZX-PBC-OSS/TaskQ/commit/bb96b9765ca609e6712ed6005204ef7c3affc6ec))
* four issue fixes - the migration citations, the self-defeating OPS NOTE (and its DDL), the failover SLA, the sync-actor shutdown contract ([#557](https://github.com/AZX-PBC-OSS/TaskQ/issues/557)) ([70043a9](https://github.com/AZX-PBC-OSS/TaskQ/commit/70043a96714c6cb2ac0a5081c10b6a2ee71b933e))
* **guides:** the admin ui documents the sse mode probe, the polling-mode progress driver and the settings state collision ([4dedc66](https://github.com/AZX-PBC-OSS/TaskQ/commit/4dedc665aa1d48fe41baab4ab0558d81c9aeae6e))
* **guides:** the stall attribution is documented across the watchdog family, a runbook, doctor, the workers page and the playbook ([4aac81a](https://github.com/AZX-PBC-OSS/TaskQ/commit/4aac81adcee59ea6a07f7169b01530e20f8e7701))
* index the taskq.testing namespace and the FakeClock dual-import seam ([#650](https://github.com/AZX-PBC-OSS/TaskQ/issues/650)) ([8ccd35c](https://github.com/AZX-PBC-OSS/TaskQ/commit/8ccd35ce3d5dda420ea71c7cf55339f4ff78ae9d))
* **jobs:** disclose that enqueue_batch_streaming never enforces max_pending ([dcadc79](https://github.com/AZX-PBC-OSS/TaskQ/commit/dcadc7932cfac7c3877ddc4fbd6fabea286ffb57))
* **jobs:** state the caller-connection batch-row ordering and its counting gap ([f6345d7](https://github.com/AZX-PBC-OSS/TaskQ/commit/f6345d70dfc518578e40a5f7b1db8b2a73000df8))
* land the S-tier docs-review findings (support matrix, SECURITY vars, facade quick-start, orphan APIs, drift sweep) ([#645](https://github.com/AZX-PBC-OSS/TaskQ/issues/645)) ([8b79970](https://github.com/AZX-PBC-OSS/TaskQ/commit/8b79970109f580b953f27f4fc0ffcf4a03b1adec))
* **ledger:** the consumer's re-review adopted — the overclaims corrected, the omission law stated ([#696](https://github.com/AZX-PBC-OSS/TaskQ/issues/696)) ([557ddb3](https://github.com/AZX-PBC-OSS/TaskQ/commit/557ddb3abfca17ad080dd9e0654be9c3eaf4745f))
* listener deployment recipes for kubernetes, container apps, ec2 and compose, and an ops scrape refresh ([296a417](https://github.com/AZX-PBC-OSS/TaskQ/commit/296a4171eabca24bf1d0913c1be23ffa6aecba66))
* note rate_limit_registry ambiguity TypeError and collection-log semantics in bootstrap ([5b9cfb4](https://github.com/AZX-PBC-OSS/TaskQ/commit/5b9cfb40d504b3b91a1285e14948b8fa264a178d))
* **obs:** correct two claims the code does not support ([130ed81](https://github.com/AZX-PBC-OSS/TaskQ/commit/130ed81e1a48257cfa7761e487c4cce424d794e3))
* **observability:** a heartbeat miss writes no job_events row ([69214b6](https://github.com/AZX-PBC-OSS/TaskQ/commit/69214b6ee752d6c35ca844934b982389dcce085d))
* **observability:** cross-reference every shipped alert to its scaling playbook row or runbook ([80090be](https://github.com/AZX-PBC-OSS/TaskQ/commit/80090be14fbee2f0e1be9f8ea43a72e1e1ac6604))
* **observability:** the otlp validation lane and the exact env vars for the two vendor intake setups ([1365f5b](https://github.com/AZX-PBC-OSS/TaskQ/commit/1365f5b487a66ba9187e03d0e1858b0a685a25d3))
* ops.md still described the pre-fix behavior in four places — the ([07487b6](https://github.com/AZX-PBC-OSS/TaskQ/commit/07487b6d292d4bfba785c325c41e8285aa48713d))
* **ops:** a symptom-first scaling playbook section that maps each operator-visible signal to the knob, the confirming check, and the over-tuning failure mode ([214843a](https://github.com/AZX-PBC-OSS/TaskQ/commit/214843a467ea1f649ccba730e0f387e0157d8c34))
* **ops:** say what actually strands a deregistered actor's running job ([a81beb7](https://github.com/AZX-PBC-OSS/TaskQ/commit/a81beb7d8a545e2ef75cd1352465cc2137d7e13a))
* **pg:** note that verify-ca/verify-full need an explicit sslrootcert ([55dec89](https://github.com/AZX-PBC-OSS/TaskQ/commit/55dec89aa3a45b39e1405742ac16660cf879d2ac))
* plain prose in the bounded checkout rationale ([6911a4f](https://github.com/AZX-PBC-OSS/TaskQ/commit/6911a4f7eb7b0fde881f9ed728e9609732be8339))
* plain prose in the carve-out pin ([c5541c6](https://github.com/AZX-PBC-OSS/TaskQ/commit/c5541c617193907f6c78f87f3880e690c8b7362a))
* plain prose in the fixture registration rationale ([eaa9257](https://github.com/AZX-PBC-OSS/TaskQ/commit/eaa9257eec19fd2c54bc18d5f27db463b54913e1))
* plain prose in the handler contract ([ffc67b4](https://github.com/AZX-PBC-OSS/TaskQ/commit/ffc67b4fda6ac859709e66bd3b074da895deb935))
* plain prose in the init-hook rationale ([732ecff](https://github.com/AZX-PBC-OSS/TaskQ/commit/732ecffdd1bc206069de2dc84f9fc4f66613af38))
* plain prose in the interrupt-semantics rationale ([b89ea5c](https://github.com/AZX-PBC-OSS/TaskQ/commit/b89ea5ce200ebdabcdbd4ff31656f83437abef9c))
* plain prose in the SSO and logout sections ([ca826e7](https://github.com/AZX-PBC-OSS/TaskQ/commit/ca826e7451f25492168232564d9ae1abb53b4d23))
* plain prose in the timeout-hold rationale ([fec336f](https://github.com/AZX-PBC-OSS/TaskQ/commit/fec336f0ea424c86b0b78df651ed4a64d81273eb))
* rate-limit registry ownership model, testing patterns, architecture paragraph ([d325f84](https://github.com/AZX-PBC-OSS/TaskQ/commit/d325f8410ba136f2a34faf7763af3199e932db4b))
* **readme:** the quickstart points at setting a per-attempt timeout and the scaling playbook ([d73bc0e](https://github.com/AZX-PBC-OSS/TaskQ/commit/d73bc0ea73d9e6362545c4f6dfce0cc8ad444a8d))
* record every consumer-visible change this consolidation ships ([8563283](https://github.com/AZX-PBC-OSS/TaskQ/commit/8563283171aa015a3f6ae4b2210b696b648a20c7))
* record the seven consumer-visible changes 8563283 left out ([fb5ce38](https://github.com/AZX-PBC-OSS/TaskQ/commit/fb5ce381d13e56e9022c4fd0141302bd29cdfd73))
* **release-notes:** every pending 0.3.0 breaking change now carries a marker release-please actually reads: the corrected heartbeat framing, the denial footer the squash run dropped, and the documented breaks that had no marker at all ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* **release-notes:** the two integration-wave breaks carry their own markers in this history: the census holds at every merge order, not only after both source PRs land ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* **retries:** a workflow step budgets crashes and body failures separately ([#746](https://github.com/AZX-PBC-OSS/TaskQ/issues/746)) ([9b9fa72](https://github.com/AZX-PBC-OSS/TaskQ/commit/9b9fa72448b8ccea9aaa16dae67049b72accf077))
* **retries:** a workflow step budgets crashes and body failures separately ([#746](https://github.com/AZX-PBC-OSS/TaskQ/issues/746)) ([53fc16a](https://github.com/AZX-PBC-OSS/TaskQ/commit/53fc16abf4749e94855165185614dcdbad86351e))
* scope the job_attempts_archive cascade claim to vanilla postgres ([7e50207](https://github.com/AZX-PBC-OSS/TaskQ/commit/7e5020769c869848211bb177cbdde98ca3c15e81))
* **settings:** correct the environment field description to match shipped behavior ([20a2dce](https://github.com/AZX-PBC-OSS/TaskQ/commit/20a2dce0129ad1c80a40a225ba12a962a7071aee))
* **settings:** the keyed guardrails, the heartbeat fail-fast herd and the leader-only cron tick limit say so in their descriptions ([5a20692](https://github.com/AZX-PBC-OSS/TaskQ/commit/5a20692997416c7d4f5af758484e1afd1c7445c3))
* soften prerequisites registration claim for actor-declared instances ([6154b26](https://github.com/AZX-PBC-OSS/TaskQ/commit/6154b2637d1239247c4b42c88a423e804f7da659))
* state the server-anchored next_fire_at seeding truth in ScheduleCreateArgs ([fedef48](https://github.com/AZX-PBC-OSS/TaskQ/commit/fedef48c3cdbaeea5d74ee2b52c2fb6a088f1d8c))
* **testing:** overhaul testing guide with FakeClock matrix, downstream-verified recipes, and fast integration stack ([#963](https://github.com/AZX-PBC-OSS/TaskQ/issues/963)) ([451e9d7](https://github.com/AZX-PBC-OSS/TaskQ/commit/451e9d72e51e4864c967bad9f271feae91fd94dc))
* **test:** module docstring describes the inventory audit that replaced the grep ([92a4e44](https://github.com/AZX-PBC-OSS/TaskQ/commit/92a4e44ecd9241a837cd643decd779ab5722a93f))
* **test:** record the triage of the static guards that survive the sweep ([962fc29](https://github.com/AZX-PBC-OSS/TaskQ/commit/962fc2927d7778d13ae2d9a62298dfb86e02a81c))
* the 01.00.02_01 index build takes a SHARE lock, readers keep flowing ([f9908c2](https://github.com/AZX-PBC-OSS/TaskQ/commit/f9908c204ed6741bd9d1d83262d6505031985a66))
* the accuracy sweep - every claim cited to code, the interrupted no-refund contract stated truthfully ([#512](https://github.com/AZX-PBC-OSS/TaskQ/issues/512)) ([a6af1b2](https://github.com/AZX-PBC-OSS/TaskQ/commit/a6af1b2eb96ab49b5df01ae9d5781b46d72eb15b))
* the bounded-wait rationale stands on its own reasoning ([b1dce60](https://github.com/AZX-PBC-OSS/TaskQ/commit/b1dce60d88b176ceaec0adbee96db77e902e58e5))
* the branch reconciliation - all 20 pre-campaign branches dispositioned, none partial ([#485](https://github.com/AZX-PBC-OSS/TaskQ/issues/485)) ([03960b1](https://github.com/AZX-PBC-OSS/TaskQ/commit/03960b10681f7862b664ac4318cb147dd589a53e))
* the cancellation example's comments align per ruff format ([aa30bad](https://github.com/AZX-PBC-OSS/TaskQ/commit/aa30bad12557964d98636ffaff8838550db9a844))
* the checkout rationale stands on its own reasoning ([1ddec17](https://github.com/AZX-PBC-OSS/TaskQ/commit/1ddec17de20a26c9c2f9a84d2c13882349c01d50))
* the comment hygiene pass - archaeology out, present-tense constraints in; the docstrings verified against code; 164 files ([#582](https://github.com/AZX-PBC-OSS/TaskQ/issues/582)) ([8b0ab50](https://github.com/AZX-PBC-OSS/TaskQ/commit/8b0ab50611a9780198bc9751be280a24073c3118))
* the comprehensive accuracy-and-coverage sweep - every claim verified against source ([#546](https://github.com/AZX-PBC-OSS/TaskQ/issues/546)) ([cf6b90f](https://github.com/AZX-PBC-OSS/TaskQ/commit/cf6b90f0592824a885e3bf4ed44fa539ae209cd8))
* the COPY fixup's wake comment describes the gate in its own terms ([5e0172d](https://github.com/AZX-PBC-OSS/TaskQ/commit/5e0172d24a2c8ad6a4e08d83e8299bfb97d658a8))
* the drain docstring carries the spent-attempt cost a deploy now has ([45dc77d](https://github.com/AZX-PBC-OSS/TaskQ/commit/45dc77d51ec1ce97cac8c2683c0a9aaedee228b3))
* the drain fence comment loses its dash ([b0e0d70](https://github.com/AZX-PBC-OSS/TaskQ/commit/b0e0d7098ae00cbb6ee522cc196736c43a99ec20))
* the event-loop debugging playbook - task dumps, hangs, lag attribution, timing gates, forced interleave ([#432](https://github.com/AZX-PBC-OSS/TaskQ/issues/432)) ([0880292](https://github.com/AZX-PBC-OSS/TaskQ/commit/088029203e57ddc1d14623537424cc2c96e52fe4))
* the exceptions + retry API references, the data model, and the named-error surface ([#665](https://github.com/AZX-PBC-OSS/TaskQ/issues/665)) ([6d3acf5](https://github.com/AZX-PBC-OSS/TaskQ/commit/6d3acf52a3b00b9c7794504418239acec9946852))
* the hardening ledger - the flake families and fix holes the campaign closed, with the classes they belong to ([#433](https://github.com/AZX-PBC-OSS/TaskQ/issues/433)) ([327709f](https://github.com/AZX-PBC-OSS/TaskQ/commit/327709f0da22cc12543043b3c34942740ab69b0d))
* the index migrations' notes name the bounded lock wait beside the build lock ([9cb3b3b](https://github.com/AZX-PBC-OSS/TaskQ/commit/9cb3b3ba900155d8c18dbbb55db5d586a4c80ac7))
* the interrupt semantics stand on their own reasoning ([e270930](https://github.com/AZX-PBC-OSS/TaskQ/commit/e2709304d97f9dce26bee63e3721457dd083608a))
* the invariant corpus - the doctrine, the per-PR gates, and the template that enforces them ([#466](https://github.com/AZX-PBC-OSS/TaskQ/issues/466)) ([b2f6117](https://github.com/AZX-PBC-OSS/TaskQ/commit/b2f611769f7d886be7f4ee32b33060f90c17a8de))
* the isolate reclaim feed carries heartbeat-loss reclaims; the 01.00.17_01 index build holds ACCESS EXCLUSIVE ([2184434](https://github.com/AZX-PBC-OSS/TaskQ/commit/218443464e71f82fbcb3d553a8bb3ee98b9cb164))
* the issue-419 OOM verdict is dead on current main, two RSS-sampled runs ([#476](https://github.com/AZX-PBC-OSS/TaskQ/issues/476)) ([9b2616f](https://github.com/AZX-PBC-OSS/TaskQ/commit/9b2616f4d6cd0bc2327d729701f57450aa10c7df))
* the observability guide names the log-channel exception message bound ([08875a4](https://github.com/AZX-PBC-OSS/TaskQ/commit/08875a441156eb0645f3e28995ea688aea3a593d))
* the page-ceiling and half-life rationales are stated in TaskQ's own terms ([df29d06](https://github.com/AZX-PBC-OSS/TaskQ/commit/df29d066dedc24468b13d3fb95fe9b6584050338))
* the producer's jitter helper names both waits it spreads ([787652d](https://github.com/AZX-PBC-OSS/TaskQ/commit/787652dfbc85ed76c1071886a14e889de37316bd))
* the prose carries no dashes, no ticket references, and none of the banned vocabulary, and it quotes the admin UI's renders verbatim where the UI is the subject ([eeb031b](https://github.com/AZX-PBC-OSS/TaskQ/commit/eeb031b1b41353bf6b1c02c7f3b3ed55fe0b28c7))
* the redis extra floor is redis&gt;=8.0.1 and the workgroup guide names its DI limitation ([4109436](https://github.com/AZX-PBC-OSS/TaskQ/commit/41094365d7542db9b0fc5dd1ccfcc09b0dd88927))
* the scope container's teardown is its own LIFO list, not an exit stack ([fef89d7](https://github.com/AZX-PBC-OSS/TaskQ/commit/fef89d7454cee38082a2ecd49d9aa0ba3696c4d6))
* the settings reference covers every field and the listener descriptions match what worker boot actually does ([6d1b3dc](https://github.com/AZX-PBC-OSS/TaskQ/commit/6d1b3dc169ee5c143c6549616c3c1e9532dd192e))
* the seven missing alert runbooks, a production Dockerfile, and the admin/deploy doc drift ([1bb385e](https://github.com/AZX-PBC-OSS/TaskQ/commit/1bb385e638a617ae7d7064e9913c31d8d0daca04))
* the timeout-hold rationale stands on its own reasoning ([acdd68e](https://github.com/AZX-PBC-OSS/TaskQ/commit/acdd68ef350a24bdf858f03526afd660dd8de8ab))
* the tors adoption map and its measured benchmark harnesses ([#446](https://github.com/AZX-PBC-OSS/TaskQ/issues/446)) ([00e4940](https://github.com/AZX-PBC-OSS/TaskQ/commit/00e49406cd1342de8ed47013f150b3ceb44a97dc))
* the worker-side re-pend arms name the producer's poll floor as their wake source ([a6deccf](https://github.com/AZX-PBC-OSS/TaskQ/commit/a6deccf1a3498e94afd5234f13c4c78ee5fc73c4))
* **troubleshooting:** an abandoned job is an unhonoured operator cancel, not a worker restart ([d842848](https://github.com/AZX-PBC-OSS/TaskQ/commit/d84284821004e118581b74b8b03414312f12a081))
* update Backend protocol listing in architecture guide ([f6ec7c9](https://github.com/AZX-PBC-OSS/TaskQ/commit/f6ec7c92dcef51f8272aa140d869391e2e126150))
* update rate-limiting guide and architecture for typed key_fn ([ebfb75c](https://github.com/AZX-PBC-OSS/TaskQ/commit/ebfb75c9e0a9ed1812b2b8670dd6ea2427b8cd9f))
* update workers.md, cli.md, architecture.md for until-idle mode ([4f27c44](https://github.com/AZX-PBC-OSS/TaskQ/commit/4f27c44a951274191effd36240d8fb0c080359a5))
* upgrading notes for the capped-jitter distribution and the bounded migration lock wait ([65b5a57](https://github.com/AZX-PBC-OSS/TaskQ/commit/65b5a57540cf5980326a9fc2006a3ef7392cc37b))
* **upgrading:** a platform grace pinned to the old 75s termination default is raised above the worker's worst case before upgrading ([259cd5c](https://github.com/AZX-PBC-OSS/TaskQ/commit/259cd5c30c8e7c48e40924a8ca5f5edfef90fae1))
* **upgrading:** warn that capacity literals no longer win, and pin the asymmetry ([043fa98](https://github.com/AZX-PBC-OSS/TaskQ/commit/043fa98a90ac714432840e3736913b306fe8bffe))
* **worker:** failure-log contract names the events that are actually emitted ([ffbc79c](https://github.com/AZX-PBC-OSS/TaskQ/commit/ffbc79c24293d7fffd03361d2e8c30e107a42be7))


### Miscellaneous Chores

* a cross-actor idempotency_key hit raises instead of returning the first actor's job ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* bounded inputs reject previously-accepted values at the boundary ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* bulk enqueues partition max_pending admission per actor ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* **deps:** bump dotenvmodel to &gt;=1.0.0,&lt;2, adopt 1.0 defaults, drop workarounds ([ea22a66](https://github.com/AZX-PBC-OSS/TaskQ/commit/ea22a66526054f4bb894392ece0e198a1349cdea))
* firstof and allof DST strategies actually apply now ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* heartbeat_timeout is enforced at reclaim: only a non-positive value is refused at enqueue ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* operator re-runs keep the attempt counter and raise the max_attempts ceiling ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* queue names, tags and keyed keys reject trailing newlines ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* snoozes and admission denials are counted state with HTTP-429 semantics ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* sub-enqueue failure events carry error_class and error_message ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* taskq._json.dumps() requires str dict keys ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* taskq.cron.consecutive_failures is relabeled by actor and bounded ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* the actor-config import surface moved off taskq.worker ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* the SAML cookie-less ACS fallback is opt-in and defaults off ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* the state_change log event is renamed state-change ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* unique_for's default unique_states now includes succeeded ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* validate_actor_payload renames actor_name to actor and sanitizes its errors ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* wait_for_batch raises on an empty batch by default ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* worker pools send no per-connection GUCs in the startup packet ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))
* WorkerSettings stops the worker at load time on invalid values ([f0f15f1](https://github.com/AZX-PBC-OSS/TaskQ/commit/f0f15f18a5fc3002d2b778f96da75b63aa6c2972))


### Code Refactoring

* **cli:** extract the doctor analysis engine to taskq._doctor ([#628](https://github.com/AZX-PBC-OSS/TaskQ/issues/628)) ([43a68f8](https://github.com/AZX-PBC-OSS/TaskQ/commit/43a68f842059162bd7bc6fae859b477be29cbe9b))
* conftest unit-test isolation uses public RateLimitRegistry.clear() ([da64077](https://github.com/AZX-PBC-OSS/TaskQ/commit/da64077bfadaa5ae84d6316f3f510c665774fef9))
* **connections:** hoist single lock-budget pairs derivation shared by client and worker pools ([#632](https://github.com/AZX-PBC-OSS/TaskQ/issues/632)) ([58aec7d](https://github.com/AZX-PBC-OSS/TaskQ/commit/58aec7d814c2faaa0cad590c07eed8bfaa6c3418))
* **constants:** dedupe the schema-identifier guard into require_schema() ([#624](https://github.com/AZX-PBC-OSS/TaskQ/issues/624)) ([1462567](https://github.com/AZX-PBC-OSS/TaskQ/commit/146256717b3bde6447751ec27c13c2fa28effa3d))
* drop the clock parameters left dead by the DB-clock unification ([b888823](https://github.com/AZX-PBC-OSS/TaskQ/commit/b88882327b8be43ce7925b25c7fb792bdb688160))
* extract filter→SQL WHERE builder into _filter_sql.py ([4262eeb](https://github.com/AZX-PBC-OSS/TaskQ/commit/4262eeb859d406287089b502853c2733de92bbee))
* extract filter→SQL WHERE builder into _filter_sql.py ([3ca37a3](https://github.com/AZX-PBC-OSS/TaskQ/commit/3ca37a3de0d0e35122b8ff881e0abb33caae3a20))
* extract the two cleanest phases from the A3 god-functions ([#637](https://github.com/AZX-PBC-OSS/TaskQ/issues/637)) ([c70a827](https://github.com/AZX-PBC-OSS/TaskQ/commit/c70a82783eb8781debfc4d72d80db21c53c263dd))
* move actor_config and actor_config_ops to top-level package ([c2b1674](https://github.com/AZX-PBC-OSS/TaskQ/commit/c2b1674cbe96ec70fdc0d44823e3e96e2aef53ef))
* **obs:** type the exc_info boundary honestly for pyright strict ([7cbf553](https://github.com/AZX-PBC-OSS/TaskQ/commit/7cbf55306b487d4760f3a2f7f4d77bc31f58d653))
* **ratelimit:** extract the dependency-guard preamble into _require_pg/_require_redis; collapse the single-statement sweeps ([#634](https://github.com/AZX-PBC-OSS/TaskQ/issues/634)) ([2562d32](https://github.com/AZX-PBC-OSS/TaskQ/commit/2562d32e538ee1a3e27c1053fa1edc1435a2cd72))
* remove sub_job_inherit_tags kill switch ([aa1fdfc](https://github.com/AZX-PBC-OSS/TaskQ/commit/aa1fdfc714f59c57ae042805eba670b9ea5b6ab9))
* rename JobFilter.active to unfinished; single-source the error-class constants ([8b29249](https://github.com/AZX-PBC-OSS/TaskQ/commit/8b292490a606f6161771361ea1c70d42885decf2))
* resolve every remaining accepted-and-ignored parameter ([4b9fc12](https://github.com/AZX-PBC-OSS/TaskQ/commit/4b9fc12030346d9d92ae38c2acbd80496e48a874))
* style and architecture improvements in batch subsystem ([dcd1643](https://github.com/AZX-PBC-OSS/TaskQ/commit/dcd164367ec374905244783ab1d80782255f5650))
* terminal writes take typed outcome branches; denial_reason persists on the snoozed deadline exit ([70611b7](https://github.com/AZX-PBC-OSS/TaskQ/commit/70611b75379ad345e79b65d4f57653885b7c2a96))
* the architecture pass - the sweep loop's eight copy-paste blocks become a registry, the humantime cascade single-sourced, the layering named ([#583](https://github.com/AZX-PBC-OSS/TaskQ/issues/583)) ([facdd86](https://github.com/AZX-PBC-OSS/TaskQ/commit/facdd86a4234afc76eeb0b21e416422d91bc8316))
* the client's two Postgres poll streams share one loop and one terminal set ([3e7b2cc](https://github.com/AZX-PBC-OSS/TaskQ/commit/3e7b2cc698e40d9a609b9b0260bf2fafb188c16f))
* the consolidation pass - shared SQL fragments, shared test harnesses, and the insights module's own arms single-sourced ([#572](https://github.com/AZX-PBC-OSS/TaskQ/issues/572)) ([70cfdfb](https://github.com/AZX-PBC-OSS/TaskQ/commit/70cfdfb60dca04cc7050be37ba41125781c2ea83))
* the cron tick statement has one renderer, shared by the tick and the plan-shape audit ([4cc8d10](https://github.com/AZX-PBC-OSS/TaskQ/commit/4cc8d102278e751af1136e936646f438f0e85af5))
* the pg reload drains delegate to the shared bounded-close helpers ([#626](https://github.com/AZX-PBC-OSS/TaskQ/issues/626)) ([3a5aa98](https://github.com/AZX-PBC-OSS/TaskQ/commit/3a5aa987f5f25627b68104f298c13387b0c33128))
* the scope container no longer builds an exit stack it never uses ([5c2e56e](https://github.com/AZX-PBC-OSS/TaskQ/commit/5c2e56e310408a05c56ce352d58d6ee5397be973))
* the sweeps and the leader issue the wake through the one shared statement ([4fe9086](https://github.com/AZX-PBC-OSS/TaskQ/commit/4fe908623209283b561863b52e8798050e29f0d3))


### Build System

* **deps:** bump actions/setup-node from 5 to 7 ([#256](https://github.com/AZX-PBC-OSS/TaskQ/issues/256)) ([00effd7](https://github.com/AZX-PBC-OSS/TaskQ/commit/00effd7f6d3a712a29c9af4916e5e6d700f7ee9e))
* **deps:** bump the python-minor-patch group with 8 updates ([#257](https://github.com/AZX-PBC-OSS/TaskQ/issues/257)) ([e335039](https://github.com/AZX-PBC-OSS/TaskQ/commit/e3350395864130b4d635e212ecb1dc749716be73))
* **deps:** uuid-utils moves to 1.0.0: the pin floor rises and the lock follows ([f75f752](https://github.com/AZX-PBC-OSS/TaskQ/commit/f75f752d57a5f01375ad7e273cc24345ec4a5cea))
* keep the worktree venv symlink out of the tree ([f069490](https://github.com/AZX-PBC-OSS/TaskQ/commit/f069490e08b2fdb1ed387f093499042e5ccb6e51))
* the venv path is ignored as a symlink too ([a52cf95](https://github.com/AZX-PBC-OSS/TaskQ/commit/a52cf95dafb0a37c87c3dc5401f20528691e6c03))


### Continuous Integration

* add the released-migration upgrade gate and the conventional-commit title gate ([#641](https://github.com/AZX-PBC-OSS/TaskQ/issues/641)) ([5f37b18](https://github.com/AZX-PBC-OSS/TaskQ/commit/5f37b18af72b7e31ddc11e043c9e94d1e9514a08))
* every leg runs -n 2 on the 4-core standard runners - the density is the defect ([#540](https://github.com/AZX-PBC-OSS/TaskQ/issues/540)) ([210eccd](https://github.com/AZX-PBC-OSS/TaskQ/commit/210eccd4a9568dd345b1ebf69e81adc8adf24376))
* install Node for the admin.js behaviour tests ([41feaa6](https://github.com/AZX-PBC-OSS/TaskQ/commit/41feaa611f5c5e181ee71ea631072553bb37d272))
* large runners for the slow and coverage lanes, a serial load-sensitive lane, and the complete extra-marker set ([72e5047](https://github.com/AZX-PBC-OSS/TaskQ/commit/72e504787caf5ca97688c1a13a0f913ccad28e4c))
* large runners for the slow and coverage lanes, serial load-sensitive lane, complete extra markers and collection guards ([334ab09](https://github.com/AZX-PBC-OSS/TaskQ/commit/334ab09d1cd6dbb62ba70a4ebf25c02bdc8c90ac))
* make uv usage locked, no-sync and interpreter-pinned ([a19b732](https://github.com/AZX-PBC-OSS/TaskQ/commit/a19b7327e5f48a11912d75aa2bb296baf27be0df))
* make uv usage locked, no-sync and interpreter-pinned ([81d18ba](https://github.com/AZX-PBC-OSS/TaskQ/commit/81d18baf7f34997dcdfa3fe9af922b631fe797cf))
* per-leg sync args carry every extra flag; the fastapi leg excludes redis-only tests; the redis sweepaudit file gates and tags on fastapi ([b2bc6ad](https://github.com/AZX-PBC-OSS/TaskQ/commit/b2bc6ad7cdaf95b78a27a1cd1173161d4d9b6af5))
* shard the long poles (full suite 4x, coverage 4x, load-sensitive 4x) ([#741](https://github.com/AZX-PBC-OSS/TaskQ/issues/741)) ([ba1e798](https://github.com/AZX-PBC-OSS/TaskQ/commit/ba1e7986679f75356fece1fb1161d2651bba5bd6))
* the base, slow, and coverage lanes run on the standard runner until the org's larger-runner labels exist: the pinned labels matched no runner and queued those legs forever ([594d42c](https://github.com/AZX-PBC-OSS/TaskQ/commit/594d42c853a81773f529754a60199cd361d53fda))
* the coverage leg runs at the per-worker density it was calibrated for ([#451](https://github.com/AZX-PBC-OSS/TaskQ/issues/451)) ([f08a7c5](https://github.com/AZX-PBC-OSS/TaskQ/commit/f08a7c5f01d2a7dd73eb68ad17aaa7796bce166a))
* the cross legs run the families' union in one interpreter, and every cross sync installs fastapi for the shared web harness ([6118bef](https://github.com/AZX-PBC-OSS/TaskQ/commit/6118bef5918414af876bce6e08757797228d839a))
* the head-stamp verifier gates main pushes only ([#692](https://github.com/AZX-PBC-OSS/TaskQ/issues/692)) ([15fa15a](https://github.com/AZX-PBC-OSS/TaskQ/commit/15fa15a287e886297c6cbc09c1ed656441ab3690))
* the Postgres version matrix - 15 through 18 covered by the system-e2e tier, the image seam that makes every version swept by the same rule ([#554](https://github.com/AZX-PBC-OSS/TaskQ/issues/554)) ([c0dd706](https://github.com/AZX-PBC-OSS/TaskQ/commit/c0dd706228f1cf45f0a0ea208f2fb145272863ff))
* the workflow runs for the sweep branch's pushes and for PRs against main or the wave2 integration branch ([fa5fb24](https://github.com/AZX-PBC-OSS/TaskQ/commit/fa5fb2482446beec1a47e08f486b7eb01cae57fa))

## [0.2.2](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.2.1...v0.2.2) (2026-07-22)


### Continuous Integration

* local self-contained publish workflow with attestations off ([#15](https://github.com/AZX-PBC-OSS/TaskQ/issues/15)) ([07fcfce](https://github.com/AZX-PBC-OSS/TaskQ/commit/07fcfced7d4cf8de26859d24b9282ba16a0a25f8))

## [0.2.1](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.2.0...v0.2.1) (2026-07-22)


### Continuous Integration

* fix reusable-workflow publish — conditional attestations, manual republish dispatch ([#12](https://github.com/AZX-PBC-OSS/TaskQ/issues/12)) ([8798fdd](https://github.com/AZX-PBC-OSS/TaskQ/commit/8797fdd8ab7605b15879c0121055726aa465d26d))

## [0.2.0](https://github.com/AZX-PBC-OSS/TaskQ/compare/v0.1.0...v0.2.0) (2026-07-22)


### Features

* managed-identity connections, credential hot-reload, BYO pools ([df9d7c3](https://github.com/AZX-PBC-OSS/TaskQ/commit/df9d7c35ad00f267a6cffc0460a0a0a2cd0ec922))
* managed-identity connections, credential hot-reload, BYO pools ([a754fd7](https://github.com/AZX-PBC-OSS/TaskQ/commit/a754fd730e21f939b2ad4e6e1acd0ebca78c1eb5))


### Bug Fixes

* handle ENOTSOCK in stale socket cleanup, add session backstop fixture ([dc87254](https://github.com/AZX-PBC-OSS/TaskQ/commit/dc8725424fe1c788234d51e9d73dc38b0b92facf))
* log traceback on generic job exceptions ([63d18ca](https://github.com/AZX-PBC-OSS/TaskQ/commit/63d18caafffbcfc9b7fd739cde16a8b2f083b70f))
* PR review correctness fixes, reload hardening, isolated test infra ([5cb6483](https://github.com/AZX-PBC-OSS/TaskQ/commit/5cb64837a28a514c4f2c13ee520af6aa2c5681c8))
* stop swallowing exceptions in worker exception handlers ([4ff0065](https://github.com/AZX-PBC-OSS/TaskQ/commit/4ff0065f242a45a34ee27f9325640114124c0540))
* stop swallowing exceptions in worker exception handlers ([fc7786b](https://github.com/AZX-PBC-OSS/TaskQ/commit/fc7786b3ba6565f6cb4c17879dbf05f71689120d))
* stringify job ids ([8dbf369](https://github.com/AZX-PBC-OSS/TaskQ/commit/8dbf369353fd649997dcf65013b927cd9b263396))


### Documentation

* improve examples, add real-world actors, deployment/troubleshooting/tutorial guides ([1d02b34](https://github.com/AZX-PBC-OSS/TaskQ/commit/1d02b34743014a1edf5574f961853a766761e637))


### Continuous Integration

* add release-please for automated release PRs, tags, and PyPI publish ([#10](https://github.com/AZX-PBC-OSS/TaskQ/issues/10)) ([ab86d7d](https://github.com/AZX-PBC-OSS/TaskQ/commit/ab86d7d371faf550aad8fdceb5f95b9d5da37b48))
* only deploy docs on push to main, not on PRs ([afaffc7](https://github.com/AZX-PBC-OSS/TaskQ/commit/afaffc79c7690db6c2947f61a0e71cf7778bc3d9))

## 0.1.0 - 2026-07-08

### Added

- **Core Job System**
  - `@actor` decorator with typed `ActorRef` references
  - `TaskQ` facade for enqueueing and managing jobs
  - `JobsClient` for job queries, cancellation, and inspection
  - `JobHandle` for awaiting individual job results
  - Batch enqueue with `wait_for_batch` and `BatchHandle`

- **Worker System**
  - Multi-queue worker with configurable concurrency
  - Leader election for singleton job dispatch
  - Graceful shutdown with drain semantics
  - Heartbeat-based lease management
  - Workgroup orchestration for multi-replica deployments

- **Rate Limiting**
  - Sliding window (GCRA) algorithm
  - Token bucket algorithm
  - Composable rate limit groups
  - PostgreSQL and Redis backends

- **Scheduling**
  - Cron-based recurring schedules via `cron()`
  - Delayed job execution

- **Reliability**
  - Configurable retry policies with exponential backoff
  - Job cancellation with phase tracking
  - Idempotency keys and identity-based deduplication
  - Max pending and backpressure controls

- **Observability**
  - Vendor-neutral OpenTelemetry integration
  - Structured logging via structlog
  - Prometheus metrics exporter (optional extra)

- **Admin UI**
  - FastAPI-based web dashboard with htmx
  - Real-time SSE updates
  - Job inspection, queue management, worker monitoring

- **Progress Tracking**
  - Progress event streaming
  - Optional Redis fanout for real-time updates

- **Dependency Injection**
  - Scoped DI container with provider registry
  - Singleton and request scopes

- **Developer Experience**
  - `taskq` CLI (Typer) for migrations, health checks, admin UI, and workgroup management
  - Forward-only SQL migration runner
  - `taskq.testing` module with in-memory backend, fixtures, and assertions
  - Full type safety with py.typed marker

### Changed

- N/A (initial release)

### Security

- No known security issues
