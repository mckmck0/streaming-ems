# 05 · Deploy and infrastructure

## Current consensus

### uv project and tooling

- One uv project `ems` at the repo root, `requires-python >= 3.13`, `default-groups = ["dev", "ingest",
  "actors"]`.
- **Version policy** (decided 2026-11-15, spec 010; P12): every version is pinned exactly (`uv.lock`, image tag
  plus digest, action commit SHA), and a new or bumped pin takes the newest release, with no minimum age,
  because security fixes arrive often. Read the release notes before a bump and run the tiers after it. Until
  2026-11-15 pins had to be at least two weeks old (`[tool.uv] exclude-newer`, now removed); the pins added
  before that date are listed under Open questions.
- Dependency layout: `[project].dependencies` hold what contracts and settings need (pydantic, pydantic-settings,
  ruamel.yaml, structlog, typer, tzdata); group `ingest` holds the generator (confluent-kafka, numpy, scipy,
  pandas, pyarrow, pvlib, demandlib, holidays, faker, jsonschema, httpx, tenacity, lxml); group `actors` the
  Restate SDK service (restate-sdk, hypercorn; spec 010); group `dev` the tooling (incl. respx, pytest-cov,
  coverage). The image also ships `mappings/` (`EMS_MAPPINGS_DIR`).
- Exact pins only where behaviour depends on them: ruff 0.16.10 (= ruff-pre-commit rev), ty 0.0.84, faker
  40.40.0 (locale data feeds a golden catalog test), pvlib 0.16.1 and demandlib 0.2.2 (APIs used directly).
- Test tiers by directory and marker (`tests/conftest.py` adds the marker): `make test-unit` = unit + property;
  `make test-integration`, `make test-e2e`, `make test-fault` = against the compose stack (each starts its own SDK
  service on 127.0.0.1:9080 and its own ingress containers on prefixed topics); `make ci` = lint + type-check +
  test-unit. Each tier writes coverage to `logs/.coverage.<tier>` (pytest-cov 7.1.0, coverage 7.17.3 with
  `patch = ["subprocess"]`, so the SDK service a tier starts is measured too); `make report-coverage` combines
  them into `logs/coverage.xml`.
- Experiments (spec 012): `make exp NAME=<id> [CONFIRM=yes]` runs `experiments/configs/<id>.yaml` through `python -m
  ems.experiments.run`, under `caffeinate -i` where that exists (macOS: no idle sleep during a run). It asks once, because every run wipes the Kafka and Restate volumes and starts `kafka` and
  `restate` with journal retention `0s` (no `kafka-init`: `up --wait` failed at random when the one-shot job exited
  before compose looked, and a run ensures its own prefixed topics); it starts its own SDK service on 9080 with
  `EMS_TIMING_LOG` set (the optional timing log path; unset means no log) and ingress projects `ems-exp-*`. Results
  go to `experiments/results/` (gitignored).

### CI (spec 010)

`.github/workflows/ci.yml` runs `make ci` on every push to `main` and every pull request, on `macos-26` (arm64,
like the author's machine; three golden digests of the generator differ on Linux, risk G12) with
uv 0.13.8 (`astral-sh/setup-uv` v10.3.3, commit `68559e99cc807c1eb7e9238fd43a15bba460eec2`) after
`actions/checkout` v7.0.1 (commit `3d3c42e5aac5ba805825da76410c181273ba90b1`). Default permissions are read-only.
The job writes the unit and property tiers' coverage total to its summary; no job can write to the repository.
There is no coverage badge: the repository ruleset lets no bot create a branch or push to `main`, and a
personal-account repository cannot list GitHub Actions as a bypass actor (dropped 2026-11-20). The integration, e2e and fault tiers need Docker, Kafka and Restate and run on the author's machine
(risk H2). The lockfile passes `uv lock --check` with both uv 0.12.5 (local) and 0.13.8 (CI).

### Compose (`infra/docker-compose.yml`, spec 001)

One Kafka broker, RF 1, in every environment (spec 006): broker replication and failover are out of thesis
scope (risk K9), so there is no multi-broker profile; the fault experiments target Restate and the SDK service.

| Service | Image (tag + digest, verified 2026-10-20) | Notes |
|---|---|---|
| `kafka` | `apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837` (released 2026-06-25) | JVM image; single KRaft broker+controller; host `127.0.0.1:9092` |
| `kafka-init` | `ems-gen:local` (built from `infra/ems-gen.Dockerfile`) | `ems-gen topics ensure`; one-shot |
| `kafka-ui` | `ghcr.io/kafbat/kafka-ui:v1.5.0@sha256:7cda86a33344160309fdb65146332e4da65db81a945614f2fe32e210803f6fd1` (2026-04-20) | read-only, host `127.0.0.1:8088`; `mem_limit` 512 MB (peak 405 MiB; spec 012: every long-running service has a limit) |
| `ems-gen` (profile `gen`) | `ems-gen:local` | realtime generator |
| `restate` (spec 010) | `restatedev/restate:1.8.2-20261221@sha256:e36a85cb39cd009da34614ed548fc1047b990e1dbb62ad8fe6dfb81858c9f458` | one node `restate-1`, cluster `ems`, memory pools RocksDB 512 MiB, invoker 512 MiB, query engine 384 MiB, Bifrost record cache 128 MiB (spec 012), journal retention `${EMS_RESTATE_JOURNAL_RETENTION:-1d}`, volume `restate-data`; ingress `127.0.0.1:8080`, admin `127.0.0.1:9070`; healthy when admin `/health` and ingress `/restate/health` answer; `mem_limit` 2 GB (peak 1,556 MiB) |
| `ingress-meters`, `ingress-forecasts`, `ingress-prices` (profile `ingress`, spec 010) | `ghcr.io/restatedev/ingress-integration-kafka:0.1.1-20261109@sha256:20704c886ee4dcc4046bab1743dc424bb08b2317ce1bc6da55ce738345ce01b1` | linux/amd64 only (emulated on Apple Silicon); started by `make register`, removed by `make down`; `restart: unless-stopped`; `-Xmx256m`, `mem_limit` 768 MB (peaks 475, 558 and 288 MiB); healthcheck bash `/dev/tcp` on the metrics port 9464; no host port |

Generator image bases: `python:3.13.15-slim-trixie@sha256:7c61056e61ac89e852de05f3dc6fa51a6dd2181797bceed46aa725dd7cb2cd3b`
(pushed 2026-09-25) and `ghcr.io/astral-sh/uv:0.12.21@sha256:a7aed3216253ee804de3e2d8afa5073baa1a177335345d43845cd4165e43b711`
(2026-09-29). Debian/glibc is required: confluent-kafka 2.15.1 ships no musl wheels. The project is installed
non-editable so the runtime stage needs no source tree.

Kafka settings and why (sources: apache/kafka 4.3.1 `docker/` sources and examples, Kafka 4.3 docs; checked
2026-10-20):

- Every `KAFKA_*` variable becomes a broker property, so the kafka service has no `env_file` and generator
  settings use the `EMS_` prefix.
- Configuring from env drops the image's single-node defaults: offsets, transaction state **and**
  `share.coordinator.state.topic.*` need RF/min-ISR 1.
- `KAFKA_LOG_DIRS=/var/lib/kafka/data` with the named volume there; otherwise nothing persists.
- Static `KAFKA_CONTROLLER_QUORUM_VOTERS`; `controller.quorum.bootstrap.servers` breaks the image's auto-format.
- `CLUSTER_ID` (no prefix) is fixed in compose (not a secret); changing it needs `make reset`.
- Healthcheck uses `/opt/kafka/bin/kafka-broker-api-versions.sh` (not on PATH) with a 128 MB heap.
- Heap 512 MB, container memory limit 1 GB (Docker Desktop VM: 7.75 GiB shared with Restate, and with kind only if the
  optional Helm spec runs).
- `auto.create.topics.enable=false`; clients also set `allow.auto.create.topics=false`.
- kafka-ui depends on kafka-init `service_completed_successfully`, which also makes `docker compose up --wait`
  wait for the one-shot job. kafka-ui v1.5.0 shows the 4.3 broker version as "Unknown" (cosmetic); fallback
  broker `apache/kafka:4.2.2@sha256:1213eb3943d551e5ed1fca7a4e109001cee35770b66a02a0c37a8964efe09b69`.
- Host clients set `broker.address.family=v4`: librdkafka on macOS otherwise tries `::1` first.

### Topic profiles (`config/topics.yaml`)

`live` (CreateTime, `message.timestamp.after.max.ms` 1 h, `before.max.ms` = retention), `sim` (retention −1,
any timestamp), `scale` (48/3 partitions, `retention.bytes` cap); all RF 1. Reason: Kafka 4.0
changed `after.max.ms` to 1 h (KIP-1030) and time-based retention deletes old-timestamped data within minutes;
`ems-gen run` preflight refuses incompatible combinations.

### Ports on the host (all bound to 127.0.0.1)

9092 Kafka, 8088 Kafka UI, 8080 Restate ingress, 9070 Restate admin and UI, 9080 the SDK service (`make dev`, the
test tiers), 9081 the spike's second deployment (`make spike`). The Restate node port 5122 stays inside compose.
Memory limits in the 7.75 GiB Docker Desktop VM: Kafka 1 GB, Restate 2 GB, 768 MB per ingress container (the
peaks are from `experiments/results/ingress-skew-20261116T081120Z`, an unpaced backfill of 34,627 records).

### Versions verified 2026-10-20

| Artefact | Version | Released | Source |
|---|---|---|---|
| confluent-kafka (bundles librdkafka 2.15.1, zstd) | 2.15.1 | 2026-09-10 | pypi.org/project/confluent-kafka |
| pvlib | 0.16.1 | 2026-09-26 | pypi.org/project/pvlib |
| demandlib | 0.2.2 | 2025-04-09 | pypi.org/project/demandlib |
| holidays | 0.105 | 2026-09-21 | pypi.org/project/holidays |
| httpx / tenacity / lxml / respx (spec 002) | 0.28.1 / 9.1.4 / 6.1.3 / 0.23.1 | 2024-12-06 / 2026-02-07 / 2026-09-02 / 2026-04-08 | pypi.org |
| restate-server (verified 2026-12-22; 1.8.1-hotfix.2 before) | 1.8.2, the newest release (newest build `restatedev/restate:1.8.2-20261221`, index digest `sha256:e36a85cb39cd009da34614ed548fc1047b990e1dbb62ad8fe6dfb81858c9f458`, arm64 and amd64) | 2026-12-17 00:27 UTC | github.com/restatedev/restate/releases, Docker Hub registry API |
| Kafka ingress integration (spec 010; verified 2026-11-15) | 0.1.1 (git tag `v0.1.1`, 2026-10-21), newest build `0.1.1-20261109`, digest `sha256:20704c886ee4dcc4046bab1743dc424bb08b2317ce1bc6da55ce738345ce01b1`, linux/amd64 only; bundles `kafka-clients` 4.2.0 | 2026-11-09 | github.com/restatedev/ingress-integration-kafka, ghcr.io registry API |
| restate-sdk (verified 2026-12-22; 1.5.2 before) | 1.6.0, exact; no base dependencies | 2026-12-09 | pypi.org/project/restate-sdk |
| hypercorn (spec 010) | 0.18.0, exact | 2025-11-08 | pypi.org/project/hypercorn |
| coverage / pytest-cov (spec 010) | 7.17.3 / 7.1.0 | 2026-11-12 / 2026-03-21 | pypi.org |
| uv in CI / setup-uv / checkout / runner (spec 010) | 0.13.8 / v10.3.3 / v7.0.1 / `macos-26` (arm64) | 2026-11-12 / 2026-10-28 / 2026-07-20 / GA | GitHub API, actions/runner-images |

### Restate (decided 2026-11-14, pinned in spec 010)

- Restate 1.8.2 since 2026-12-22; 1.8.1-hotfix.2 from 2026-11-15 until then. The Kafka ingress integration needs
  1.8.1 or later, and Restate's in-server Kafka subscriptions are not used (`00-overview.md`, K6).
- What 1.8.2 changes for us (release notes, <https://github.com/restatedev/restate/blob/v1.8.2/release-notes/v1.8.2.md>):
  - at most 16 invocations per HTTP/2 connection to the SDK service (was 128), and each connection is replaced after
    5 minutes plus up to 10 %. Both defaults are kept. They bear on risk K16;
  - `status` and `completion_result` in `sys_invocation` are deprecated for `stage`, `effective_status` and
    `completed`. Our queries use the new columns. `backlog` results of `make measure` therefore count by
    `effective_status` (`new` was `pending`);
  - a partition leader keeps at most 500 commands in flight, and an idle invocation can be suspended when others wait
    for a slot. We set no limit on concurrent invocations;
  - the image's `restate` CLI no longer reads `.env` files, which nothing here relied on.
- Upgrading from 1.8.1 needs no data migration: a volume written by the hotfix started on 1.8.2 with its state
  readable (2026-12-22). No option that blocks a rollback is on. On 1.8.2 with `restate-sdk` 1.6.0 the integration (35
  tests), e2e (7) and fault (6) tiers pass, the bit-exact checks included.
- `restate-sdk` 1.6.0 changes sessions, agents and a preview option (`explicit_recovery`, removed) that we do not use.
  It also tells Restate what a waiting handler waits for, so Restate may suspend it.
- Restate re-pushes its release lines weekly with OS updates; pins use a dated tag plus digest.
- Configuration in compose, all confirmed with `restate-server --dump-config`: `RESTATE_NODE_NAME=restate-1`,
  `RESTATE_CLUSTER_NAME=ems`, `RESTATE_ROCKSDB_TOTAL_MEMORY_SIZE="512 MiB"` (shown as `512.0 MiB`). The server's
  default retry policy (500 ms, ×2, at most 1 min, 70 attempts, then pause) is left as it is.
- Memory pools (spec 012, risk K15). Restate's pools are budgets, and the defaults of the other three (invoker
  1.5 GiB, query engine 1 GiB, Bifrost record cache 250 MiB) summed above the 2 GiB `mem_limit`
  (<https://docs.restate.dev/server/memory>, read 2026-11-22). Compose now sets
  `RESTATE_WORKER__INVOKER__MEMORY_LIMIT="512 MiB"` (`[worker.invoker] memory-limit`; an invocation starts at
  32 KiB, so 512 MiB still leaves room for thousands at once), `RESTATE_ADMIN__QUERY_ENGINE__MEMORY_SIZE="384 MiB"`
  (`[admin.query-engine] memory-size`; the largest query left is the export's `state` read, one service at a time)
  and `RESTATE_BIFROST__RECORD_CACHE_MEMORY_SIZE="128 MiB"`: 1.5 GiB with RocksDB, plus the runtime, under the
  limit. Confirmed with `--dump-config` on 2026-11-25 (`512.0 MiB`, `384.0 MiB`, `128.0 MiB`;
  `tests/integration/test_restate_config.py`). If a validation run is OOM-killed or Restate's anonymous memory
  passes about 1.8 GiB, `mem_limit` goes to `2560m`.
- Journal retention (spec 012, risk A6): `RESTATE_DEFAULT_JOURNAL_RETENTION` comes from
  `EMS_RESTATE_JOURNAL_RETENTION`, `1d` when unset (development keeps journals for debugging); `make exp` starts
  the stack with `0s`. Restate refuses a bare `0` (`RT0002 … expected a human-friendly duration string`). Measured
  on 2026-11-25 (`tests/integration/test_retention.py`): at `0s` a completed invocation without an idempotency
  key leaves `sys_invocation` at once, while a keyed one (`configure`) keeps its status for the idempotency
  retention (24 h) with an empty journal (`P0D`); a service registered before the restart takes the new default.
- Registration guard (spec 011): after the POST, `make register` checks with `curl -fsS` that Restate lists the
  three ingress targets (`Household/on_measurement`, `Weather/on_forecast`, `Tariff/on_price`) and stops before
  any ingress container starts if one is missing, because a deployment at the same URI keeps its old handlers
  under `force: false` (risk K13). Each ingress container sets its own `RESTATE_RECORD_MAPPER_SERVICE`.

## What to build

- Refresh the pins that predate the version policy of 2026-11-15 to their newest releases (risk H4), in a
  change of their own.
- Optional, behind the gate in `00-overview.md` (spec 006): Helm deployment spec, umbrella chart on kind. Where the
  evaluation's scale experiments run is OPEN (`00-overview.md`, spec 012); the laptop validation runs use Docker
  Compose.

## Prerequisites

- Docker Desktop (Engine 29.7, Compose v5.4 on the author's Mac) with Rosetta or QEMU emulation for the
  linux/amd64 ingress image; uv 0.12.5 or newer; `lsof` (the spike's `ctl.sh`).

## Open questions

- OPEN, only if the optional Helm spec is started: single-node Kafka on Kubernetes (Strimzi vs Redpanda).
- OPEN: the refresh of older pins (risk H4). Newest releases checked 2026-11-16: Kafka 4.4.0 (also fixes zstd in
  `apache/kafka-native`), Python image 3.13.18-slim-trixie, uv 0.13.8, ruff 0.17.5 (with the matching
  ruff-pre-commit rev), ty 0.0.104; kafka-ui v1.5.0 and pre-commit-hooks v6.0.0 are already the newest.
