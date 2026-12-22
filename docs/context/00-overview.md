# 00 · Overview: purpose, status, repo map, backlog

## Current consensus

**Purpose.** An energy management system (EMS) for residential prosumers (PV, home battery, grid connection;
Polish market, 15-minute intervals) built on durable stateful actors (Restate Virtual Objects, Python SDK). The
same stream of measurements and prices feeds N battery strategies, each on its own virtual battery, so they can
be compared counterfactually; one live strategy drives the real battery and a Selector actor picks it.
Exactly-once settlement under failures; hundreds of households.

**Research questions** (working version, 2026-12-22; replaces the draft in brief §3). RQ1 is the main axis of the
thesis. RQ3 is in scope; if time runs short, its depth shrinks before anything in RQ1 or RQ2 does.
- **RQ1a:** Do state and settlement stay equal to the offline reference under failures and strategy changes at run
  time, and how long does recovery take?
- **RQ1b:** How do throughput and decision latency depend on the number of households and strategies, and which
  component sets the limit?
- **RQ2:** How much of the MPC's advantage over simple rules remains as the forecast error grows, and how does that
  depend on the tariff?
- **RQ3:** Does condition-aware strategy selection cost less than the best fixed strategy, switching cost included?
  A negative answer is a valid result.

**Scope layers** (brief §3): the core (many strategies on one stream, closed feedback loop, entity decomposition
with durable timers, fleet scale), one research contribution (the closed strategy set of RQ2, below), and zero or
one extra.

### Status of every piece (2026-12-22)

| Piece | Status |
|---|---|
| Claude Code harness (`CLAUDE.md`, `.claude/`) | Built |
| Canonical docs | 00, 01, 02 (runtime, ingress and the actor handlers), 05, 06, 07, 08, 09, 10, 11, 12, 13 written; 03–04 land with the strategy stages |
| ADRs | 0010–0015 accepted (spec 001), 0016 (spec 005), 0017 (time and ordering), 0018–0019 (spec 011), 0020–0022 (spec 012); 0001–0009 are candidates from the brief, not yet written |
| Data pipeline core (spec 001: Kafka stack, contracts v1, `ems-gen`, synthetic household) | Built |
| Live data, record and replay, hybrid mode (spec 002) | Built |
| Scale, background batteries, faults, stats, benchmark (spec 003) | Built |
| Other assets and site types, 3-broker profile (spec 004) | Built; plants removed by spec 005, 3-broker profile by spec 006 |
| Generator narrowed to PV prosumers, contract v1 frozen (spec 005) | Built |
| Simplified scope: one Kafka broker, optional Helm and LLM strategy, results from Restate state (spec 006) | Built |
| Realistic generator statistics: run-consistent forecast errors, persistent peaky base load, hybrid truth (spec 007) | Built |
| Historical backfill on real data: fetch once, build offline, replay; windows 2026-04-02 … 06-30 (spec 008) and 2026-04-02 … 12-04 (stage 4a) fetched | Built |
| Domain core: 2026 tariffs of four DSOs, hourly net-billing settlement with the deposit, price signal, actions, `Policy`, offline reference and stepper (spec 009) | Built |
| Time and ordering model, actor skeleton design (stage 1: ADR 0017, `01-architecture.md`) | Built in stage 3 |
| Restate environment and Kafka into a Virtual Object: Restate 1.8.2 (since 2026-12-22), the Kafka ingress integration, `make register`/`dev`, e2e and fault tiers, coverage, CI, a probe object, the spike reproduced (stage 2, spec 010) | Built |
| Actor skeleton: the assembler, Household, Tariff, Weather, NoBattery, SelfConsumption, Ems, Battery, Meter; corrections of late readings; run configuration (stage 3, spec 011) | Built |
| Clocks and systems experiments: the live deadline clock, strategy changes at run time, the experiment runner (`make exp`), the timing log and the export; laptop validation runs (stage 4, spec 012) | Built |
| Real-data window April–November 2026 | Fetch started 2026-12-22, not yet checked for completeness (risk L1) |
| Systems evaluation, dynamic tariff, strategies and forecasts, Selector | Not built; order below, briefs in `01-architecture.md` |
| Thesis text | Not started; chapter plan in `docs/thesis/outline.md` |
| `frontend/` | Reserved, out of scope |

### Decisions so far (not yet in an ADR)

- Helm 4 (4.2.4, released 2026-08-13) replaces the brief's Helm 3.
- The Python project is named `ems` (was `masters-thesis`).
- 2026-10-20: data comes first. The data-generator work ("Plan 1") is delivered as specs 001–004 and specs are
  written as we go, one piece at a time. Its decisions are ADRs 0010–0015.
- 2026-11-08: the generator models PV prosumers only (household, commercial, solar farm) and wire contract v1 is
  frozen after a one-time in-place amendment (spec 005, ADR 0016).
- 2026-11-08 (spec 006): keep the scope as small as the thesis allows.
  - One Kafka broker (RF 1) in every environment; broker replication and failover are out of scope (the broker
    itself is ADR 0010).
  - The Helm deployment and the LLM-based strategy (CLM-8B) are optional (gate below). Scale experiments run on
    Docker Compose.
  - The first experiment harness exports results from Restate Virtual Object state to Parquet; no Kafka result
    (egress) topic.
- 2026-11-10 (spec 007): realistic generator statistics, no contract change.
  - Hybrid live-site truth is the latest live step minus the synthetic forecast error, behind a truth-source seam
    (`synthetic/truth.py`); satellite radiation comes with the historical-backfill spec.
  - Temperature and wind share the clear-sky index's error structure (shared by valid time plus per run), without
    the timing error; kt errors act in a bounded logit space.
  - Base-load noise has two time scales (fast plus slow AR(1), τ_slow fixed at 3 h), fitted jointly with the
    appliance impulses to the full-load statistics of WPuQ 2019 (German households, CC BY 4.0; Polish
    applicability VERIFY) through a neutral CSV layout. Impulse rates stay at literature values. pvmonitor.pl is
    not used without the operator's written permission.
  - The historical backfill on real data (finding 4) is its own spec.
- 2026-11-12/13 (spec 008): historical backfill on real data, pulled ahead of the Kafka-ingestion spec.
  - Fetch once, replay many: `ems-gen history fetch` stores raw responses with SHA-256 and a manifest;
    `ems-gen history build` builds events offline and byte-deterministically; meters are stored in the recording,
    not recomputed at replay. The `run_id` is chosen at build (default: the recording name).
  - Real: PSE RCE, archived forecast runs (Open-Meteo Single Runs; ICON-D2 inside its domain, DMI HARMONIE east of
    20.34° E, as live), observed truth (DWD MTG satellite radiation, ERA5 temperature and wind). Households stay
    synthetic. Real-data sites are `live.locations`; sites with a site-controlled battery are refused.
  - Forecast availability is one table per `forecast_model` (`ems.contracts.availability`): 120 min for ICON-D2
    and synthetic forecasts (was 90), 195 min for DMI; public availability plus Open-Meteo's 10-minute wait.
  - `source_system` values `open-meteo-single-runs` and `synthetic-history`; prices keep `pse-rce`.
  - `ems-gen replay` runs the topic preflight for every recording; `--background` generates the synthetic fleet
    around a history recording.
  - Not DMI everywhere: at Poznań ICON-D2's GHI error was 11–19 % lower and its 15-minute radiation native
    (spec 008 plan §3).
- 2026-11-13 (spec 009): the domain core, written in parallel with spec 008.
  - Settlement follows the 2026 bill: G11/G12/G12w of Enea, Energa, PGE and Tauron with their incumbent sellers,
    sourced config per version (`config/tariffs/`); hourly vector-balanced net-billing with RCE or RCEm by first
    feed-in and the deposit (1.23, m+1 assignment, energy-only offset, 12 months, refund cap before 1.23).
  - Brief §5.2 changes: `Tariff` stays keyed by market and serves price curves only; per-site tariff rules come
    from config through `ems.tariffs` and the domain functions. `Meter` calls `settle_quarter` only.
  - Cost metric: `bill_pln` primary, `deposit_closing_pln` beside it, `ledger_net_cost_pln` for additive statistics
    (11).
  - The action set gains `SELF_CONSUME` (the self-consumption baseline); the dynamic (day-ahead) tariff is dropped
    for now.
- 2026-11-14 (stage 1, docs only): the time and ordering model and the actor skeleton (`01-architecture.md`).
  - Each household orders its own inputs by event-time watermarks; there is no global clock, barrier or replay
    driver (ADR 0017). Late readings wait `L` = 8 quarter-hours, then the step runs on an estimate.
  - Kafka reaches Restate only through the standalone Kafka ingress integration, on Restate 1.8.1-hotfix.2.
    Restate's in-server Kafka subscriptions are documented as old and due for removal: nothing is built on them
    and no fallback is kept. This replaces the "Kafka subscription" and "Restate 1.7.13" wording in the
    consequences of ADRs 0010, 0011, 0012 and 0015; their decisions stand. ADR 0010 checked the broker against
    Restate's bundled Kafka client; the integration's client is checked in stage 2 (V11 in 01).
  - Scheduled commands are data in actor state, fired at their step in sim and live. Durable timers remain for
    the live deadline and, later, forecaster refreshes (this narrows a consequence of ADR 0011).
  - The skeleton is `Household`, `Tariff`, `Weather`, `Ems`, `Battery`, `Meter` and one service per strategy. No
    `Registry`, `Evaluator`, `Selector` or inverter actor yet; `Ems` evaluates the live policy itself.
  - `Weather` is part of the skeleton: the household gates on forecasts and records the run visible at each step.
  - The RCEm table is a run parameter read as config; a synthetic run computes its proxy table before the run.
  - The remaining work is six stages, one spec and one conversation each (table below).

- 2026-11-15 (spec 010, stage 2): the Restate environment and Kafka into a Virtual Object.
  - Version policy (user decision): a new or bumped pin takes the newest release, with no minimum age, because
    security fixes arrive often; pins stay exact (uv.lock, image tag plus digest, action SHA). `exclude-newer`
    is removed. Pins older than the policy are refreshed in a separate change (risk H4).
  - Pins: Restate `1.8.1-hotfix.2`, the Kafka ingress integration `0.1.1` (newest build `20261109`),
    `restate-sdk` 1.5.2, hypercorn 0.18.0.
  - Kafka-fed handlers take raw bytes and count a bad record instead of raising. The ingress containers sit in a
    compose profile that only `make register` starts and `make down` removes; they read from the earliest offset.
  - The probe lives in `src/ems/actors/`; its pure log function stays in the real Kafka-fed handlers from stage
    3. The skew between topics is measured per household in data time (quarter-hours of `available_at`).
  - CI is GitHub Actions running `make ci` (this closes the OPEN CI platform); coverage per tier (total in the CI job summary)
    and README badges; the integration, e2e and fault tiers run on the author's machine.
  - The reference spike is tracked byte-identical under `reference/restate-ems-spike/`; the root copy moved to
    the gitignored `local/`. Its A, B and C pass unedited on the pinned server (`docs/thesis/spike-reproduction.md`).
  - Measured (`docs/thesis/kafka-ingress.md`): per-key order and exactly-once delivery hold through `kill -9` of
    each component; an unpaced backfill lets a household's streams drift up to 167 quarter-hours apart; with the
    handlers down a backlog moves into Restate, not Kafka. The ingress never exits while Restate is down (it
    reconnects every 500 ms), and `force: false` registration keeps old handlers.

- 2026-11-20 (spec 011, stage 3): the actor skeleton. Every decision with its alternatives is in
  `specs/011-actor-skeleton/spec.md` (Decisions) and ADRs 0018 and 0019.
  - Late and missing inputs (ADR 0018): allowed lateness, so a reading up to `2L` late re-fires its hour's row
    and a month is settled `2L` quarter-hours after it ends; the estimate is the value the stream used for the
    slot before; a quarter-hour without a visible price takes the statutory replacement (RES act art. 4b
    ust. 10: the same quarter-hour of the nearest earlier day, at most two days back, else 0; first decided as
    0, changed after the energy-domain review); a run of an unknown model is dropped like a missing run; the
    first reading of a meter slot wins.
  - Run parameters arrive as `configure` control messages before data flows (ADR 0019); an object never
    configured only counts records, which keeps unmanaged sites O(1).
  - Code structure: a pure `src/ems/assembler/` shared by the actors and the offline side; one file per actor
    with its state, pure transitions and short handlers through `ems.actors.shell`; sends by service name.
  - Serialisation: frozen dataclasses through one `TypeAdapter` serde; no set in any stored or sent type
    (Restate's journal check, RT0016), so `National.holidays` became a sorted tuple.
  - R7 reworded: messages carry `schema_version` and `t`, the simulated time; updates also `seq`. `Tariff`
    numbers its curves once per market and sends a snapshot on subscribe.
  - `quarter()` is `prices`, `decide`, `apply` and `grid_kwh`, so `Ems`, `Battery` and `Meter` run the
    reference's own code.
  - The e2e runs fix arrival order by starting the ingress containers one after another and use a test fault
    config with raised rates; the clean run covers 2026-10-31 for 30 h, so October closes inside it.
  - `Probe` and the state-cost objects are deleted; `make measure` keeps `skew` (now on configured households,
    prices included) and `backlog`; `make register` checks the three ingress target handlers.

- 2026-11-25 (spec 012, stage 4): clocks and systems experiments. Every decision with its alternatives is in
  `specs/012-clocks-systems-experiments/spec.md` (Decisions) and ADRs 0020–0022.
  - Live clock (ADR 0020): one grace `G` per run (default 120 s); a durable deadline chain per household, started
    on the price snapshot, releases every due step in one firing and stops at `end_step`; the step it expects is
    its generation; records behind the clock become visible from it. Live mode runs only in real time, so kill
    runs are in sim.
  - Strategy changes (ADR 0021): `Household.set_strategies` adds and removes from a UTC hour `t`; a change that
    cannot be exact is refused with its reason, never applied late; the offline twin replays the schedule.
  - Measurement (ADR 0022): a timing log side channel of the SDK service plus the runner's events and samples;
    a fresh stack per run with journal retention `0s` (`1d` in dev); results exported from state through SQL,
    per-step series from the offline fold once it equals the actors' state.
  - Restate memory pools set below the container limit (invoker 512 MiB, query engine 384 MiB, record cache
    128 MiB); the serde refuses NaN and infinity; stored state changes only additively within a run.
  - `make exp NAME=<id>` runs `experiments/configs/<id>.yaml`; the proxy RCEm table is built in the runner;
    `ems-gen replay --speed` paces history recordings. The runs of this stage are laptop validation runs; the
    thesis evidence comes later at growing scale.

- 2026-12-22 (docs only): scope of the evaluation and of the thesis.
  - The research questions above. Strategy set of RQ2: NoBattery, SelfConsumption, a price rule, MPC with a forecast,
    and the offline oracle as the upper bound. An ML strategy is optional. The bill is the primary metric;
    self-consumption and the number of cycles are secondary.
  - The dynamic (day-ahead) tariff comes back (it was dropped by spec 009) and is built before the strategies. G11
    and G12 stay as points of comparison: under G11, storing the surplus usually beats selling it, so strategies
    close to self-consumption are an expected result; under zone tariffs the charging time is a real choice.
  - The evaluation reports a curve up to saturation instead of a fixed fleet size, on one Linux machine without
    Docker Desktop; no comparison of machines or clusters (protocol in `11-experiments.md`). This closes the
    question of spec 012 on where the evaluation runs, in favour of spec 006's Compose.
  - The thesis is written in Polish and submitted in July 2027.
  - The focus of the design is the shadow-strategy mechanism: many strategies on one stream, each on its own virtual
    battery, added, removed and compared while the system runs, without touching the real battery. The thesis states
    what in it is specific to energy and when the pattern carries over (`docs/thesis/outline.md`). No generic framework
    is built: one domain is enough to show it.
  - RQ1 is set against classic stream processing (Flink, Spark) by a conceptual comparison in chapter 2, without a
    second implementation: its time would come from RQ3, which stays. The thesis may therefore conclude that the
    approach fits the problem and within which limits, not that it is faster or better.
  - Hosts: the author's old PC (i7-6700, 4 cores and 8 threads, 16 GB, Ubuntu) for stage 4b; one cloud VM with 16
    vCPUs, rented by the hour, for the final measurements, if the subscription's quota allows it. No cluster. Reasons
    in `11-experiments.md`.

- 2026-12-22 (docs only, while planning stage 4b): stages 5 and 6 come before 4b.
  - 4b measures how the system scales with strategies, so it waits for the real ones. The cost: every run until then
    keeps the connection fault of risk K16, and problems on Linux or with several processes show up late.
  - The decisions already taken for 4b and what was found are in its brief (`01-architecture.md`).
- 2026-12-22: Restate goes to 1.8.2 and `restate-sdk` to 1.6.0 now, not in stage 4b, so stages 4c to 6 are built on
  the version the evaluation will use. What changed for us is in `05-deploy-and-infra.md`. Every experiment recorded
  so far ran on 1.8.1-hotfix.2 and 1.5.2; its timings are not compared with runs on the new versions (11).

### Repo map (current and planned)

```
CLAUDE.md, .claude/          harness (rules, skills, agents, hooks)
specs/NNN-*/                 feature specs (spec.md, plan.md, tasks.md)
docs/context/                canonical docs (this folder); docs/adr/ decisions; docs/bootstrap/ frozen brief
src/ems/                     contracts/ (wire models), ingest/ (generators), domain/ (battery, tariffs,
                             settlement, actions, reference), tariffs/ (tariff config loader), assembler/
                             (ordering a household's streams), actors/, experiments/ (harness, run
                             parameters), strategies/, forecasting/, optimization/, sim/, settings.py
config/, mappings/, schemas/ generator and tariff config, live-source mappings, exported JSON Schemas
jobs/                        batch CLIs (no HTTP surface)
infra/                       docker-compose.yml (Kafka, Restate, Kafka ingress), Dockerfiles, spike/ctl.sh
reference/                   restate-ems-spike/ (the reference spike, byte-identical)
.github/workflows/           ci.yml (make ci; coverage total in the job summary)
helm/ems/                    umbrella chart (optional spec)
tests/                       unit/, property/, integration/, e2e/, fault/
templates/                   bootstrap templates; frontend/ reserved
```

## What to build: backlog (titles and order; numbers are assigned in order)

### Mandatory

| Order | Spec | Scope |
|---|---|---|
| 1 | **001 Data pipeline core** | Kafka 4.3 KRaft in `infra/docker-compose.yml`, idempotent topic ensure, wire contracts v1 (`src/ems/contracts`), producer, DLQ, tail/validate, synthetic weather/PV/base load/heat pump/prices for one EMS-managed household, backfill to Kafka |
| 2 | **002 Live data, record and replay** | Mapping engine; Open-Meteo, PSE RCE and day-ahead (csdac) adapters, ENTSO-E A44 behind a flag; record/replay; hybrid mode; calibration job |
| 3 | **003 Scale and faults** | Vectorised multi-location generation, unmanaged background sites with BESS, fault injection, stats, benchmark |
| 4 | **004 Other assets** | Wind, CHP, biogas, biomass, hydro, EV, farm and plant site types; 3-broker Kafka profile (removed by 006) |
| 5 | **005 Narrow generator assets** | Remove wind, CHP, biogas, biomass, hydro and the industrial and plant site types; trim and freeze contract v1 |
| 6 | **006 Simplify scope** | Remove the 3-broker profile (one broker everywhere); Helm and LLM strategy optional; results from Restate state |
| 7 | **007 Realistic generator data** | Forecast errors shared by consecutive runs with timing errors; two-timescale log noise and appliance impulses in base load, daily factor on the local day, WPuQ fit; hybrid truth deviates from live forecasts (L5) |
| 8 | **008 Historical backfill on real data** | Fetch once, build offline, replay: PSE RCE, archived ICON-D2/DMI runs (Single Runs API), satellite and ERA5 truth behind the spec 007 seam; per-model forecast availability; replay preflight and `--background`; forecast-error candidate. Window 2026-04-02 … 06-30 (spring, no winter) |
| 9 | **009 Domain core** | 2026 purchase tariffs (four DSOs, G11/G12/G12w) and zone calendar, hourly net-billing ledger and monthly bill with the deposit, RCE/RCEm by cohort, price signal, actions and `Policy` with NoBattery and SelfConsumption, offline reference bit-identical to an incremental stepper |

Stages (2026-11-14, extended 2026-12-22). Each gets the next free spec number when it starts and is planned in its own
conversation from its brief in `01-architecture.md`.

| Stage | Scope | Done when |
|---|---|---|
| 1 Ordering decision (docs only, no spec) | ADR 0017, `01-architecture.md`, updates to 00, 05, 06, 08, 09 | Done 2026-11-14 |
| 2 Restate environment and Kafka into a Virtual Object (spec 010; done 2026-11-15) | Restate 1.8.1-hotfix.2 and the Kafka ingress integration in compose (one container per target handler), `make register` and `make dev`, the e2e and fault tiers, a probe object fed from the four topics, spike experiments A–C (the spike sits untracked at `restate-ems-spike/`; the stage moves it to `reference/restate-ems-spike/`). Merges the former "Kafka ingestion" and "Dev environment" rows | The stack is healthy and registration is idempotent. The probe sees each key's records in partition order, with none lost or doubled after `kill -9` of the server, the SDK service or an ingress container. The skew between topics during a backfill is recorded for the thesis. Spike A and C show 0 mismatches and B 0 duplicates. V1–V4 and V7–V11 of 01 are resolved with value, source and date |
| 3 Actor skeleton (spec 011; done 2026-11-21) | The pure assembler (watermarks, join, dedup, late rule) with property tests, one mapping from events to `QuarterIn` shared with the offline reference, the actors of 01 with NoBattery and SelfConsumption | 10 households × 1 day through Kafka give strategy and `Meter` state equal to the offline side with `==`, also with the topics arriving in different orders, with `--faults` at the default `L`, and with `--faults` at an `L` below the generator's `late_max` (the run that produces corrections and drops). The parity check holds. Unmanaged sites keep O(1) state |
| 4 Clocks and systems experiments (spec 012; done 2026-11-25) | The live wall-clock deadline timer; adding and removing a strategy from a data time `t`; `kill -9` runs; scaling households × strategies at paced speeds; the export CLI and run manifest | Results stay identical under failures. Recovery latency by phase, sustained speed, events per second and decision latency are reported (P16), here from laptop validation runs |
| 4a Real-data window (no spec: existing command; done 2026-12-22) | Fetch the raw data of 2026-04-02 … 12-04 once; numbers in `13-subsystem-ingest.md` | `manifest.json` says `complete: true` and the build succeeds; the window runs past November by more than `2L`, so November can close (risk A8) |
| 4c Dynamic tariff | Day-ahead prices (`csdac-pln`) in history recordings, one more tariff kind, history published by the runner | The reference and the actors settle a household on the dynamic tariff over the real-data window with `==` |
| 4d Twelve-month window (a target, not a condition for stage 7) | The 2027 tariffs of the four DSOs and a check of the 2027 settlement rules (a small spec: other years fail fast, risk D9); then one fetch of 2026-04-02 … 2027-04-01 | The recording is complete and built, and a reference run closes every month through March 2027. If it does not work out, the final results use `apr-nov-2026` |
| 5 Strategies and forecasts | The battery wear model, a price rule, the Evaluator (online comparison of the shadow strategies), forecasts with a persistence baseline, MPC, the offline oracle | Per-strategy results against the reference (RQ2) |
| 6 Adaptive Selector | Selector against the best fixed strategy (RQ3) | RQ3 results |
| 4b Systems evaluation, preparation (after stage 6, decided 2026-12-22) | Hypercorn's connection settings (K16), configurable fault rates (H6), several SDK processes, a Linux host, the strategy axis up to 8, what one more shadow strategy costs the live one, slow and failing shadow strategies, a report command with tables and figures | The live run with faults is repeated in daylight with estimates and late readings in it; the limiting component is named from measurements |
| 7 Final measurements | The evaluation protocol of `11-experiments.md`, at least 5 repetitions per configuration | RQ1–RQ3 answered from recorded results |

### Next steps (2026-12-22)

In this order; the writing track runs beside the build track.

Build:
1. **4a, done 2026-12-22.** `data/recordings/apr-nov-2026` is complete and built (`13-subsystem-ingest.md`). One
   continuous window, because `history build` cannot join two recordings and the deposit runs across months.
   `spring-2026` stays as it is. The day-ahead prices are added by 4c: PSE still serves them back to April (probed
   2026-12-22).
2. **4c, next**, before any strategy is tuned, because the tariff decides which strategies differ.
3. **Decide the battery wear model** (OPEN in `12-domain-model.md`): it enters the MPC objective.
4. **5**, in the order price rule, Evaluator, persistence forecast, oracle, MPC. Then **6**.
5. **4b**, once the strategies exist (decided 2026-12-22). It must finish before the code freeze. Then **7**.
6. **4d, in April 2027**, before the code freeze: `make history NAME=apr-mar-2027 START=2026-04-02 END=2027-04-02`,
   possible from 2027-04-08 (ERA5 lag). It needs about 5,950 weighted Open-Meteo calls (limit 9,000 per fetch). It
   gives the final conclusions a full winter and every season. Strategies are built and tuned on `apr-nov-2026`; the
   months after it then also serve as data no strategy was tuned on. A window cannot start before 2026-04-02, where
   the archive of forecast runs begins. The risk is that archive (L1): if Open-Meteo announces its end, fetch the
   longest window possible at once.

Targets, counted back from the submission in July 2027 (a plan, not an estimate; the faculty's own dates for
submission and the plagiarism check: VERIFY with the dean's office):

| By the end of | Build | Writing |
|---|---|---|
| January | 4a, 4c, wear model | chapter 2 |
| February | price rule, Evaluator, forecast | chapter 4 |
| March | oracle, MPC, 6 | chapter 3 |
| April | 4b, 4d; then the code is frozen | chapter 6 sketch, chapter 5 |
| May | 7 | chapter 7 |
| June | fixes and reruns only | chapters 1 and 8, revision |

Writing (`docs/thesis/outline.md`): chapter 2 first, then 4, then 3; sketch chapter 6 before stage 7.

### Optional

Started only when every mandatory piece above is implemented, tested, validated and evaluated (spec 006).

| Spec | Scope |
|---|---|
| Helm deployment | Umbrella chart on kind (multi-node Restate); one Kafka broker |
| ML strategy | A learned strategy beside the closed set of RQ2 |
| Experiment console | A small API and UI over `make exp`: pick a config and a date window, start a run, view and export its figures (SVG). The figures themselves come from the report command of stage 4b, so the thesis does not depend on the console |
| Dashboards | One household's view; an administrator's view of many locations. `frontend/` stays reserved until one of these starts |
| LLM-based strategy | CLM-8B (needs a GPU), compared against the mandatory strategies |
| Restate elasticity experiment | Add a Restate node during a run, then remove one: report the pause by phase for the partitions that move, and check that state still equals the offline twin. The counterpart of the state-migration experiments of Styx (§9.5, `README.md` references); Restate moves whole partitions and never re-keys (Restate facts in `01-architecture.md`). Only if the evaluation runs on a multi-node Restate anyway (OPEN below); the cluster is provisioned for its largest size, with snapshotting on |

## Prerequisites

- None for spec 001.

## Open questions

- OPEN (brief §13): the battery wear model (before the MPC, stage 5).
- OPEN: 1 against 3 Restate nodes at the same load, only if stage 4b shows that Restate is the limit. A multi-node
  Restate fixes its partition count when it is provisioned (Restate facts in `01-architecture.md`).
- OPEN only for the optional specs: GPU availability (LLM strategy); single-node Kafka on Kubernetes (Strimzi vs
  Redpanda) and Restate Operator vs plain Deployments (Helm).
