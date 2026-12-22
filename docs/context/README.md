# Canonical project docs (`docs/context/`)

These files are the current consensus for the EMS thesis project. Claude Code reaches them through the
`ems-context` skill; people can start here.

Each doc describes its piece in four parts: **Current consensus** (decided or verified, with sources),
**What to build** (deliverables and the backlog spec that owns them), **Prerequisites**, and **Open
questions**. `OPEN` marks an undecided choice, `VERIFY` a fact that still has to be checked against an
official source. Each version records the date it was checked. New and bumped pins take the newest release
(decided 2026-11-15, spec 010; until then they had to be at least two weeks old).

| File | Covers |
|---|---|
| [00-overview.md](00-overview.md) | Purpose, scope, status of every piece, repo map, backlog, decisions so far |
| [01-architecture.md](01-architecture.md) | Actors, keys, single-writer ownership, message diagram, time and ordering model, stage briefs |
| [02-subsystem-actors.md](02-subsystem-actors.md) | Restate runtime and SDK service, registration, Kafka ingress, rules R1–R7; actor handlers from stage 3 |
| [03-subsystem-strategies-and-evaluation.md](03-subsystem-strategies-and-evaluation.md) *(planned)* | Policy contract, shadow vs live, Evaluator, Selector |
| [04-subsystem-forecasting-and-optimization.md](04-subsystem-forecasting-and-optimization.md) *(planned)* | Forecasters, MILP/MPC, oracle, data sources |
| [05-deploy-and-infra.md](05-deploy-and-infra.md) | uv project and tooling, Makefile, pre-commit, Compose, kind, Helm, CI, pinned versions |
| [06-data-flows.md](06-data-flows.md) | Emission schedule, generator clock modes, record and replay, faults, time and ordering of the actors' inputs |
| [07-design-principles.md](07-design-principles.md) | The 16 invariants |
| [08-contracts.md](08-contracts.md) | Message envelope and schemas, Kafka topics, result schemas, versioning rules |
| [09-risks-and-tech-debt.md](09-risks-and-tech-debt.md) | Known issues and risks with fix hints |
| [10-planning-guide.md](10-planning-guide.md) | How to plan a change: `ems-plan-change`, the loop, checklists |
| [11-experiments.md](11-experiments.md) | Experiment protocol, metrics, statistics, reference-spike results |
| [12-domain-model.md](12-domain-model.md) | Time base, units, battery model, settlement and net-billing, actions, glossary |
| [13-subsystem-ingest.md](13-subsystem-ingest.md) | Data generators: site catalog, synthetic models, schedule, `ems-gen` |

Elsewhere: decision records in [../adr/](../adr/README.md); the frozen seed brief in
[../bootstrap/PROJECT_CONTEXT.md](../bootstrap/PROJECT_CONTEXT.md), read only to trace where something came
from; thesis notes and the chapter plan (`outline.md`, in Polish) in `../thesis/`.

## Which source wins

`CLAUDE.md` and [07-design-principles.md](07-design-principles.md) → the other files here → skills and
rules in `.claude/` → the bootstrap brief → auto memory. Accepted ADRs explain
decisions, and these docs must agree with them. Real contradictions are raised, not silently resolved.

## Keeping the docs current

- A behaviour change updates the affected doc in the same change; a decision change adds an ADR.
- Adding, renaming or removing a file here also updates this index and the table in
  `.claude/skills/ems-context/SKILL.md`.
- `12-domain-model.md` was added at bootstrap: the brief's split (00–11) had no home for the domain model.

## References

- Restate: <https://docs.restate.dev> (server on Kubernetes: <https://docs.restate.dev/server/deploy/kubernetes>,
  services on Kubernetes: <https://docs.restate.dev/services/deploy/kubernetes>, operator:
  <https://github.com/restatedev/restate-operator>, licence: <https://github.com/restatedev/restate/blob/main/LICENSE>)
- Claude Code: <https://code.claude.com/docs/en/claude-directory> and the memory, skills, sub-agents, hooks,
  settings and permissions pages
- uv: <https://docs.astral.sh/uv/>; ruff: <https://docs.astral.sh/ruff/>; ty: <https://github.com/astral-sh/ty>;
  ruff pre-commit: <https://github.com/astral-sh/ruff-pre-commit>
- Helm: <https://helm.sh/docs/>; kind: <https://kind.sigs.k8s.io/>; Apache Kafka: <https://kafka.apache.org/documentation/>
- FLIP-569 (StateFun sunset): <https://cwiki.apache.org/confluence/display/FLINK/FLIP-569:+Sunset+the+Stateful+Functions+(StateFun)+Sub-project>
- Dapr actors: <https://docs.dapr.io/developing-applications/building-blocks/actors/>
- Stream processing, behind the time and ordering model of `01-architecture.md` (ADRs 0017 and 0018):
  - Akidau T. et al., "The Dataflow Model: A Practical Approach to Balancing Correctness, Latency, and Cost in
    Massive-Scale, Unbounded, Out-of-Order Data Processing", PVLDB 8(12), 2015, pp. 1792–1803,
    <https://doi.org/10.14778/2824032.2824076>. It covers event time versus processing time, windows,
    watermarks, triggers and accumulation.
  - Akidau T., Chernyak S., Lax R., *Streaming Systems: The What, Where, When, and How of Large-Scale Data
    Processing*, O'Reilly, 2018, ISBN 978-1-491-98387-4. Ch. 2 covers allowed lateness and how its horizon is
    measured (the `2L` horizon); ch. 3 covers watermarks.
  - Apache Flink, windows and allowed lateness:
    <https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/>
- Fault tolerance and state migration in stateful dataflows, behind risk A4's fix hint, the stage 5 determinism
  question (`01-architecture.md`) and the optional elasticity experiment (`00-overview.md`):
  - Psarakis K., Christodoulou G., Siachamis G., Fragkoulis M., Katsifodimos A., "State Migration in Styx:
    Towards Serverless Transactional Functions", The VLDB Journal 35(4), article 31, 2026,
    <https://doi.org/10.1007/s00778-026-00971-x> (open access, CC BY 4.0). §7 covers recovery from snapshots by
    deterministic replay of a Kafka input, exactly-once output, and logging non-deterministic inputs (§7.5);
    §8 and §9.5 compare stop-and-restart with online state migration.
- Forecasting: Chronos-2 <https://arxiv.org/abs/2510.15821>; Tan et al. (NeurIPS 2024) <https://arxiv.org/abs/2406.16964>;
  epftoolbox <https://github.com/jeslago/epftoolbox>; pvlib <https://pvlib-python.readthedocs.io>
- Data: ENTSO-E Transparency Platform <https://transparency.entsoe.eu>; Open-Meteo <https://open-meteo.com>;
  PSE market data API <https://api.raporty.pse.pl>; CityLearn <https://github.com/intelligent-environments-lab/CityLearn>
- Polish law: consolidated RES act (ustawa o OZE), Dz.U. 2026 poz. 68 <https://api.sejm.gov.pl/eli/acts/DU/2026/68/text.pdf>
