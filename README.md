# sia-api-ingestion

Azure Databricks ingestion pipeline for two DTN APIs:

- **SRA** — Storm Risk Analytics (`https://sra.dtn.com/v1`): region/FIPS-keyed hourly forecasts of customers-out and risk-index, refreshed 4×/day. No historical access.
- **SIA** — Storm Impact Analytics (`https://sia.dtn.com/v1`): event-driven (weather events, hourly predictions, similar storms, service-area + event GeoJSON).

Packaged as a **Databricks Asset Bundle (DAB)** with Python wheel job tasks. Lands data into a Unity Catalog medallion (`bronze` → `silver` → `gold`).

## Layout

```
conf/                    YAML config (synced into the workspace by DAB)
  base.yaml              UC, secrets, http, auth defaults
  sra.yaml               SRA endpoints, cadence, region scope
  sia.yaml               SIA endpoints, cadence, lifecycle
  targets/{dev,staging,prod}.yaml   per-env overlays

resources/               DAB resources
  jobs/{sra,sia}_job.yml
  schemas/medallion.yml

src/sia_ingestion/       wheel package
  config/                pydantic v2 models + YAML deep-merge loader
  secrets/               SecretProvider Protocol + impls
  auth/                  OAuth client_credentials TokenManager
  http/                  BaseClient (httpx + tenacity)
  clients/               SraClient, SiaClient
  bronze/                Delta schema + MERGE-dedup writer
  silver/                Per-entity typed Delta tables (incl. SIA lifecycle)
  gold/                  Curated roll-ups
  pipelines/             Orchestration of bronze landings
  entrypoints/           CLI shims invoked by Databricks job tasks

tests/                   unit + integration + recorded fixtures
```

## Quickstart

Tasks are run through [`poethepoet`](https://poethepoet.natn.io/) (installed with the dev extras). `poe` lives in the project venv after `pip install -e ".[dev]"`.

```bash
pip install -e ".[dev]"   # one-time setup
poe test                  # full unit suite
poe lint                  # ruff check
poe format                # ruff format + safe fixes
poe typecheck             # mypy on typed modules
poe validate              # databricks bundle validate -t dev
poe deploy:dev            # databricks bundle deploy -t dev
poe run:sra:dev           # trigger SRA job in dev
poe run:sia:dev           # trigger SIA job in dev
poe clean                 # remove build / cache / Spark scratch
```

Run `poe` with no arguments to see the full task list with help text.

## Secrets

The pipeline ships with `provider: task_params` (env vars / argv flags). Swap to `provider: databricks` (Key Vault-backed scope) by editing `conf/targets/<env>.yaml` — no code changes required. See `src/sia_ingestion/secrets/`.

## Notable Plan Decisions

See `/home/hagerty7/.claude/plans/delegated-stargazing-waffle.md` for the full implementation plan.
