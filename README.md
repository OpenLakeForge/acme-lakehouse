# ACME Lakehouse

A customer-style [OpenLakeForge](https://github.com/OpenLakeForge/openlakeforge)
project. ACME is a fictitious company. The project loads two public external
sources incrementally, from Bronze through Silver to Gold, the way a team would
build its own lakehouse on a published OpenLakeForge release
([#110](https://github.com/OpenLakeForge/openlakeforge/issues/110)).

The platform's own CSV reference project stays in the platform repository as
its conformance fixture. This repository holds the realistic workloads.

## What it loads

| Source | Resource | Load mode | Cursor | Key | Silver | Gold facts and dimensions |
| --- | --- | --- | --- | --- | --- | --- |
| Open Food Facts API | `products` | incremental | `last_modified_t` | `code` | `food.products`, merged | `fct_product_nutrition`, `dim_food_product` (incremental) |
| Open Food Facts API | `nutrition_grades` | full | | | `food.nutrition_grades`, overwritten | `dim_nutriscore_grade` (table) |
| RNAcentral PostgreSQL | `sequences` | incremental | `id` | `urs` | `rna.sequences`, merged | `fct_sequences` (incremental) |
| RNAcentral PostgreSQL | `expert_databases` | full | | | `rna.expert_databases`, overwritten | `dim_expert_database` (table) |

`dim_nutriscore_grade` and `dim_nova_group` also read the grades and groups
of `food.products`, so every value a fact carries has its dimension row. Each
model that stays a full rebuild says why in its SQL.

## Gold: facts and dimensions, then marts

Each domain has a `*_core` product that owns its conformed facts and
dimensions, all `access: public`, every model and column described and typed,
keys tested (`unique` and `not_null`, plus `relationships` from each fact key
to its dimension). The other products are marts built on them through
`ref()`; they read no Silver of their own.

| Product | Role | Models |
| --- | --- | --- |
| `food_core` | facts and dimensions | `fct_product_nutrition` (one row per product), `dim_food_product`, `dim_nutriscore_grade`, `dim_nova_group` |
| `food_quality` | marts on `food_core` | `mart_product_scores`, `mart_nutriscore_distribution`, `mart_nova_group_distribution` |
| `rna_core` | facts and dimensions | `fct_sequences` (one row per sequence), `dim_expert_database` |
| `rna_catalog` | marts on `rna_core` | `mart_sequence_index` (incremental), `mart_database_coverage` |

A mart's job reads the core models without rebuilding them, and its dbt step
fails if the core product has never built them on that stage or is still
running, so run the core product first. `pipelines/products.py` schedules each
`*_core` product an hour before its marts, daily in PROD, and every schedule
runs on deploy unless someone has set its status in the Dagster UI; DEV has no
schedules. See [Schedules and SLAs](#schedules-and-slas).
`olf check contracts` lists these dependencies as `product_dependencies`.

## Business metadata

| Path | Declares |
| --- | --- |
| `lakehouse_code/governance.yml` | Owners, experts, reviewers, type, tier, lifecycle, classification, terms of use, profiling and glossary terms per domain and product |
| `lakehouse_code/glossaries/food.yml`, `rna.yml` | The business terms, linked from `governance.yml` and from fact and dimension columns (`meta.openlakeforge.glossaryTerms` in `schema.yml`) |
| `lakehouse_code/semantic/food_core/food.ossie.yaml`, `semantic/rna_core/rna.ossie.yaml` | Apache Ossie 0.1.1 models: the core datasets, their keys and relationships, and the metrics with their AI context |
| `lakehouse_code/local-demo-teams.yml` | Example users and teams a local Full stack creates, so the owners above resolve in OpenMetadata |

The Ossie metrics are metadata: `olf check contracts` checks every field,
key and relationship against the dbt `schema.yml`, and a Full stack publishes
them to OpenMetadata; nothing compiles or runs them. The profile is Slim, so
the deployed stack has no OpenMetadata; switch `preset` to `full` to publish
the glossaries, metrics, owners and tags. The fields and rules are in the
platform's [semantic models](https://github.com/OpenLakeForge/openlakeforge/blob/main/docs/reference/semantic-models.md)
and [descriptors](https://github.com/OpenLakeForge/openlakeforge/blob/main/docs/reference/descriptors.md#glossary)
references.

- **Open Food Facts.** The search API cannot filter on modification time, but
  it can sort on it. The connector reads one country's products newest first
  and stops at the cursor. If its page budget runs out first, the run fails
  and the cursor does not move, so no product is skipped. On its first run,
  with no cursor yet, it backfills the newest products
  the page budget allows, so a quiet source still loads.
- **RNAcentral.** The connector reads `rna` in `id` order, at most
  `max_rows_per_run` rows a run, so the first runs backfill the table one slice
  at a time. A killed run is retried from the last loaded id.

How each layer's mode is declared, what a full refresh rebuilds, and the known
limits are documented once, in the platform's
[load modes reference](https://github.com/OpenLakeForge/openlakeforge/blob/main/docs/reference/descriptors.md#load-modes).

## Schedules and SLAs

Each product's PROD schedule is declared in `pipelines/products.py` and runs
on deploy (`enabled_in_prod=True`). That flag sets the schedule's default
status only: a status set in the Dagster UI wins, and a deploy keeps it, until
Dagster's "reset to default schedule status" action clears it. On a stage
where someone stopped or started a schedule by hand, reset each schedule after
the deploy. Each product's `sla` in `governance.yml`
promises what that schedule delivers, and its `availability.schedule` is the
same cron, so change the two together.

| Product | PROD schedule (UTC) | `sla.freshness` | `availability.gracePeriod` |
| --- | --- | --- | --- |
| `food_core` | `0 2 * * *` | `maximumAge: PT26H` | `PT2H` |
| `food_quality` | `0 3 * * *` | `maximumAge: PT27H`, `readyBy: "06:00"` UTC | `PT2H` |
| `rna_core` | `30 2 * * *` | `maximumAge: PT26H` | `PT2H` |
| `rna_catalog` | `30 3 * * *` | `maximumAge: PT27H`, `readyBy: "06:00"` UTC | `PT2H` |

These are example values, not commitments: both sources are public services
outside ACME's control. Each mart reads its core product's models, so its data
is as old as the core run, and its `maximumAge` allows the hour between them;
`olf check contracts` warns when a consumer promises a shorter age than a
product it reads. No product declares a `minimumQualityScore` until real runs
show what score the sources give.

The platform API judges each SLA at `GET /api/v1/stages/prod/sla` while its
schedule runs; a stopped schedule reads `not_applicable`. DEV has no
schedules, and its products, run by hand, are still held to the declared
bounds, so a DEV SLA reads `breached` or `unknown` unless it is run daily. A Full
stack also publishes the SLAs to the OpenMetadata data products. A breach
opens no alert: that needs an `alerts.yml` with an `sla` condition and a
receiver in `openlakeforge.yaml`
([alerts guide](https://github.com/OpenLakeForge/openlakeforge/blob/v0.7.5-beta.2/docs/guides/operations/alerts.md)).
Every scheduled run calls its public source once a day: Open Food Facts within
its page budget, RNAcentral within `max_rows_per_run`. Set
`enabled_in_prod=False` on a product to ship its schedule stopped; a schedule
started in the Dagster UI keeps running until it is reset to its default.

## Layout

| Path | Contains |
| --- | --- |
| `openlakeforge.yaml` | Deployment Profile: local provider, Slim preset, DEV and PROD stages |
| `lakehouse_code/governance.yml` | Domains, the products they own and their business metadata |
| `lakehouse_code/glossaries/` | Business glossaries, one file each |
| `lakehouse_code/semantic/<product>/` | Apache Ossie semantic models of a product's Gold facts and dimensions |
| `lakehouse_code/bronze/<source>/` | `source.yaml` (load modes, runtime keys) and the dlt connector |
| `lakehouse_code/silver/floe.yml`, `lakehouse_code/silver/sources.yml` | The Floe project and the Bronze sources it reads |
| `lakehouse_code/silver/<domain>/domain.yml` | The domain's Floe defaults; `entities: "contracts/*.yml"` loads its contracts |
| `lakehouse_code/silver/<domain>/contracts/` | One Floe contract per entity: `incremental_mode: file` with `merge_scd1`, or `overwrite` |
| `lakehouse_code/gold/` | The Gold dbt project: shared `dbt_project.yml`, `packages.yml` and `macros/` |
| `lakehouse_code/gold/models/_sources/<domain>.yml` | Each domain's Silver tables, as a dbt source named after the domain |
| `lakehouse_code/gold/models/<product>/` | A product's models, in schema `<product>_gold`, with incremental `merge` models; see [Gold](#gold-facts-and-dimensions-then-marts) |
| `lakehouse_code/dashboards/superset/<dashboard>/` | Superset report bundle |
| `lakehouse_code/pipelines/` | The Dagster code location (`definitions.py`) and per-product overrides (`products.py`); one job per product in `governance.yml` |
| `tests/` | Offline extractor tests against a controlled HTTP server and a temporary database |

## Stage bindings

Endpoints and credentials are not part of the code: each stage binds them in
its own namespace, and the same revision runs in DEV and PROD unchanged. DEV
reads the Open Food Facts staging server, PROD the production one.

`olf` writes each stage's bindings from the keys `runtime` declares in each
`source.yaml`, and refuses an unknown or missing key. For DEV:

```bash
uv run olf infra source bind open_food_facts --stage dev -f openlakeforge.yaml \
  --set base_url=https://world.openfoodfacts.net \
  --set user_agent="acme-lakehouse/0.1 (+https://github.com/OpenLakeForge/acme-lakehouse)" \
  --set country=belgium
```

For PROD:

```bash
uv run olf infra source bind open_food_facts --stage prod -f openlakeforge.yaml \
  --set base_url=https://world.openfoodfacts.org \
  --set user_agent="acme-lakehouse/0.1 (+https://github.com/OpenLakeForge/acme-lakehouse)" \
  --set country=belgium
```

RNAcentral publishes one read-only identity for its public database
(<https://rnacentral.org/help/public-database>). It still goes through a Secret
per stage, like any credential, so it is read from the environment, never
passed on the command line. Export `RNACENTRAL_USERNAME` and
`RNACENTRAL_PASSWORD` with the values from that page, then bind each stage:

```bash
for stage in dev prod; do
  uv run olf infra source bind rnacentral --stage "$stage" -f openlakeforge.yaml \
    --set host=hh-pgsql-public.ebi.ac.uk --set port=5432 --set database=pfmegrnargs \
    --secret-from-env username=RNACENTRAL_USERNAME \
    --secret-from-env password=RNACENTRAL_PASSWORD
done
```

Check what each stage has bound. The output names keys only, never values,
and the command exits 1 while a key is missing:

```bash
uv run olf infra source bindings --stage dev -f openlakeforge.yaml
uv run olf infra source bindings --stage prod -f openlakeforge.yaml
```

Activation refuses a revision in a stage that has not bound every key
`source.yaml` lists.

## Run

```bash
uv run olf product run food_core --stage dev
uv run olf product run food_quality --stage dev
```

`food_core` loads Bronze and Silver and builds the facts and dimensions, and
its runs are incremental. `food_quality` only builds its marts on them, each a
full rebuild, so it needs no refresh of its own. To rebuild Silver from every
Bronze file and the core models for one run, then the marts:

```bash
uv run olf product run food_core --stage dev --full-refresh bronze
uv run olf product run food_quality --stage dev
```

## Develop

```bash
uv sync
```

```bash
uv run pytest
```

```bash
uv run olf project validate --project .
```

```bash
uv run olf check contracts --repo-root . --strict
```

```bash
uv run olf check dbt --repo-root .
```

```bash
uv run olf check project-code --repo-root .
```

The tests run each connector through the platform's own Bronze loader
(`openlakeforge_runtime.bronze_dlt`, from the pinned `openlakeforge-runtime`
package) against
controlled servers. They need no network. They cover the first load, a run
with no change, changed rows, a killed run, the page budget,
and DEV/PROD isolation.

`openlakeforge`, `openlakeforge-core`, `openlakeforge-lakehouse-services` and
`openlakeforge-runtime` are pinned to OpenLakeForge v0.7.5-beta.2 from PyPI
(`==0.7.5b2` in `pyproject.toml`). Move the four pins together. After moving
them, run `uv run olf project migrate` to bring the descriptors to the
formats that release reads, and apply the layout moves the release's
[CHANGELOG](https://github.com/OpenLakeForge/openlakeforge/blob/main/CHANGELOG.md)
lists under Migration; `olf check` names any file still in the old place.

Python packages the project code needs beyond the platform's own go in
`lakehouse_code/requirements.txt`. The project-code image installs them held to
the platform's pins, and `olf check project-code` fails on a conflict.

## Data terms

This repository contains code only, no extracted data.

- Open Food Facts data is under the Open Database License (ODbL). A lakehouse
  built from it is a derived database: publishing it requires attribution and
  the same licence.
- RNAcentral's public database is a shared service. `max_rows_per_run` bounds
  each extraction, so read its terms before raising it.

## Not yet verified

- A live run on the local kind stack: Dagster and dbt incremental runs
  against the real services. The Open Food Facts extraction and the Floe
  `merge_scd1` runs, catch-up, no-change, incremental and full refresh, were
  checked once against Polaris and SeaweedFS outside kind, with Floe 0.8.6.
- Scan statistics showing that an incremental Gold run reads only new Silver
  data ([#344](https://github.com/OpenLakeForge/openlakeforge/issues/344)).
