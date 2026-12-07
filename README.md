# dbt-snowflake-pipeline

ELT pipeline for job-posting analytics: Python scripts load a public dataset of data-role job postings into Snowflake, a dbt project models it into a tested star schema with SCD2 history, and GitHub Actions runs the build in CI.

**Stack:** Snowflake · dbt v2 (Fusion engine) + dbt_utils 1.4.1 · Python 3.11 + uv · GitHub Actions

## How it works

1. **Extract** — `scripts/download_data.py` downloads 13 parquet files (~85 MB) into `data/raw/`: postings from *Data Engineer*, *Data Analyst* and *Data Scientist* searches, one file per month from Jul 2025 to Jun 2026, plus the skills extracted from them. The dataset comes from Luke Barousse's [dbt Analytics Engineering course](https://github.com/lukebarousse/dbt_Analytics_Engineering_Course).
2. **Load** — `scripts/load_raw_to_snowflake.py` recreates `JOBPOSTINGS.RAW.RAW_JOB_POSTINGS` (843,097 rows, one per posting per scrape) and `RAW_JOB_SKILLS` (3,304,574 rows, one per job–skill pair), then checks both row counts.
3. **Transform** — the dbt project in `analytics/` builds staging and intermediate views, mart tables, a seed and a snapshot, and runs 28 data tests and 1 unit test.

## Repository layout

```text
.
├── scripts/
│   ├── download_data.py             # dataset → data/raw/ (gitignored)
│   └── load_raw_to_snowflake.py     # data/raw/ → JOBPOSTINGS.RAW
├── analytics/                       # dbt project — run dbt from here
│   ├── models/
│   │   ├── sources.yml              # JOBPOSTINGS.RAW tables
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── snapshots/                   # job_postings_snapshot (SCD2)
│   ├── seeds/                       # skill_categories.csv
│   ├── macros/                      # parse_salary, slugify, generate_schema_name
│   ├── tests/                       # singular test + custom generic test
│   ├── analyses/                    # ad-hoc SQL, compiled but never materialized
│   ├── ci/profiles.yml              # CI connection profile (env vars)
│   └── profiles.yml                 # local connection profile — gitignored, you create it
├── .github/workflows/dbt_build.yml  # CI
├── src/dbt_snowflake_pipeline/      # empty package stub
└── pyproject.toml, uv.lock          # Python dependencies
```

## Data model

Groups are Snowflake schemas in `JOBPOSTINGS`. `stg_job_postings_current` is ephemeral, so it exists only as a CTE inside the snapshot.

```mermaid
flowchart LR
  subgraph RAW
    rjp[(raw_job_postings)]
    rjs[(raw_job_skills)]
  end
  subgraph seeds
    sc[/skill_categories/]
  end
  subgraph staging
    sjp[stg_job_postings]
    sjc["stg_job_postings_current (ephemeral)"]
    sjs[stg_job_skill]
  end
  subgraph intermediate
    iso[int_skill_observations]
  end
  subgraph marts
    fct[fct_job_postings]
    dc[dim_company]
    ds[dim_skill]
    bjs[bridge_job_skills]
    jpm[jobs_per_month]
    ms[monthly_summary]
    tl[top_locations]
  end
  subgraph snapshots
    snap[job_postings_snapshot]
  end

  rjp --> sjp
  rjs --> sjs
  sjp --> sjc --> snap
  sjp --> fct
  fct --> dc
  fct --> bjs
  sjs --> bjs
  sjs --> iso --> ds
  sc --> ds
  sjp --> jpm --> ms
  sjp --> ms
  sjp --> tl
```

| Model | Materialization | Grain / contents |
|---|---|---|
| `stg_job_postings` | view | One row per posting per scrape day. Drops scraper error rows and rows without `job_id`; adds benefit flags and parsed salary columns |
| `stg_job_postings_current` | ephemeral | Each job's latest scrape on or before `as_of`; the snapshot's input |
| `stg_job_skill` | view | One row per job–skill keyword pair |
| `int_skill_observations` | view | One row per skill: number of distinct postings mentioning it |
| `fct_job_postings` | incremental, merge on `job_id` | One row per job; latest scrape wins |
| `dim_company` | table | One row per company: job count, average USD yearly salary |
| `dim_skill` | table | One row per skill in the seed taxonomy (1,422), with posting counts |
| `bridge_job_skills` | table | Job–skill pairs, limited to jobs in `fct_job_postings` |
| `jobs_per_month` | table | Postings per month and role |
| `monthly_summary` | table | Postings per month, with remote count and share |
| `top_locations` | table | Top 10 locations by postings |
| `job_postings_snapshot` | snapshot, `check` strategy | SCD2 history of each job's content |
| `skill_categories` | seed | Skill taxonomy: display name, category, subcategory |

Key logic:

- **Cleaning** — `stg_job_postings` trims `company_name`, strips the scraper's `via ` prefix into `source_platform`, and renames `search_time` to `searched_at`.
- **Benefit flags** — `has_no_degree_mentioned`, `has_health_insurance`, `has_dental_insurance` and `has_paid_time_off` come from a Jinja loop over the JSON array in `job_extensions_raw`; the `slugify` macro builds the column names.
- **Salaries** — the `parse_salary` macro takes the number before the en dash in `job_salary` as `salary_min` and the one after it as `salary_max` (commas stripped, `K`/`M` expanded; a single value fills both). `salary_avg` is the midpoint, `salary_period` (year, month, week, day, hour) is read from the end of the text, and `salary_currency` is the text before the first digit (`£`, `€`, `₹`, …) or `USD` when there is none. Amounts are not converted, so compare like with like — e.g. `salary_currency = 'USD' AND salary_period = 'year'`, as `dim_company` does.
- **Incremental fact** — incremental runs of `fct_job_postings` read only rows with a `search_date` later than the table's current maximum, then merge on `job_id`.
- **Snapshot** — a new version is recorded when any tracked content column changes (title, company, location, schedule, remote flag, salary fields, benefit flags); `searched_at` is the `updated_at` timestamp.
- **Docs** — model and column descriptions are persisted to Snowflake as comments (`persist_docs`).

## Setup

### Prerequisites

- Python 3.11+ and [uv](https://docs.astral.sh/uv/)
- A Snowflake database named `JOBPOSTINGS` (hard-coded in `models/sources.yml`), a warehouse, and a user whose role can create schemas in that database

Run the commands below from the repo root unless stated otherwise.

### 1. Install dependencies

```bash
uv sync
```

This installs dbt v2 — the Fusion engine, published on PyPI as `dbt`, with the Snowflake adapter built in — plus the Snowflake connector, pandas and pyarrow used by the loader.

### 2. Create a key pair

The project authenticates with an encrypted key pair. The loader always passes a passphrase, so an unencrypted key won't work.

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 des3 -inform PEM -out analytics/rsa_key.p8   # prompts for a passphrase
openssl rsa -in analytics/rsa_key.p8 -pubout -out analytics/rsa_key.pub
```

Assign the public key to your Snowflake user, pasting the key body without the `BEGIN`/`END` lines:

```sql
ALTER USER <user> SET RSA_PUBLIC_KEY = '<contents of rsa_key.pub>';
```

Both key files are gitignored.

### 3. Create `analytics/profiles.yml`

```yaml
analytics:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: <account_identifier>
      user: <USER>
      role: <ROLE>
      warehouse: <WAREHOUSE>
      database: JOBPOSTINGS
      schema: DEV
      threads: 4
      private_key_path: /absolute/path/to/analytics/rsa_key.p8
      private_key_passphrase: <passphrase>
```

The loader reads the `dev` target from this file with a plain YAML parser, so use literal values (no `env_var()`), an absolute `private_key_path`, and the warehouse name in its exact Snowflake case (the loader quotes it). The file is gitignored.

### 4. Load the raw data

```bash
uv run python scripts/download_data.py          # → data/raw/; skips files already downloaded
uv run python scripts/load_raw_to_snowflake.py  # → JOBPOSTINGS.RAW; replaces existing tables
```

### 5. Build

```bash
cd analytics
uv run dbt debug   # check the connection
uv run dbt build
```

The first build installs `dbt_utils` automatically (`uv run dbt deps` does it explicitly). Expect 2 warnings — see [Tests](#tests).

## Usage

From `analytics/`:

```bash
uv run dbt build                                     # seed, models, snapshot and all tests
uv run dbt build -s stg_job_postings+                # one model and everything downstream
uv run dbt build -s fct_job_postings --full-refresh  # rebuild the incremental fact from scratch
uv run dbt compile -s in_demand_skills --vars '{job_title: Data Engineer}'
#   → target/compiled/analytics/analyses/in_demand_skills.sql
```

| Variable | Default | Effect |
|---|---|---|
| `as_of` | run start time | Snapshot cut-off: `stg_job_postings_current` keeps each job's latest scrape on or before this date |
| `job_title` | unset (all roles) | Filters `analyses/in_demand_skills.sql` to one `search_term` |

**Snapshot history.** Because the raw data is loaded once, history comes from replaying dates: snapshot successive `as_of` dates in chronological order into an empty snapshot table, e.g. `uv run dbt snapshot --vars '{as_of: 2025-08-31}'`. A date earlier than one already snapshotted — including the default date used by `dbt build` — records versions out of order.

**Analyses** (compiled only):

- `in_demand_skills` — share of postings that mention each skill, with the skill's category.
- `jinja_example` — posting counts per role, with the roles looked up via `dbt_utils.get_column_values`.

## Tests

- **Generic** — `not_null` on key columns and `unique` on model grains (e.g. `job_id` in `fct_job_postings`, `skill_id` in `dim_skill`); `relationships` from `stg_job_skill` to `stg_job_postings`, from `fct_job_postings` to `dim_company`, and from `bridge_job_skills` to `fct_job_postings` and `dim_skill`; `accepted_values` on `search_term` and `job_schedule_type`.
- **Custom generic** — `non_negative` (`tests/generic/non_negative.sql`) on `salary_min` and `salary_max`.
- **Singular** — `assert_salaries_sane` flags USD yearly salaries of 1,000,000 or more.
- **Unit** — `test_parse_salary_shape` checks salary parsing on a range, a single value and a missing salary.

Two tests have `warn` severity and warn on the current data: `accepted_values` on `job_schedule_type` (real values include combinations such as `Full-time and Part-time`) and `assert_salaries_sane`.

## CI

`.github/workflows/dbt_build.yml` runs `uv run dbt build --profiles-dir ci` in `analytics/`:

- **Triggers** — pushes and pull requests to `main`, every Monday at 06:17 UTC, and manual dispatch.
- **Connection** — target `prod` in `analytics/ci/profiles.yml`, filled from secrets of the GitHub environment `prod`: `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_PRIVATE_KEY` (contents of `rsa_key.p8`) and `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE`. The key is written to a temp file for the run and deleted afterwards.
- **Data** — CI doesn't load raw data; `JOBPOSTINGS.RAW` must already be populated.

## Notes

- **Schemas don't depend on the target.** `macros/generate_schema_name.sql` uses custom schema names as-is (`staging`, `intermediate`, `marts`, `seeds`, `snapshots`) instead of prefixing them with the target schema. The target schemas (`DEV`, `PROD`) go unused, and local and CI runs against the same database — pull requests included — write to the same tables.
- **Scrape grain vs. job grain.** `jobs_per_month`, `monthly_summary` and `top_locations` count rows of `stg_job_postings` — one per posting per scrape day — so a job scraped on several days counts more than once. `fct_job_postings` has one row per job.
