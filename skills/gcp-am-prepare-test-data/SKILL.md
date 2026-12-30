---
name: gcp-am-prepare-test-data
description: >-
  Generates deterministic synthetic test datasets and seeds them directly into
  Databricks and BigQuery target environments using python_datagen.
  Use when input/Bronze tables in the development environment
  (`development: true`) do not exist or contain no data, when identical
  synthetic data must be seeded into both Databricks and BigQuery before
  comparative validation, or when smoke-testing migrated Spark notebooks or
  Airflow pipelines with controlled, reproducible data.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# Prepare Test Data (`gcp-am-prepare-test-data`)

Use this skill when:

-   Input/Bronze tables in the development environment do not exist or contain
    no data.
-   You need identical synthetic test data seeded into both Databricks (source
    test catalog/schema) and BigQuery (destination test dataset) before running
    comparative validation.
-   You want to perform smoke testing on migrated Spark notebooks or Airflow
    pipelines with controlled, reproducible data.

This skill guides the preparation, generation, and seeding of synthetic test
data using the built-in `python_datagen` engine (`scripts/datagen.py`), which
supports deterministic data generation (with seeds), relational foreign keys,
complex data types (Arrays & Structs), weighted distributions, and direct
SDK-based dual loading to Databricks and BigQuery.

Run this only in the development environment (`development: true` and not
`reference: true`); every other environment is read-only for the agent and
changes only through the customer's CI/CD. The loader creates missing Databricks
and BigQuery tables (using the Parquet schema on BigQuery if the table does not
exist yet), truncates existing Databricks and BigQuery target tables without
replacing their schemas, and loads the generated rows.

Do not use this skill to load into a `reference: true`, production, QA/staging
or any other environment that is not `development: true`. Other people and
pipelines rely on that data, truncated table data cannot be restored by the
agent, and those environments change only through CI/CD. The loader refuses them
anyway.

--------------------------------------------------------------------------------

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## 1. Prerequisites & Environment Setup

Python environments and dependencies are managed using
[`uv`](https://github.com/astral-sh/uv). The generator script contains inline
PEP 723 dependency metadata (`pydantic`, `pyyaml`, `pyarrow`,
`google-cloud-bigquery`, `databricks-sql-connector`, `databricks-sdk`), allowing
`uv` to automatically provision an isolated virtual environment without manual
virtualenv management or `pip install`. Each script ships with a lock file next
to it (`scripts/datagen.py.lock`, `assets/inspect_parquet.py.lock`).
`uv run --locked` installs exactly the versions and SHA-256 hashes in that lock,
and stops with an error instead of resolving new versions when the lock does not
match the script. This needs `uv` 0.11.4 or later; older versions resolve
floating versions when the lock is missing.

Ensure `uv` is installed:

```bash
uv --version
```

Ensure standard authentication is established:

-   **GCP / BigQuery**: Application Default Credentials (`gcloud auth
    application-default login`) or configured `GOOGLE_APPLICATION_CREDENTIALS`.
-   **Databricks**:
    -   A Databricks CLI profile for the development environment: the `profile`
        of its Databricks system in `source/environments.yaml`, or the
        environment name (verify available profiles via
        `databricks auth profiles`). The loader pins that profile itself and
        refuses `DATABRICKS_HOST` / `DATABRICKS_TOKEN` and a different
        `DATABRICKS_CONFIG_PROFILE`, so a production or reference profile cannot
        be picked up by mistake.
    -   When loading data into Databricks, `DATABRICKS_HTTP_PATH` must be set to
        the target SQL Warehouse HTTP path (e.g.
        `/sql/1.0/warehouses/<warehouse-id>`, obtainable from
        `databricks-account.json` or SQL Warehouse connection settings); the
        load stops without it.

The loader checks every load against the migration project's environment files,
so they must already exist:

-   `source/environments.yaml` marks the development environment with
    `development: true`. For Databricks, its Databricks system sets
    `validationCatalogSuffix`, and Databricks discovery has written
    `source/<environment>/databricks/<accountId>/databricks-account.json` for
    every environment in the file.
-   For BigQuery, `gcp/environments.yaml` marks the development GCP environment
    with `development: true` and sets its `project` (or `bqms.project`), and
    sets `project` on every non-development environment in the file. By default,
    the loader selects the single `development: true` environment in
    `gcp/environments.yaml` (even when its name differs from the source
    environment); pass `--gcp-environment <gcp-dev-environment>` when
    `gcp/environments.yaml` defines more than one development environment.

--------------------------------------------------------------------------------

## 2. Workflow Steps

### Step 1: Analyze Input Table Schemas & Relationships

1.  Inspect the compiled table mapping payloads
    (`gcp-dama-tablemap get <fqn> --technology databricks`, run from the
    migration project root; see `gcp-am-map-tables`) or the dumped table
    metadata in `tables-raw.jsonl` (located under
    `source/.../metastores/.../metadata/tables-raw.jsonl` for Unity Catalog or
    `source/.../workspaces/.../metadata/tables-raw.jsonl` for Hive Metastore).
2.  Identify:
    -   Primary Keys and Foreign Key dependencies between tables.
    -   Column data types, nullability, and default value ranges.
    -   Partition columns (e.g. `date`, `region_id`).
    -   Generated columns (`columns[].generated` in the mapping, a Databricks
        `GENERATED ALWAYS AS (<expr>)`): **leave them out of `datagen.yaml`**,
        and ensure both target tables already exist with their full DDL before
        running `load` (so `load` does not auto-create a table missing the
        generated column). Delta computes omitted generated columns on `INSERT`
        and rejects synthetic values that differ from the expression
        (`DELTA_VIOLATE_CONSTRAINT_WITH_VALUES`). On BigQuery (where Parquet
        `WRITE_APPEND` rejects an omitted `REQUIRED` column and BigQuery cannot
        restore `NOT NULL` once dropped), load into a BigQuery staging table by
        setting `targetName: <dataset>.__stg_<table>` on the table entry in
        `datagen.yaml` (Databricks still loads into its real target table), then
        populate `<project>.<dataset>.<table_name>` via
        `TRUNCATE TABLE <target_fqn>`, `INSERT INTO <target_fqn> (<base_cols>,
        <gen_cols>) SELECT <base_cols>, <E(g)...> FROM <staging_fqn>`
        (translating each `generated.sourceExpression` per
        `gcp-am-translate-sql`'s generated column DDL pattern), and
        `DROP TABLE <staging_fqn>`.

### Step 2: Create `datagen.yaml` Configuration

Create a configuration file (e.g. `migration/datagen.yaml` or `datagen.yaml`)
defining destinations and table schemas.

A complete configuration template is available in the skill assets:
`assets/datagen_template.yaml`

You can copy and adapt this template from the migration project root (in
standalone installs, prefix `assets/...` with this skill's installed directory
path while keeping `./datagen.yaml` and `dicts/countries.json` relative to the
project root):

```bash
cp assets/datagen_template.yaml ./datagen.yaml
mkdir -p dicts
cp assets/countries.json dicts/countries.json
```

The `destinations` must be the development environment's. The Databricks
`catalog` must end with the development Databricks system's
`validationCatalogSuffix`, and the BigQuery `project` must be the development
GCP environment's `project` (or `bqms.project`). The loader checks this before
it writes anything.

When `<project>/mappings/databricks/` contains compiled table mapping YAML files
(`<namespace>/<db>/<schema>/<table>.yaml`, each a `tables.yaml` payload produced
by `gcp-am-map-tables`), the loader automatically resolves each table's
per-engine target (`<catalog>.<schema>.<table>` on Databricks and
`<project>.<dataset>.<table>` plus any column `sourceName` → `targetName`
renames on BigQuery) from the compiled mappings, even when a single table entry
in `datagen.yaml` (such as `customers`) maps to a different target dataset and
table name (such as `retail_bronze.dim_customers`):

-   A matched mapping overrides `destinations.databricks.schema` and
    `destinations.bigquery.dataset`, while keeping the Databricks `catalog` and
    BigQuery `project` from `destinations` (the verified dev environment).
-   Always name `columns` in `datagen.yaml` using the Databricks `sourceName` so
    the loader seeds Databricks directly and renames columns to `targetName` for
    BigQuery.
-   If a table name matches multiple mappings across schemas, qualify it as
    `<schema>.<table>` or set 2-part `sourceName: <schema>.<table>` /
    `targetName: <dataset>.<table>` overrides on the table entry so `catalog`
    and `project` continue to come from `destinations` (a 3-part override
    replaces `catalog` or `project` and will fail environment verification if
    copied from a non-dev `tables.yaml`).
-   Passing `--mappings-dir <dir>` to `load` (or `generate --load`) requires
    every table to match a compiled mapping or set `sourceName`/`targetName`;
    without `--mappings-dir`, unmatched tables fall back to `destinations`.

Supported column `type` values include:

-   **Fixed-width integers**: `tinyint` (`byte`, `byteint`, `int8`), `smallint`
    (`short`, `int16`), `int` (`integer`, `int32`), `bigint` (`long`, `int64`)
-   **Fixed-point decimals**: `decimal(p, s)`, `numeric(p, s)`, `dec(p, s)`,
    `bignumeric(p, s)`, `bigdecimal(p, s)` (or `type: decimal` with `precision`
    and `scale` fields; precision up to 38 on Databricks/Spark SQL and up to 76
    with scale <= 38 and at most 38 integer digits (`p - s <= 38`) for BigQuery
    `BIGNUMERIC`)
-   **Floating-point**: `float`, `double`, `float64`
-   **Strings, booleans, temporal, and nested types**: `string` (`text`,
    `varchar`, `uuid`), `boolean` (`bool`), `date`, `timestamp`, `array`,
    `struct`
-   **BigQuery Migration Service (BQMS) complex types (`MAP<K, V>` and
    `ARRAY<ARRAY<T>>`)**: Directly nested arrays (`element_type: array`) are
    rejected. Model `ARRAY<ARRAY<T>>` as `ARRAY<STRUCT<e ARRAY<T>>>` and
    `MAP<K, V>` as `ARRAY<STRUCT<key K, value V>>` (note that Databricks loads
    also format these struct-wrapper patterns as `ARRAY<STRUCT<...>>` via
    `ARRAY(NAMED_STRUCT(...))` rather than native Spark `MAP` or
    `ARRAY<ARRAY<T>>`, so use them for BigQuery-only loads or struct-wrapped
    schemas rather than Databricks tables with native `MAP` or nested `ARRAY`
    DDL):

    ```yaml
    - name: matrix            # ARRAY<STRUCT<e ARRAY<FLOAT64>>>
      type: array
      element_type: struct
      fields:
        - {name: e, type: array, element_type: float64, generator: range, min: 0.5, max: 9.5}
    - name: attributes        # ARRAY<STRUCT<key STRING, value INT64>>
      type: array
      element_type: struct
      fields:
        - {name: key, type: string, generator: enum, values: [k1, k2]}
        - {name: value, type: int64, generator: range, min: 10, max: 20}
    ```
-   **Nullability (`nullRate`)**: Columns default to `nullRate: 0.0` and are
    written as `REQUIRED` (`nullable=False`) in Parquet (which loads into both
    `NOT NULL` and `NULLABLE` BigQuery DDL columns). `primary_key: true` columns
    are always `REQUIRED` and never generate `NULL`. Setting `nullRate > 0` (at
    the column level or as a table-level default for non-PK, non-array columns)
    generates synthetic `NULL` values and marks the Parquet field `NULLABLE`;
    keep `nullRate: 0.0` on `array` columns (BigQuery `ARRAY` columns cannot be
    `NULL` and convert `NULL` lists to `[]`), and if you set a table-level
    `nullRate > 0`, explicitly set `nullRate: 0.0` on any non-PK column that is
    `NOT NULL` in the target DDL.

For weighted dictionary distributions, reference external JSON files relative to
`datagen.yaml` (the template uses `dicts/countries.json`, copied above). Note
that distribution percentages must sum to 100.0%.

The generator checks these paths before it writes anything; a violation logs
`Invalid configuration: …` and exits with code 1:

-   A table `name` must be a plain name. Dots are allowed
    (`raw_data.customers`); slashes, backslashes, colons, `.` and `..` are not.
    In hierarchical configs, this applies to the dot-joined name of the folders
    and the file.
-   `output.dir` must be a relative path without `..`. It is checked as written
    (symlinks are not followed) and resolved from the directory the command runs
    in. To write elsewhere, pass `--out-dir` (not checked).
-   A dictionary `file_path` must have no drive or UNC prefix and must resolve
    inside the folder of `datagen.yaml` (or the hierarchical root directory).
    Symlinks are followed, including a symlinked `datagen.yaml`.

#### Supported Generators:

| Generator | Required Fields | Description |
| :--- | :--- | :--- |
| `range` | `min`, `max` | Numeric/timestamp range distribution |
| `enum` | `values` | Uniform pick from a fixed list of values |
| `foreign_key` | `references` (format: `table.column`) | Matches keys from an upstream primary key table |
| `dictionary` | `file_path` | Weighted distribution JSON (probabilities sum to 100.0) |
| `random_string` | `min_length`, `max_length` | Random alphanumeric string |
| `pattern` | `pattern` (e.g. `USR-####`) | Pattern-based string formatting |
| `uuid` | *none* | Random UUIDv4 string |
| `email` | *none* | Random realistic email string |

Setting `primary_key: true` on one or more discrete columns (floating-point
columns are not supported as primary keys) forces `null_rate: 0.0`, samples
without replacement so every non-duplicated row receives a unique primary key
(or unique composite key tuple when multiple columns set `primary_key: true`;
note that a non-zero table `duplicate_rate` copies whole rows including the
primary key, so keep `duplicate_rate: 0.0` when all rows must have distinct
keys), and registers the generated keys for downstream `foreign_key` columns.
The configured generator domain (or product of domains for a composite key) must
be able to produce at least `rows` distinct keys (for example, `min: 1, max: 60`
for `rows: 60`), or configuration validation raises a `ValueError`.

--------------------------------------------------------------------------------

### Step 3: Generate and Seed Data

Run these commands from the migration project root. In standalone installs,
prefix `scripts/...` and `assets/...` with this skill's installed directory path
while keeping workspace arguments (`datagen.yaml`, `./output/test_data`,
`source/environments.yaml`) relative to the migration project root. Replace
`<dev-environment>` with the name of the development environment in
`source/environments.yaml` (or the Databricks CLI profile of its Databricks
system). When `datagen.yaml` has a BigQuery destination, the loader
automatically selects the single `development: true` environment in
`gcp/environments.yaml`; pass `--gcp-environment <gcp-dev-environment>` if
`gcp/environments.yaml` defines more than one development environment.

Generate and inspect the local Parquet files first so any schema or generator
errors are caught before asking the user to approve loading into target
databases.

#### 3a. Generate local Parquet files

```bash
uv run --locked scripts/datagen.py generate --config datagen.yaml
```

#### 3b. Inspect generated Parquet files in `./output/test_data`

Verify the generated datasets before proceeding to the load step. Specifically
check:

-   **File existence and size**: Confirm that a `.parquet` file exists for every
    configured table in `datagen.yaml` and that file sizes are non-zero (`ls -lh
    ./output/test_data/`).
-   **Schema**: Validate column names, data types, and nullability against
    expected source/target table DDLs (especially checking nested `struct` and
    `array` definitions).
-   **Number of rows**: Read total record count from Parquet metadata
    (`pf.metadata.num_rows`) and verify it matches the `row_count` specified in
    `datagen.yaml`.
-   **Sample rows (Read some rows, NOT all)**:
    -   **Read some rows (5–10)**: Preview a small sample of records to verify
        data realism, pattern adherence (e.g., regex patterns, email formats,
        timestamps), and foreign key references.
    -   **Do NOT read all rows**: Avoid reading entire datasets into memory or
        dumping all rows into the agent context window to preserve system
        resources and maintain context efficiency. Always inspect metadata and
        slice a small row batch.

An inspection helper script is provided in the skill assets at
`assets/inspect_parquet.py`. It inspects file existence, file size, Arrow
schema, metadata row count, and slices a small sample of rows without loading
entire datasets into memory.

Run it against the output directory or an individual table file:

```bash
# Inspect all generated tables in the output directory
uv run --locked assets/inspect_parquet.py ./output/test_data

# Or inspect a specific table file with custom sample row count
uv run --locked assets/inspect_parquet.py ./output/test_data/<table_name>.parquet --sample-rows 5
```

#### 3c. Dry run the load

```bash
# Required only when datagen.yaml has a Databricks destination
export DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/<warehouse-id>"

# Pass --gcp-environment <gcp-dev-environment> if gcp/environments.yaml has multiple development environments
uv run --locked scripts/datagen.py load --config datagen.yaml --dir ./output/test_data --environment <dev-environment> --environments-file source/environments.yaml --dry-run
```

The loader checks the destinations, prints a `Load plan:` with the actual row
count of each generated Parquet file, and then prints
`Dry run: nothing was written.`. The plan names the Databricks environment,
profile, host and catalog suffix, the BigQuery project and GCP environment, and
every `CREATE TABLE IF NOT EXISTS`, `TRUNCATE TABLE`, `INSERT INTO` and
`WRITE_APPEND` target with its row count. Nothing is written to the remote
databases.

#### 3d. Stop for approval

Show the user the printed load plan, then **STOP and wait for the user's
explicit approval**. Loading truncates and overwrites the data in every listed
table (and creates missing tables), so only the user can approve it.

#### 3e. Load after approval

After the user approves, run the same command with `--yes` in place of
`--dry-run`:

```bash
uv run --locked scripts/datagen.py load --config datagen.yaml --dir ./output/test_data --environment <dev-environment> --environments-file source/environments.yaml --yes
```

If `datagen.yaml`, the generated files, or the target changed after the
approval, go back to 3c (or 3a if `datagen.yaml` changed).

If the loader prints `Refusing to load: …`, stop and show the message to the
user. Environment-check refusals include "Stop and ask the user how to
proceed."; follow that instruction instead of editing or creating the
environment, account or `.env` files, pointing `--environments-file` or
`--gcp-environments-file` at other files, or changing `DATABRICKS_HOST`,
`DATABRICKS_TOKEN` or `DATABRICKS_CONFIG_PROFILE`.

#### Alternative: Combined Generate and Load

When `datagen.yaml` is already verified, `generate --load` can run the same
`--dry-run` → stop for approval → `--yes` sequence in a single command (note
that `generate --load --dry-run` checks destinations and prints the configured
row counts without generating Parquet files until `--yes` is run):

```bash
# Dry run:
uv run --locked scripts/datagen.py generate --config datagen.yaml --load --environment <dev-environment> --environments-file source/environments.yaml --dry-run

# After explicit user approval:
uv run --locked scripts/datagen.py generate --config datagen.yaml --load --environment <dev-environment> --environments-file source/environments.yaml --yes
```

--------------------------------------------------------------------------------

### Step 4: Validate Baseline Data Equality

After seeding, run the BQMS Validation Service via `gcp-bqms-validation` to
verify that Databricks and BigQuery input tables are in exact synchronization:

```bash
run validate migration/validation-config-bronze.yaml
```

## 3. Gotchas

-   Loading truncates and repopulates every target table in the load plan
    (`CREATE TABLE IF NOT EXISTS`, `TRUNCATE TABLE`, and `INSERT INTO` on
    Databricks; `TRUNCATE TABLE` and `WRITE_APPEND` on BigQuery so existing
    table schemas from `gcp/ddl/` are preserved). Because compiled mappings in
    `<project>/mappings/databricks/` override `destinations.databricks.schema`
    and `destinations.bigquery.dataset` for mapped tables, always verify the
    resolved table targets in the `--dry-run` load plan before requesting
    approval, point `destinations` at test schemas and datasets for unmapped
    tables, and apply the `gcp/ddl/` files with `gcp-dama-tablemap apply-ddl`
    (never `bq query`; see **Applying DDL files** in
    `gcp-da-migration/references/migration_process.md` §4) before seeding when
    BigQuery tables must use their DDL schemas rather than Parquet-inferred
    types.
-   Without `--dry-run` or `--yes`, the loader prints the plan and exits with
    "Not loading without approval: …"; nothing is written. `--dry-run` wins if
    both are passed.
-   `generate --load --dry-run` generates no files; the plan shows the row
    counts configured in `datagen.yaml`. Prefer the separate `generate` →
    inspect → `load --dry-run` → `load --yes` workflow so generation issues are
    caught before requesting approval.
-   A missing `DATABRICKS_HTTP_PATH` stops the load before anything is written.
-   If `uv run --locked` fails (for example, because the lock does not match the
    script), stop and show the error to the user. Do not drop `--locked`, run
    `uv lock`, or edit the `.lock` file: the lock pins vetted, hashed dependency
    versions, and resolving again bypasses them. Ambient uv settings (a
    `uv.toml`, an enclosing `pyproject.toml`, or `UV_*` variables such as
    `UV_FROZEN=1`, `UV_CONFIG_FILE`, `exclude-newer`, `prerelease` or
    `resolution`) can make it fail even when the lock matches; then suggest
    retrying with `UV_NO_CONFIG=1` (plus `UV_SYSTEM_CERTS=1` if needed) and the
    conflicting `UV_*` variables unset, still with `--locked`.
-   `--gcp-environment` is optional and defaults to the single
    `development: true` environment in `gcp/environments.yaml` (even if its name
    differs from `--environment`). `--gcp-environments-file` defaults to
    `<project>/gcp/environments.yaml` and must be in the same migration project
    as `--environments-file`.
-   `${NAME}` variables in the environment files resolve as described in
    `gcp-da-migration/references/environments.md`, section 3.
-   `int` and `integer` are 32-bit (`INT` / `int32`, max `2,147,483,647`). Take
    column `type` values from the Databricks `sourceType`, and use `bigint`
    (`int64`) for BigQuery `INT64`/`INTEGER` columns or IDs that can exceed
    32-bit bounds.
