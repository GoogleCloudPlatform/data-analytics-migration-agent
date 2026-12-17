# `gcp_dama_tools` Python library

This library provides shared standard modules and CLIs for the Agentic
Migrations project. The CLI entry points and configuration file formats are the
supported public interface; Python module APIs are internal while the package is
in `0.x`.

This package is licensed under the Apache License, Version 2.0 (see `LICENSE`);
see the [Support Policy](https://github.com/GoogleCloudPlatform/data-analytics-migration-agent/blob/main/SUPPORT.md) for support channels and eligibility. Some CLIs call the
Databricks SDK against your own Databricks account. The SDK and Databricks
services are separate third-party offerings, subject to their own terms.

## Variable Resolution (`variables.py`)

Internal library for loading `.env` / `.env.local` files and resolving `${NAME}`
/ `${NAME:-default}` placeholders (`$$` escapes a literal `$`) in
`environments.yaml` configuration files. Variables resolve in highest-to-lowest
precedence from `os.environ`, `<project>/.env.local`, and `<project>/.env`.

## Environments Configuration (`environments_config.py`)

Pydantic schemas (`EnvironmentDetail` with its `systems` list of
`DatabricksSystem` / `SnowflakeSystem` entries, `EnvironmentsConfig`,
`GcpEnvironmentDetail` with optional `project` and `BqmsSettings`,
`GcpEnvironmentsConfig`), validation (`validate_environments_file`), and lookup
helpers (`load_source_environments`, `load_gcp_environments`, `list_systems`,
`resolve_system_root`, `get_bqms_settings`, `get_validation_catalog_suffix`,
`find_databricks_environment`, `resolve_databricks_environment`,
`databricks_account_file`) for `source/environments.yaml` and
`gcp/environments.yaml`.

## Project (`project.py`)

General purpose functions for managing the project directory tree.

## Action Ledger (`action_ledger.py`)

A system for recording changes made to migration artifacts. By maintaining this
shared history, it allows autonomous agents and human engineers to:

*   Reconstruct the timeline of updates for any artifact.
*   Maintain a persistent, readable log of design decisions and transformations.
*   Safely resume complex, multi-step migrations if they are interrupted.

See the
[BigQuery Migration Service documentation](https://cloud.google.com/bigquery/docs/migration-intro)
for more details.

## CLI Entry Points

All CLI tools are exposed via
`uvx --from "gcp-dama-tools[cli]==0.1.0" <command>`:

*   `gcp-dama-action-ledger`: Record and inspect migration action ledger
    entries.
*   `gcp-dama-extract-notebook`: Extract Databricks `.ipynb` notebooks (with
    dumper redaction repair) and SOURCE exports into clean per-language source
    files (`.py`, `.sql`, `.scala`, `.r`) and emit a JSON summary of outputs and
    `%run` targets (pass `--include_markdown` to preserve markdown / `%md` cells
    as comments, and pass a fresh `--output_dir` per batch because existing
    destination files are rejected). Uses the `lineage` extra
    (`gcp-dama-tools[lineage]`).
*   `gcp-dama-validate-metadata` / `gcp-dama-validate-gcp-metadata`: Validate
    migration metadata files (`environments.yaml`, `databricks-account.json`,
    `workspaces-migration.json`, `tables.config.yaml`, and legacy
    `tables-migration.yaml`).
*   `gcp-dama-tablemap`: Generate and update `table-map.yaml` from source table
    schemas and target rules.
*   `gcp-dama-get-job-table-lineage`: Fetch table lineage for a Databricks job.
*   `gcp-dama-get-unity-table-lineage`: Fetch Unity Catalog table lineage and
    resolve notebook IDs to workspace paths.
*   `gcp-dama-code-lineage`: Build table lineage from code, for workspaces
    without Unity Catalog. It needs the `lineage` extra instead of `cli`: `uvx
    --from "gcp-dama-tools[lineage]==0.1.0" gcp-dama-code-lineage run --config
    lineage.yaml` (see [Code-only Lineage](#code-only-lineage)).
*   `gcp-dama-generate-dag-skeleton`: Generate an Airflow DAG skeleton from a
    Databricks Job JSON definition. A job fetched by ID is saved to
    `jobs/<id>.json` with dbx-dumper's secret redaction applied.
*   `gcp-dama-resolve-job-dependencies`: Resolve transitive notebook and table
    dependencies for a Databricks job.
*   `gcp-dama-cross-env-runner`: Run cross-environment Databricks and Cloud
    Composer jobs with BQMS data validation. Run this only in the development
    environment (`development: true` and not `reference: true`); every other
    environment is read-only for the agent and changes only through the
    customer's CI/CD.
    *   It needs `--environments_file <project>/source/environments.yaml`. It
        refuses to run unless the Databricks CLI profile's host is a development
        workspace (from `databricks-account.json`), the development Databricks
        system sets `validationCatalogSuffix`, and `--composer_project` is the
        development GCP environment's `project` (or `bqms.project`).
    *   Run it with `--dry_run` first to print the run plan, then with `--yes`
        once the user approves the plan. Without `--yes`, it asks for the
        environment name at a terminal, and exits 1 when there is none.
    *   Only job and task parameters whose name contains `catalog` get the
        suffix; catalog names hard-coded in notebook code are not rewritten.
    *   Before launching the BQMS Validation CLI, `run_validation` checks that
        every connection in `--validation_config` sets its required default
        scope fields (`catalog` + `schema` on `databricks`, `database` +
        `schema` on `snowflake`, `projectId` + `dataset` on `bigquery`, or their
        `BQMS_VALIDATION_<CONNECTION>_*` environment overrides).

## Code-only Lineage

`gcp-dama-code-lineage` builds table lineage for Databricks workspaces that
don't use Unity Catalog (Hive metastore tables), from code and metadata read
through the workspace REST APIs. It runs the pipeline of `code_lineage/`, which
the wheel ships as `gcp_dama_tools.code_lineage`:

```shell
uvx --from "gcp-dama-tools[lineage]==0.1.0" gcp-dama-code-lineage \
    run --config lineage.yaml [--stage S1 | --from S2] [--resume]
```

The config names `output_dir` and the `workspaces` (`id`, `host` and Databricks
CLI `profile`), plus optional `adf_dump`, `stages`, and per-workspace `local_dir`, `metastore_key`, `uc_metastore_key`, and `default_catalog` fields. After every lineage
stage, it writes `lineage_graph.json`, `dependency_levels.json`,
`graph_roles.json`, `migration_groups.json` and `resolution.json` to
`<output_dir>/reports/<stage>/`. Exit codes: 0 done, 1 a lineage stage failed
(rerun with `--resume` to continue it), 2 usage or config error.
