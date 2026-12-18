---
name: databricks-migration
description: >-
  Guides Databricks-to-GCP discovery, account and metadata dumping, table and
  job lineage analysis, and workspace or job migration. Use when executing or
  answering questions about Databricks discovery, account scope and metadata,
  table or job lineage, dumping Databricks code/notebooks/jobs/metadata, or
  running and resuming Databricks-to-GCP migrations. Don't use for initial
  project/environment setup alone, Snowflake-only migrations, targeted updates
  to an existing migration plan that add no new tables, jobs, or code,
  translating individual SQL queries (use gcp-am-translate-sql), translating
  single Python code units in isolation (use
  gcp-am-translate-python-code-unit-dbx), or notebook, script, or PySpark/ELT
  pipeline migrations whose target code model (dbt-bigquery vs. Dataproc
  Serverless) is not chosen yet (explicit Cloud Composer job migrations are
  exempt).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# IMPORTANT

Before using this skill, load `gcp-da-migration` skill first. Fail if this skill
is not available.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Operational Rules

Read `../gcp-da-migration/references/warning_propagation.md` whenever the
`gcp-da-migration` Operational Rules require it (once per context; again after
compaction or in a subagent), including for `dbx-dump` `WARN` lines and
`N warning(s):` summaries on `stderr` (even on exit `0`).

## Ground rules

-   **Development-only live access and mutations**: Run DDL (`CREATE`, `ALTER`,
    `DROP`, `TRUNCATE`, `bq mk`, `bq rm`), DML, live discovery (`dbx-dump`,
    `gcp-dama-fetch-table-tags`), and other live Databricks CLI or API calls
    only in the development environment, as defined in
    `gcp-da-migration/references/environments.md` §2. Read every other
    environment from its offline dump; those environments get the DDL files
    under `gcp/ddl/` through CI/CD, as `jobs_migration.md` describes.

## Databricks source system directory structure

1.  A Databricks environment is equivalent to a Databricks account. Under
    `source/[Environment-Name]/databricks/[Account-ID]/`, resources are
    organized by regions (cloud regions). Under each region directory, resources
    are organized by metastores and workspaces. Metastores contain catalogs.
    Catalogs contain schemas. Schemas contain tables and views. Workspaces
    contain code resources organized into folders.
2.  All databricks account data and metadata that are reflection of Databricks
    account and not migration specific data are *ALWAYS* stored under
    `source/[Environment-Name]/databricks/[Account-ID]/` directory in the
    project.
3.  The environment configuration file `source/environments.yaml` defines all
    environments available across source platforms, indicating which environment
    is reference environment (where `reference` = true).
4.  `source/[Environment-Name]/databricks/[Account-ID]/` directory structure
    should *ALWAYS* mirror Databricks account structure.
5.  After running a metadata dump (`dbx-dump dump --metadata`), table schema
    metadata bundles (`catalogs.jsonl`, `databases.jsonl`, `tables-raw.jsonl`)
    are located in:
    -   Unity Catalog:
        `source/[Environment-Name]/databricks/[Account-ID]/[Region]/metastores/[Metastore-ID]/metadata/tables-raw.jsonl`
    -   Legacy Hive Metastore (`hive_metastore`):
        `source/[Environment-Name]/databricks/[Account-ID]/[Region]/workspaces/[Workspace-Name]/metadata/tables-raw.jsonl`

See `gcp-da-migration/references/databricks_discovery.md` for the canonical
directory layout. For example:

```
migration-project/
`-- source
    |-- environments.yaml
    `-- production
        |-- instructions.md
        `-- databricks
            `-- 7405604966170554
                |-- databricks-account.json
                |-- dumper-metadata.json
                `-- eastus
                    |-- metastores
                    |   `-- metastore-1
                    |       `-- metadata
                    |           |-- catalogs.jsonl
                    |           |-- databases.jsonl
                    |           `-- tables-raw.jsonl
                    `-- workspaces
                        |-- Workspace\ 1
                        |   |-- dumper-metadata.json
                        |   |-- workspace-objects.json
                        |   |-- jobs_lineage.json
                        |   |-- metadata
                        |   |   |-- catalogs.jsonl
                        |   |   |-- databases.jsonl
                        |   |   `-- tables-raw.jsonl
                        |   `-- code
                        |       |-- Folder\ 1
                        |       |   `-- notebook-1.ipynb
                        |       `-- script.py
                        `-- Workspace\ 2
                            |-- dumper-metadata.json
                            `-- workspace-objects.json
```

## `source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json` file

`source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json` file
is a JSON file that contains information about the Databricks account for that
specific environment and it also specifies the scope of this migration project.
It's normal that this file contains only a subset of the account. You should
*always only* consider for migration resources that are part of catalogs and
workspaces specified in `databricks-account.json` file. If a workspace, region
or metastore is not present in the file, you should ignore it.

Normally this file is created by `dbx-dump init` (see
`gcp-da-migration/references/databricks_discovery.md`), but you can create it or
update it manually if needed; the user may also update its content to limit the
scope of the migration project.

After updating the `databricks-account.json` file, you should immediately
validate it follows the schema defined in
`gcp-da-migration/references/databricks_account_schema.md`. Validate it using:

```bash
gcp-dama-validate-metadata \
    --type databricks-account.json \
    --file <path-to-databricks-account.json>
```

If `gcp-dama-*` or `dbx-dump` returns `command not found`, follow the
`## Tool Bootstrap` instructions in `gcp-da-migration-doctor` to install the
migration CLIs (or run `gcp-da-migration-doctor` to diagnose missing
prerequisites).

Similarly, after updating a table-mapping configuration file under
`migration/table-mappings/databricks/[<namespace>/]*.config.yaml` (such as
`migration/table-mappings/databricks/tables.config.yaml`), you should validate
it follows the schema defined in `references/table-mapping-config-format.md`.
Validate it using:

```bash
gcp-dama-validate-metadata \
    --type tables.config.yaml \
    --file <path-to-config.yaml>
```

Use databricks-account.json file to find out exact location or attributes of
each workspace and metastore if you need it.

## Navigating Databricks account using Databricks CLI

Use the Databricks CLI **only** against the development workspace
(`gcp-da-migration/references/environments.md` §2); for every other environment,
inspect the local offline dump instead. Once you determine the development
workspace you need to connect to, pass `--profile` to connect to it. The
workspace host should match the host in
`source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json`
file.

Use the `databricks auth profiles -o json` command to list available profiles
and their details. Note that `databricks auth login` on a workspace URL writes
`account_id` into that workspace profile even though its `host` is a workspace
endpoint (`https://adb-...`, `https://dbc-...`) rather than an account console
(`https://accounts.*`); such a profile is a workspace profile—use it for
workspace-level commands, not Account Console APIs. Use
`databricks auth describe --profile <name>` to check a profile; without
`--profile` it shows the profile the CLI uses by default. It masks tokens and
secrets. It's recommended that you don't rely on current profile in general, but
always specify it explicitly.

Never run commands or read files that expose Databricks or environment
credentials:

*   `databricks auth env`
*   `databricks auth token`
*   `databricks auth describe --sensitive`
*   anything that reads, prints, or partially filters `~/.databrickscfg` or
    `$DATABRICKS_CONFIG_FILE` (such as `grep -v token ~/.databrickscfg`, which
    still exposes service principal `client_secret`, `azure_client_secret`, and
    `password` values), or secret `DATABRICKS_*` environment variables (`env`,
    `printenv`). When quoting command output or writing diagnostics, replace any
    value after a `client_secret`, `token`, or `password` key with `[REDACTED]`
    (this never makes it safe to run a command that prints secrets).

### Triggering development job runs (`databricks jobs run-now`)

To validate a migrated job, use `gcp-dama-cross-env-runner` as described in
`jobs_migration.md` (Step 9.B.4). Only when the user explicitly asks to
re-trigger an already-deployed job in the development workspace
(`development: true` and not `reference: true`) with `databricks jobs run-now`,
load the `databricks-tools` skill and follow its "Before you start a job or
notebook run or send a write statement" and "Submitting and Monitoring Jobs"
sections.

## Workspaces mapping

`migration/workspaces-migration.json` file is a JSON file that defines the
mapping between source Databricks workspaces and destination folder structure
under `gcp/code/`. It follows the format specified in
`references/workspaces-migration-json-file-format.md`. If the file does not
exists, help the user to create it before executing any actions as described in
`workspaces_migration.md`.

## Tables mapping

Files under `migration/table-mappings/databricks/[<namespace>/]*.config.yaml`
(such as `migration/table-mappings/databricks/tables.config.yaml`) define the
mapping between source Databricks tables and destination BigQuery or BigLake
tables, and are compiled into `mappings/` by
`gcp-dama-tablemap build --technology databricks` (see the `gcp-am-map-tables`
skill). They follow the format specified in
`references/table-mapping-config-format.md`. That format extends the BigQuery
Migration Service (BQMS) configuration YAML. When you create or modify a
configuration file, read the "Entity selection" and "Output name mapping"
sections of `references/tables-yaml-file-format.md` for the `match` and
`outputName` rules. Single-file `migration/tables-migration.yaml` and root
`tables.config.yaml` are legacy fallback paths and should not be created in new
migrations. If an existing workspace has only a legacy root `tables.config.yaml`
or `migration/tables-migration.yaml`:

1.  Migrate its rules into
    `migration/table-mappings/databricks/tables.config.yaml`.
2.  Update any schemeless `match.uri` single-table URIs to include the scheme
    from the table's `storage_location` (or `location`) in `tables-raw.jsonl`
    (such as `dbfs:/mnt/...` or `abfss://...`), and convert any mount or
    directory prefixes to `match.uriRegex` patterns (such as
    `dbfs:/mnt/.../.*`). When converting a mount or directory prefix rule that
    sets `location.uri` to a bare bucket or prefix (such as `gs://marketing`),
    append per-table placeholders (such as
    `gs://marketing/${schema}/${relation}`) so each matched table gets its own
    target Cloud Storage path.
3.  Validate the migrated file with
    `gcp-dama-validate-metadata --type tables.config.yaml`.
4.  Ask the user for confirmation, then remove the legacy file so
    `gcp-dama-tablemap build` does not warn about an ignored legacy config.

## Unity Catalog table lineage discovery tool

Use this tool whenever you need to migrate a specific table and you need to
identify its dependencies (aka lineage) (upstreams and downstreams).

MANDATORY PLANNING RULE: Before proposing a new migration plan for a table or
pipeline (or adding new in-scope tables to an existing plan), you MUST execute
this tool to verify upstream and downstream dependencies; when starting from a
Databricks job ID, first run `gcp-dama-get-job-table-lineage`
(`jobs_migration.md` Step 1), then walk backward with this tool from each table
the job writes and any input table it reads not already covered. Static code
analysis is additional input but it may only provide partial information. On a
targeted warm-resume update to an existing plan with no new tables or artifacts
added, you may skip re-running this tool and reuse the existing plan's lineage.

Additionally, whenever you propose a new migration plan (or add tables to an
existing plan), you MUST check the `jobs_lineage.json` file located in the
workspace directory (e.g.,
`source/[Environment-Name]/databricks/[Account-ID]/[Region]/workspaces/[Workspace-Name]/jobs_lineage.json`).
This file maps table names to a list of job IDs that depend on the table. You
MUST migrate each related job associated with the table.

When migrating jobs, DO NOT use the live Databricks API to query job
definitions. You MUST use the pre-dumped job JSON files located in the `jobs/`
directory
(`source/[Environment-Name]/databricks/[Account-ID]/[Region]/workspaces/[Workspace-Name]/jobs/[job-id].json`).

To use the lineage tool:

1.  Ensure code has been dumped. This will be indicated by existence of
    `workspace-objects.json` file in the workspace directory (e.g.,
    `source/[Environment-Name]/databricks/[Account-ID]/[Region]/workspaces/[Workspace-Name]/workspace-objects.json`)
2.  Run the CLI tool. It refreshes the local lineage graph in
    `source/[Environment-Name]/databricks/[Account-ID]/lineage/` from the dump
    (no Databricks API calls) and rewrites every `jobs_lineage.json`. Pass a
    Unity Catalog table (`<catalog>.<schema>.<table>`), a Hive Metastore table
    (`hive_metastore.<schema>.<table>`, with `--workspace-name` because each
    workspace has its own Hive Metastore), or a storage path (`path:<uri>`):

    ```bash
    gcp-dama-get-unity-table-lineage \
        --account-file <path-to-account-file> \
        --workspace-name <workspace-name> \
        --table <catalog>.<schema>.<table>
    ```

You can use `jq` to quickly query the mapping for a specific notebook ID from
the workspace file:

```bash
jq '."<region>"."<workspace>"."<notebook_id>"' source/<environment>/databricks/<account_id>/<region>/workspaces/<workspace>/workspace-objects.json
```

## Job Dependency Discovery

Use this tool only when a live Databricks CLI profile for the development
environment (`gcp-da-migration/references/environments.md` §2) is available and
you need recursive `%run` or Python import code dependencies of a Databricks job
the user explicitly asked to plan or migrate (or a new job added to an existing
plan). It calls the live Databricks workspace with that profile. For every other
environment, offline/dump-only Phase 2 planning, and related jobs found through
`jobs_lineage.json`, rely on the dumped `jobs/[job-id].json` task paths, local
dumped `code/`, and `gcp-dama-get-job-table-lineage`. On a targeted warm-resume
update to an existing plan with no new jobs or code artifacts added, you may
skip re-running this tool and reuse the existing plan's dependency list.

To use the job dependency tool:

1.  Run the CLI tool:

    ```bash
    gcp-dama-resolve-job-dependencies \
        --account_file <path-to-account-file> \
        --profile <profile-name> \
        <job-id>
    ```

    This script recursively identifies all notebooks and Python files used by
    the job via `%run` commands and Python imports.

## Specific sections of this skill

Read these references **on demand** only when executing the corresponding phase
or step—during Phase 2 planning, do not preload Phase 3/4 references, or Phase
0/1 references once Phase 1 outputs are complete. `workspaces_migration.md` and
`jobs_migration.md` sit next to this `SKILL.md`, not under `references/`:

1.  Databricks workspaces migration (`workspaces_migration.md`) — read only when
    creating `migration/workspaces-migration.json` or translating Databricks
    workspace code (Phase 3).
2.  Databricks jobs migration (`jobs_migration.md`) — when Databricks jobs are
    in scope (including jobs added from `jobs_lineage.json`), read Steps 1–2
    during Phase 2 (for `gcp-dama-get-job-table-lineage` and job-planning and
    approval rules; run `gcp-dama-resolve-job-dependencies` only under the Job
    Dependency Discovery rule above, for jobs the user explicitly asked to plan
    or migrate) and defer Step 0 and Steps 3–10 until Phase 3/4 Cloud Composer
    execution; skip it only when no jobs are in scope after checking
    `jobs_lineage.json`, or for warm-resume edits reusing existing lineage.
3.  Discovery and schema references
    (`gcp-da-migration/references/databricks_discovery.md`,
    `gcp-da-migration/references/databricks_account_schema.md`,
    `gcp-da-migration/references/environments.md`) — read during Phase 0/1, when
    creating or editing those configuration files, or while executing a step
    that needs them (for example DDL or DML in Phase 3/4).
