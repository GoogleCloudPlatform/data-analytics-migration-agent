---
name: gcp-am-action-ledger
description: >-
  MANDATORY lifecycle and audit skill when recalling non-empty migration history
  or logging state-changing actions, planning-time warnings, or plan paths for
  migration artifacts (notebooks, PySpark, Python scripts, SQL queries, schemas,
  configs, fs-mappings). Trigger whenever checking existing Action Ledger
  history, resuming paused tasks, or after completing any translation,
  refactoring, generation, conversion, deployment, seeding, or validation step
  on a migration artifact. Don't use for clarification-only turns, Phase 0 setup
  without ledger writes, or read-only checks when the Action Ledger has no
  entries for the target artifact.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# gcp-am-action-ledger

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Description

This skill manages the migration history lifecycle and acts as the central audit
and state tracking mechanism for Agentic Migrations. It must be used to examine
past operations and design rationales before touching an artifact that already
has ledger entries, and to record rich transformation narratives immediately
after performing any state-changing action.

## Operational Rules

When logging or aggregating non-empty `--data.warnings` entries, read
`../gcp-da-migration/references/warning_propagation.md` once per context (again
after compaction or in a subagent; skip if no warnings apply).

## Execution Context

This skill can be executed directly by the primary calling agent or by
specialized subagents performing file transformations. When running inside a
subagent, the subagent must obtain its own unique `agent_id` via `get_id`
(Step 2) to ensure isolated, collision-free audit logs.

## Orchestration with Other Migration Skills (The Wrapper Pattern)

Specialized migration skills (such as `gcp-am-migrate-dbx-notebooks`,
`gcp-am-translate-sql`, `gcp-am-translate-python-code-unit-dbx`, or
`gcp-am-generate-spark-fs-mappings`) focus exclusively on code transformations
and do not manage ledger state.

As the primary calling agent, you must **wrap** the execution of specialized
skills using the Action Ledger bookends:

1.  **Pre-Transformation**: Call Step 3 (`get_history`) on the artifact to
    inspect past design decisions, previous translation passes, and active
    configurations, unless Step 3's empty-ledger check shows it has no entries.
2.  **Execute Specialized Skill**: Run the specialized domain skill or script to
    perform the code or metadata transformation.
3.  **Post-Transformation**: Call Step 4 (`log_action`) immediately after the
    transformation finishes to write a descriptive summary of changes and
    updated metadata.

## What is a Migration Artifact?

A **migration artifact** is any persistent entity (file or configuration) within
the migration project root that is part of the migration scope.

### The 4 Artifact Categories (`--category`)

Every artifact belongs to one of four standardized categories:

1.  **`code`**: Executable transformation and pipeline logic.
    *   *Examples*: Databricks notebooks (`.ipynb`, `.py`), standalone Python
        scripts, SQL queries/views (`.sql`), Airflow/Composer DAGs, Bash/script
        entrypoints, unit tests.
2.  **`metadata`**: Data structure, catalog, and schema specifications.
    *   *Examples*: Table definitions, schema JSON/YAML files, column mappings,
        lineage graphs, metastore definitions, permissions/ACL specs.
3.  **`configuration`**: Environment, infrastructure, and runtime settings.
    *   *Examples*: `fs-mappings.json`, `databricks-account.json`, cluster
        sizing profiles, IAM bindings, schedule configs, DB connection settings.
4.  **`data`**: Datasets and data files managed during migration.
    *   *Examples*: Sample test data, lookup tables, open-format fixtures (CSV,
        Parquet), validation datasets.

### Artifact Identification Rule

Use the **relative path from the migration project root** (e.g.,
`source/prod/databricks/[Account-ID]/[Region]/workspaces/ws1/code/etl.py` or
`fs-mappings.json`). When transforming an artifact from a source format to a
target format, maintain the source artifact path as the canonical reference, and
record output targets in `--data`.

### Referencing Supporting Documents (Plans, Reports, Designs)

During a migration, agents frequently prepare supporting documents such as:

*   **Migration plans** (`migration/docs/<scope>/<slug>.plan.md`)
*   **Migration and validation reports**
    (`migration/docs/<scope>/<slug>.report.md`)
*   **Ordered artifact lists or priority schedules**

Whenever an action is executed based on or resulting in such documents, **always
record filesystem paths to these supporting documents inside the `--data`
field** (e.g., `{"migration_plan": "migration/docs/ws1/sales_etl.plan.md",
"report_path": "migration/docs/ws1/sales_etl.report.md"}`). This links
operational changes directly to the planning and reporting artifacts, and lets
later runs find and reuse the same plan instead of creating a new one.

### What is NOT a Migration Artifact (Do Not Log Directly)

*   **Remote Cloud Resource URIs** (e.g., `gs://bucket/path`,
    `bigquery:dataset.table`): Do not pass cloud URIs to `--artifact`. Pass the
    local script or configuration file that defines them, and place remote URIs
    inside `--data` or `--state_change`.
*   **Ephemeral/Scratch Files**: Temporary AST dumps, scratch debug files, or
    transient test output logs.
*   **Tooling/Environment State**: Virtual environments (`.venv/`), lockfiles,
    or the `action_ledger/` directory itself.

## Significant Actions

A **significant action** is any state-changing operation (discovery,
translation, refactoring, splitting, merging, deployment, or validation)
performed on an artifact. Pure read-only inspections do not need to be logged;
before making changes, recall history via `get_history` only when the artifact
already has ledger entries (Step 3).

## Dependencies

### CLI Prerequisites & Invocation

Invoke `gcp-dama-action-ledger` directly from the migration project root:

```bash
gcp-dama-action-ledger \
    --command="<command>" [options...]
```

If `gcp-dama-action-ledger` returns `command not found`, follow the
`## Tool Bootstrap` instructions in `gcp-da-migration-doctor` to install the
migration CLIs (or run `gcp-da-migration-doctor` to diagnose missing
prerequisites).

Steps 2–4 below list every ledger command and flag. The CLI's `--help` prints
only a usage line and `--helpfull` just repeats these same flags among library
flags, so don't run either.

### Environment Variable Configuration (`AGENTIC_MIGRATIONS_ROOT`)

The CLI automatically resolves the project root and the storage directory for
the ledger (`<project_root>/action_ledger/`) by checking the
`AGENTIC_MIGRATIONS_ROOT` environment variable.

*   **Explicit Configuration (Recommended)**: Explicitly export
    `AGENTIC_MIGRATIONS_ROOT` pointing to the migration project root directory:

    ```bash
    export AGENTIC_MIGRATIONS_ROOT="/path/to/migration/project/root"
    ```

*   **Fallback**: If `AGENTIC_MIGRATIONS_ROOT` is unpopulated, the tool defaults
    to the current working directory (`os.getcwd()`).

*   **Path Resolution**: All `--artifact` paths must reside within the resolved
    project root and should be specified relative to that root.

## Storage Structure & Direct Inspection (Fallback Search)

### Underlying Storage Layout

Action Ledger logs are stored on disk in the `<project_root>/action_ledger/`
directory. The directory hierarchy directly mirrors the relative path of each
migration artifact, storing JSON Lines (`.jsonl`) log files per agent:

```
migration-project/
`-- action_ledger/
    `-- [relative-artifact-path]/
        |-- [agent_id_1].jsonl
        `-- [agent_id_2].jsonl
```

For example, actions performed on
`source/production/databricks/[Account-ID]/[Region]/workspaces/ws1/code/etl.py`
by agent `dbx_migrator-1234` are stored in:
`action_ledger/source/production/databricks/[Account-ID]/[Region]/workspaces/ws1/code/etl.py/dbx_migrator-1234.jsonl`

Each line in the `.jsonl` file is a complete JSON object containing `agent_id`,
`artifact_category`, `action`, `artifact`, `state_change`, `data`, and
`timestamp`.

### CLI Priority vs. Direct Inspection Fallback

1.  **CLI is Always Prioritized**: You must **always prioritize** using the
    `gcp-dama-action-ledger` CLI (`--command="get_history"` and
    `--command="log_action"`) for standard history recall and logging. The CLI
    handles atomic appends, chronological sorting, directory creation, and
    strict schema validation.
2.  **Direct File Inspection as a Fallback**: If you need to perform broad
    searches, multi-artifact filtering, aggregate queries (such as collecting
    and deduplicating `--data.warnings` across all in-scope artifacts by
    `(artifact, category, limitation)` with latest `timestamp` wins per
    `../gcp-da-migration/references/warning_propagation.md`), or custom regex
    scans across the entire migration history, you may directly inspect and
    parse the `.jsonl` files in the `<project_root>/action_ledger/` subfolder
    using file reading, grep, or JSON parsing tools.

## Lifecycle Instructions

Follow this 4-step lifecycle when working with any migration artifact:

### Step 1: Set Project Root (Environment Setup)

Ensure `AGENTIC_MIGRATIONS_ROOT` points to the migration project root before
running operations:

```bash
export AGENTIC_MIGRATIONS_ROOT="$(pwd)"  # or absolute path to the project root
```

### Step 2: Initialize / Obtain Agent ID (Once per Session)

Each agent must identify itself with a unique `agent_id` when writing to the
ledger. If you do not already have an `agent_id`, generate one using the
`get_id` command:

```bash
gcp-dama-action-ledger \
    --command="get_id" \
    --name="<agent_name_prefix>"
```

*   `--name` *(optional)*: A human-readable prefix (e.g.,
    `--name="dbx_migrator"`), resulting in an ID formatted as `<prefix>-<uuid>`.
*   Save this returned ID and reuse it for all subsequent `log_action` calls
    during your session.

### Step 3: Recall History (Pre-Action Check)

**Before** modifying, refactoring, or translating a migration artifact, check
its historical modifications and design rationales using `get_history`. Skip the
call only if `<project_root>/action_ledger/` (`AGENTIC_MIGRATIONS_ROOT`, else
the working directory) has no `.jsonl` files anywhere or if
`<project_root>/action_ledger/<artifact>/` has no `.jsonl` file, where
`<artifact>` is the project-relative path the CLI stores (convert absolute paths
such as `SOURCE_PATH` first; for tables, use the compiled mapping `path` from
`gcp-dama-tablemap find`—and legacy `mappings/config/...` when present—never a
bare table FQN); if unsure, run `get_history`:

```bash
gcp-dama-action-ledger \
    --command="get_history" \
    --artifact="<artifact_path>"
```

#### Inputs:

*   `--artifact` *(required)*: Relative path to the artifact file from the
    project root.

#### Output Format:

*   If no entries exist: `No history found for artifact: <artifact_path>`
*   If entries exist: A sequence of JSON objects ordered chronologically by
    timestamp:

    ```json
    {
      "agent_id": "dbx_migrator-1234-5678",
      "artifact_category": "code",
      "action": "translated",
      "artifact": "source/prod/databricks/[Account-ID]/[Region]/workspaces/ws1/code/sales_etl.py",
      "state_change": "Refactored PySpark ETL script for Dataproc Serverless. Replaced Databricks dbutils.fs calls with google-cloud-storage client methods. Extracted 2 embedded Spark SQL queries into standalone BigQuery views. Cell 5 %scala magic command was converted into an equivalent PySpark DataFrame transformation.",
      "data": {
        "source_workspace": "ws1",
        "target_file": "gcp/code/ws1/sales_etl.py",
        "migration_plan": "migration/docs/ws1/sales_etl.plan.md",
        "extracted_views": ["sales_summary_v", "customer_dim_v"]
      },
      "timestamp": "2026-08-20T10:15:30.123456+00:00"
    }
    ```

    Use this context to resume paused migrations, inspect references to
    underlying migration plans, and maintain continuity across modular tasks.

### Step 4: Log Significant Action (Post-Action Write)

**Immediately after** performing a write, modification, or state change on an
artifact, log the action to the ledger:

```bash
gcp-dama-action-ledger \
    --command="log_action" \
    --agent_id="<agent_id>" \
    --category="<artifact_category>" \
    --action="<action>" \
    --artifact="<artifact_path>" \
    --state_change="<state_change>" \
    --data='<data_json>'
```

#### Inputs:

*   `--agent_id` *(required)*: The unique agent identifier obtained in Step 2.
*   `--category` *(required)*: The category of the artifact. Must be exact
    **lowercase**:
    *   `code` - Python scripts, notebooks, SQL files, transformation code.
    *   `metadata` - Schema definitions, table metadata, lineage mappings.
    *   `configuration` - Cluster configs, environment configs, IAM, pipeline
        configs.
    *   `data` - Data files, fixtures, sample records.
*   `--action` *(required)*: High-level operation performed, as a free-form
    lowercase verb; the CLI accepts any non-empty value (e.g., `discovered`,
    `translated`, `refactored`, `tested`, `deployed`, `split`, `merged`).
*   `--artifact` *(required)*: Relative path to the target artifact within the
    project root.
*   `--state_change` *(required)*: A comprehensive, human/LLM-readable
    description (one or more detailed sentences or a full paragraph) explaining
    specifically **what changed** in the artifact as a result of this action.
    Treat this as a high-quality changelog entry or commit message describing
    the delta (e.g. replaced APIs, refactored UDFs, extracted queries, or
    adjusted configurations). Do **NOT** use single-word status tags like
    `"COMPLETED"`, `"PENDING"`, or `"SUCCESS"`.
*   `--data` *(optional)*: A valid JSON **object / dictionary** string
    containing structured context, including **filesystem paths to supporting
    documents** (e.g., `migration_plan`, `report_path`), target filepaths,
    extracted entities, error traces, ticket references, or mapping metadata.
    Must parse to a dictionary, not a scalar or list. Properly escape double
    quotes.

## Example Workflow

```bash
# 1. Explicitly set the migration project root
export AGENTIC_MIGRATIONS_ROOT="/workspace/my-migration-project"

# 2. Obtain an agent ID
AGENT_ID=$(gcp-dama-action-ledger \
    --command="get_id" \
    --name="pyspark_migrator")

# 3. Check history of the file before editing (only if it has ledger entries)
gcp-dama-action-ledger \
    --command="get_history" \
    --artifact="source/prod/databricks/[Account-ID]/[Region]/workspaces/ws1/code/sales_etl.py"

# ... Perform code transformation on the artifact according to the translation plan ...

# 4. Log the transformation
gcp-dama-action-ledger \
    --command="log_action" \
    --agent_id="${AGENT_ID}" \
    --category="code" \
    --action="translated" \
    --artifact="source/prod/databricks/[Account-ID]/[Region]/workspaces/ws1/code/sales_etl.py" \
    --state_change="Translated PySpark ETL pipeline to Dataproc Serverless. Replaced dbutils.fs calls with GCS storage client, converted 2 legacy UDFs to native Spark functions, and extracted 3 embedded Spark SQL queries into BigQuery views." \
    --data='{"source_workspace": "ws1", "target_file": "gcp/code/ws1/sales_etl.py", "migration_plan": "migration/docs/ws1/sales_etl.plan.md", "extracted_views": ["v_sales", "v_customers"], "issue": "MIG-123"}'
```
