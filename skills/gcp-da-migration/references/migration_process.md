# Relation and Pipeline Migration Process

## Contents

-   [1. Scope Clarification and Lineage Graph Model](#1-scope-clarification-and-lineage-graph-model)
    -   [Scope Clarification Rule](#scope-clarification-rule)
    -   [Lineage Graph Model](#lineage-graph-model)
-   [2. Preparing the Migration Plan (Staged Approval Gate)](#2-preparing-the-migration-plan-staged-approval-gate)
    -   [Phase 2 Planning Boundary](#phase-2-planning-boundary)
    -   [Warm-Resume Fast Path](#warm-resume-fast-path)
    -   [Cold-Start Planning Steps](#cold-start-planning-steps)
-   [3. Tracking Relation Status (`migration/relations-status.json`)](#3-tracking-relation-status-migrationrelations-statusjson)
    -   [Mandatory Action Ledger Logging on Status Updates](#mandatory-action-ledger-logging-on-status-updates)
-   [4. Executing the Plan (Source-to-Target)](#4-executing-the-plan-source-to-target)
-   [5. Migrating a Pipeline, Job, or Stored Procedure](#5-migrating-a-pipeline-job-or-stored-procedure)
-   [6. Mandatory Pipeline Migration Reports](#6-mandatory-pipeline-migration-reports)

## 1. Scope Clarification and Lineage Graph Model

### Scope Clarification Rule

When the user asks to migrate a table, relation, or pipeline, **first confirm
which specific relation(s) or pipeline(s) they want to migrate**—never assume
the user wants to migrate every table or job in the account. When Databricks
code (notebooks, Python scripts, or PySpark/ELT pipelines) is in scope and the
user has not yet specified a target code model—unless the request is an explicit
Cloud Composer job migration (`databricks-migration`'s `jobs_migration.md`) or
updates or resumes an existing `migration/docs/<scope>/<slug>.plan.md` whose
`**Target code model**:` line names exactly one model (or, for legacy plans
without that line, the plan unambiguously specifies one model in its summary or
code-migration rows—any `dbt-bigquery` model row means `dbt-bigquery` even
alongside Category 1 Dataproc Serverless rows, while a table-only plan with no
stated model does not qualify; you may read that referenced plan file, or
`source/environments.yaml` if the source platform is unnamed, to check)—**ask
immediately and STOP** before loading sibling skills, reading other workspace
configs, or running lineage discovery: ask whether they prefer transpiling ELT
pipelines into native BigQuery SQL + `dbt-bigquery`
(`gcp-am-transpile-dbx-to-bq`) or preserving notebooks/PySpark code on Dataproc
Serverless (`gcp-am-migrate-dbx-notebooks`).

### Lineage Graph Model

A **lineage graph** is a Directed Acyclic Graph (DAG) where:

1.  **Nodes** are relations (Tables, Views, Materialized Views) with:
    -   Fully qualified relation name (`<catalog>.<schema>.<name>`).
    -   Migration status (`NOT_STARTED`, `MIGRATED`, or `REPLICATED`).
2.  **Edges (`A -> B`)** represent data dependencies where relation `B` depends
    on data in relation `A`, annotated with the set of code artifacts
    (notebooks, Python scripts, SQL queries) and scheduled jobs that populate or
    update relation `B`.

To migrate an unmigrated relation `R`, work **recursively backward** along the
lineage graph so that:

1.  Every upstream relation affecting data in `R` is migrated (or marked
    `REPLICATED`).
2.  All code artifacts and jobs that generate `R` or load data into it are
    translated.

## 2. Preparing the Migration Plan (Staged Approval Gate)

Before translating code or running compute jobs for a target relation or
pipeline, prepare a comprehensive migration plan and stop for user approval.

### Phase 2 Planning Boundary

While drafting a Phase 2 plan, load only `databricks-migration` (when Databricks
lineage is needed; skip for Snowflake-only plans or warm-resume edits reusing
existing lineage), `gcp-am-map-tables` (on demand when running
`gcp-dama-tablemap find`/`get`/`build` for `mappings/`), and
`gcp-am-action-ledger` (when recalling non-empty history for in-scope artifacts
or when logging). Do **not** load Phase 3/4 translation, orchestration,
test-data, or validation skills (including `gcp-am-translate-*`,
`gcp-am-migrate-dbx-*`, `gcp-am-transpile-dbx-to-bq`,
`gcp-am-prepare-test-data`, `gcp-bqms-validation`, `gcp-da-hosted-spark`,
`gcp-da-composer`, `databricks-tools`) or read `validation.md` until the user
approves the plan. Do not re-read Phase 0/1 docs (`environments.md`,
`databricks_discovery.md`, `databricks_account_schema.md`) once the in-scope
Phase 1 outputs are present: for Databricks, each in-scope workspace's
`dumper-metadata.json` lists the `code` scope (and `jobs` when jobs or
`jobs_lineage.json` are needed)—if `partial` is `true`, inspect its `notes` and
block only if an in-scope artifact is actually missing (otherwise surface any
relevant note as a warning and continue), and if `dumper-metadata.json` is
absent on an older or manual dump, verify `workspace-objects.json` (plus `jobs/`
and `jobs_lineage.json` when jobs are in scope) exists; for Snowflake,
`mappings/` resolves the in-scope tables. If `source/` is already dumped but
`mappings/` does not yet resolve an in-scope table, use `gcp-am-map-tables` on
demand (or note the missing `gcp-dama-tablemap build` step in the plan) rather
than re-reading discovery docs; otherwise tell the user which Phase 1 dump step
is missing. Read `warning_propagation.md` once per context (again after
compaction or in a subagent) before the cold-start preflight (Step 5); on a
warm-resume edit, read it only when Step 3 logs a warning or Step 4 logs or
re-renders warnings.

### Warm-Resume Fast Path

If a matching `migration/docs/<scope>/<slug>.plan.md` already exists for the
requested root source artifacts and the user asks for a targeted plan edit (such
as marking an upstream relation `REPLICATED` or adjusting an existing step),
first run this **Precheck (before editing any file or logging to the ledger)**:

1.  **Fall back to full Cold-Start Planning Steps (Steps 1–7)** if any of these
    apply:
    -   No matching plan exists.
    -   The user adds new in-scope tables, jobs, or code artifacts.
    -   A status change re-expands scope (for example, reverting `REPLICATED`);
        in that case, update `migration/relations-status.json` (never to
        `MIGRATED` without validation) and log the change per Section 3 during
        Cold-Start planning.
    -   Sources or mappings were re-dumped or rebuilt after the plan was
        written. Verify freshness by comparing parsed UTC timestamps (never file
        modification times) against the root source artifact's latest Cold-Start
        or freshness-verified `migration_plan` ledger entry:
        -   For Databricks, check `dumpedAt` in each in-scope workspace's
            `dumper-metadata.json` (not the account-level file).
        -   For any technology, check the latest `action_ledger/` entry on
            `migration/table-mappings/<technology>/` configs.
        -   If a legacy plan has no root `migration_plan` ledger entry yet, rely
            on session or user knowledge and confirm freshness before
            proceeding—do not backfill `migration_plan` until freshness is
            confirmed.
2.  **Target-model-only switch**: If *only* the target code model changes (with
    no added artifacts, scope re-expansion, or newer dumps/mappings), reuse the
    existing lineage and rerun Cold-Start Steps 3–7, recording the new
    `target_code_model` on the root artifact's `migration_plan` entry and
    excluding prior ledger warnings whose limitation applies only to the
    superseded target code model.

When the Precheck passes:

1.  Read the existing `migration/docs/<scope>/<slug>.plan.md` and
    `migration/relations-status.json` (if present, honoring user-edited statuses
    per Section 3). Apply the requested delta in place, preserving
    `**Source artifacts**:` and `<slug>`, and update every affected section: the
    `## Summary` lineage diagram, `## Artifacts` statuses, `## Validation plan`,
    and `## Execution steps`. For example, when marking an upstream relation
    `REPLICATED`, mark skipped that relation's own DDL/table-migration step (and
    drop its own table-migration warnings, matching `artifact_layout.md`) as
    well as producer steps and upstream-only seeding targets that feed nothing
    else still in scope, while keeping the `REPLICATED` relation as a boundary
    input for downstream steps and (for Databricks pipelines, subject to user
    confirmation) listing it as a seeded root input in `## Validation plan`
    (noting that seeding truncates its development copy, so the user can confirm
    it is not a live replication target); if the root target relation itself is
    marked `REPLICATED`, stop and confirm remaining scope with the user. If
    Databricks code is in scope and the plan has no `**Target code model**:`
    line, infer and add it per Section 1 (Scope Clarification Rule), or stop and
    ask the target code-model question if ambiguous.
2.  Skip reading `assets/migration-plan-example.md`, re-running full
    lineage/dependency discovery (`gcp-dama-get-unity-table-lineage`,
    `gcp-dama-get-job-table-lineage`, `gcp-dama-resolve-job-dependencies`,
    `jobs_lineage.json`), and re-reading unchanged source notebooks or scripts.
3.  If a relation status changed, update `migration/relations-status.json`
    (never to `MIGRATED` on this path, which requires `gcp-bqms-validation`
    attestation) and log it per Section 3 (`--category="metadata"`, `--artifact`
    resolved via
    `gcp-dama-tablemap find [Table-Name] --technology <databricks|snowflake>`
    using `gcp-am-map-tables`). Log a changed warning under `--data.warnings`
    against its owning artifact (compiled mapping path for tables, keeping the
    table FQN in the warning object's `artifact` field) with the same
    `(artifact, category, limitation)` key. Never log against
    `migration/relations-status.json` or the plan file.
4.  **Sync & Highlight Warnings (STOP for Approval)**:
    -   **Local Ledger Scan**: Collect `--data.warnings` for **active
        (non-skipped, non-`REPLICATED`) in-scope** artifacts of the updated plan
        with one local scan of `.jsonl` files under
        `<project_root>/action_ledger/` (`AGENTIC_MIGRATIONS_ROOT`, else the
        working directory; read `.jsonl` files directly without per-artifact
        `get_history` calls).
    -   **Filter Active Warnings**: Keep warnings whose owning `entry.artifact`
        (compiled `mappings/` path for active tables, or active source/job
        path—tolerating shortened legacy plan paths by suffix) or
        `data.warnings[].artifact` (table FQN or active file path) matches an
        active in-scope artifact of the updated plan. For shared config or
        manifest ledger keys
        (`migration/table-mappings/<technology>/*.config.yaml`,
        `workspace-objects.json`, `fs-mappings.json`), keep only warnings whose
        warning `artifact` is an active in-scope artifact or a config-wide
        warning for this technology's mapping config. Exclude warnings for
        removed, skipped, or `REPLICATED` artifacts and any prior warning
        specific only to a superseded target code model.
    -   **Deduplicate**: Deduplicate by `(artifact, category, limitation)`
        ordered chronologically by ledger `timestamp` (latest `timestamp` wins).
    -   **Re-Render & Stop for Approval**: If the deduplicated set differs from
        the plan's `## Warnings` rows (for example after Step 3 logged a change
        or scope shrank) or the section is missing, read
        `warning_propagation.md` once per context, log any still-in-scope
        (active) plan row missing from the ledger (adding it to the set; do not
        backfill removed, skipped, or `REPLICATED` rows), and re-render both the
        plan's `## Warnings` (immediately after `## Summary`) and chat's
        `### ⚠️ Warnings (Unsupported Features & Limitations)` 1:1 from the
        updated deduplicated set; otherwise keep the plan's `## Warnings`
        unchanged and render chat's `### ⚠️ Warnings` from it (or confirm none
        were detected). **STOP for Staged User Approval** before executing
        Phase 3.

### Cold-Start Planning Steps

1.  **Recall Action Ledger History & Check Legacy Mappings**: When
    `<project_root>/action_ledger/<artifact_path>/` (`AGENTIC_MIGRATIONS_ROOT`,
    else the working directory) contains at least one `.jsonl` file for an
    in-scope artifact, invoke `gcp-am-action-ledger` (`--command="get_history"`)
    on the compiled table mapping file (the `path` printed by
    `gcp-dama-tablemap find [Table-Name] --technology <databricks|snowflake>`,
    e.g. `mappings/<technology>/[Namespace]/[catalog]/[schema]/[table].yaml`; do
    not derive it by hand),
    `migration/table-mappings/<technology>/tables.config.yaml` (or any relevant
    `*.config.yaml` under `migration/table-mappings/<technology>/`), and—for
    Databricks—the old key
    `mappings/config/[Catalog-Name]/[Schema-Name]/[Table-Name].yaml` (which
    holds history recorded before the namespaced layout) to inspect prior schema
    mappings, design decisions, or paused migration steps; skip `get_history`
    for artifacts whose `<project_root>/action_ledger/<artifact_path>/` has no
    `.jsonl` file yet. Regardless of ledger state, for Databricks, if
    `mappings/config/` still exists, rebuild the mappings first with
    `gcp-dama-tablemap build --technology databricks` (`gcp-am-map-tables`).
2.  **Discover Table & Job Lineage**:
    -   For Databricks Unity Catalog tables (`catalog.schema.table`), Hive
        Metastore tables (`hive_metastore.schema.table`, per workspace), and
        storage paths (`path:<uri>`), run `gcp-dama-get-unity-table-lineage`
        (documented in the `databricks-migration` skill) to discover all
        upstream and downstream relations. It serves them from the local lineage
        graph built from the dump, refreshing it first.
    -   Inspect
        `source/[Environment-Name]/databricks/[Account-ID]/[Region]/workspaces/[Workspace-Name]/jobs_lineage.json`
        to identify all Databricks jobs that read from or write to each relation
        in scope.
    -   **Post-Lineage Target Code-Model Check**: If a table- or job-first
        request reveals Databricks notebooks or Python scripts during lineage
        discovery and no target code model is established per Section 1 (Scope
        Clarification Rule), ask the target code-model question (`dbt-bigquery`
        vs. Dataproc Serverless) and **STOP** before drafting the plan.
3.  **Trace Backward & Order Source-to-Target**:
    -   Walk backward from the target relation(s) to root source (Bronze)
        tables, honoring existing `MIGRATED` and `REPLICATED` statuses in
        `migration/relations-status.json` (when present, per Section 3).
    -   Formulate execution steps in topological order from upstream sources to
        downstream targets, including all notebooks, scripts, and jobs from
        `jobs_lineage.json`.
    -   For a `dbt-bigquery` target, list files that perform external-system
        ingestion or dispatch (JDBC, Snowflake, REST/HTTP APIs, `readStream`, or
        dynamic driver-side collections—small static lookups stay in dbt) or
        ML/non-SQL compute (such as `pyspark.ml`, `scikit-learn`, or `xgboost`)
        as staying on Dataproc Serverless (or split into dbt + Dataproc/Composer
        when mixed with batch SQL/`@dlt.table` transforms), because
        `gcp-am-transpile-dbx-to-bq` routes them there without a second approval
        gate.
4.  **Select Validation Environment & Strategy**:
    -   Use the writable development environment to validate intermediate and
        final relations step by step (for Databricks-to-BigQuery pipelines,
        reference `gcp-am-prepare-test-data` with `python_datagen` /
        `datagen.yaml` and `gcp-bqms-validation` by name in the plan without
        loading those skills during Phase 2; for Snowflake pipelines, plan
        development test data and `gcp-bqms-validation`).
    -   Do not execute test runs in production environments; if production
        outputs are requested, generate deployable configuration files for CI/CD
        or manual deployment.
5.  **Bounded Warnings Preflight (Tool Outputs + Known Constructs)**:
    -   Bound the Phase 2 preflight strictly to:
        1.  **Tool Outputs & Action Ledger History**: Recall prior
            `--data.warnings` via `gcp-am-action-ledger` (`get_history`) when
            `<project_root>/action_ledger/<artifact>/`
            (`AGENTIC_MIGRATIONS_ROOT`, else the working directory) has `.jsonl`
            entries for an in-scope artifact (excluding prior warnings whose
            limitation applies only to a superseded target code model). Always
            collect warning-level `stderr` output from `dbx-dump` or
            `gcp-dama-*` CLIs, even on exit `0` (`Warning:`, `WARNING:`, `WARN`,
            absl `W` lines, `logging.warning`/`warnings.warn` messages, or
            `N warning(s):` summaries), warnings in compiled `mappings/`
            payloads, and `gcp-dama-generate-dag-skeleton` output if it was
            already generated.
        2.  **Targeted Scan for Incompatible Constructs & Auto-Mitigated
            Adaptations**: Check dumped table/job metadata (`tables-raw.jsonl`,
            `jobs/[job-id].json`) and run a fast scan across in-scope code
            files, against the general criteria in `warning_propagation.md`, for
            unsupported features, `-- MANUAL REVIEW` markers, skipped workspace
            objects, or auto-mitigated `LOW`/`MEDIUM` trade-offs (including, as
            illustrative non-exhaustive examples, `%scala`/`%r`,
            `%pip`/`%conda`, `dbutils.fs.mount`, `OPTIMIZE`/`VACUUM`,
            `COPY INTO`/`CLONE`, chained/scheduled materialized views,
            `VERSION AS OF`/`TIMESTAMP AS OF`, HOFs, multi-column partitioning
            (`>1` col), `>4` clustering columns, 3-level-to-2-level namespace
            changes, row filters/column masks, unsupported task types, stripped
            `run_as` settings or cron modifiers, and lossy types/constraints).
    -   **Stop Condition**: Do **not** perform full line-by-line code or SQL
        translation analysis across every notebook or query during Phase 2;
        defer deeper statement- or cell-level findings to Phase 3 execution
        (which appends newly discovered warnings to `--data.warnings`, the plan,
        and the final report).
    -   Classify each finding per `warning_propagation.md` (read once per
        context before this preflight) and persist it to `gcp-am-action-ledger`
        under `--data.warnings` using the canonical warning schema.
6.  **Write the Migration Plan Artifact**:
    -   Determine the pipeline `<scope>` and `<slug>` per `artifact_layout.md`
        (reusing the slug of an existing plan for the same source artifacts),
        and create or update a single unified user-facing Markdown artifact at
        `migration/docs/<scope>/<slug>.plan.md` following the structure in
        `assets/migration-plan-example.md`, starting with a
        `**Source artifacts**:` line and, when Databricks code is in scope,
        recording only the chosen model on its `**Target code model**:` line (do
        not write plan files anywhere else, and do not split the plan into
        separate high-level, implementation, and testing files).
    -   **Mandatory `## Warnings` Section**: Immediately after `## Summary`,
        include a `## Warnings` section containing a `[!WARNING]` alert callout
        and a Markdown table rendered **directly 1:1 from the logged
        `--data.warnings` entries** per the canonical schema in
        `warning_propagation.md` (without re-classifying `severity` or
        `category`). If no warnings were found, include the `## Warnings`
        heading and explicitly state: *"No unsupported features or limitations
        were detected for the artifacts in scope."*
    -   Use tables and Mermaid `graph LR` lineage diagrams rather than lengthy
        prose, and include a checkable `[ ]` execution task list.
    -   Log the plan path (`migration_plan`, plus `target_code_model` when
        Databricks code is in scope) in `gcp-am-action-ledger` on each root
        source artifact even when no warnings were found—resolving table roots
        to their compiled mapping `path` via `gcp-dama-tablemap find`
        (`--category="metadata"`) and file/job roots to their project-relative
        path (`--category="code"`), per `artifact_layout.md`.
7.  **Staged Approval Gate (Highlight Warnings in Agent Conversation)**:

    -   Present the plan in chat and **prominently render a dedicated
        `### ⚠️ Warnings (Unsupported Features & Limitations)` section** in your
        conversation message directly from the same logged `--data.warnings`
        entries (matching the `## Warnings` table in the plan artifact, or
        explicitly stating none were detected) before asking for confirmation.
    -   Ask for explicit confirmation (for example: *"Do you want to proceed
        with this migration plan (including the warnings and mitigations noted
        above)? Please reply 'yes' to proceed."*).
    -   Do not trigger Composer DAG runs, launch Dataproc batches, or apply
        schema mutations until the user explicitly approves the plan.

## 3. Tracking Relation Status (`migration/relations-status.json`)

Track relation migration progress in `migration/relations-status.json` (see
`assets/example-relations-status.json`):

```json
[
  {
    "relation": {
      "region": "us-east1",
      "metastore": "00000000-0000-0000-0000-000000000000",
      "catalog": "catalog1",
      "schema": "schema1",
      "name": "table1"
    },
    "status": {
      "migrationStatus": "MIGRATED"
    }
  }
]
```

Valid `migrationStatus` values:

1.  **`NOT_STARTED`**: The relation still needs to be migrated (assumed default
    if a relation is absent from the file).
2.  **`MIGRATED`**: The relation's schema and populating code have been migrated
    and verified via `gcp-bqms-validation`.
3.  **`REPLICATED`**: The relation's data is externally replicated to GCP; treat
    it as already migrated unless the user explicitly asks to migrate its
    upstream producer.

Prioritize user-edited statuses in `migration/relations-status.json` over
automated discovery. No CLI validates this file (`gcp-dama-validate-metadata`
has no `--type` for it, and its `--help` prints only a usage line), so match the
example above.

### Mandatory Action Ledger Logging on Status Updates

Whenever a relation's status is updated in `migration/relations-status.json`
(for example, marked `MIGRATED` after schema creation, synthetic data seeding,
and BQMS validation), invoke `gcp-am-action-ledger` (`--command="log_action"`)
with:

-   `--agent_id` and `--action`, which every `log_action` call needs (see
    `gcp-am-action-ledger` Step 4). Pass `--action="migrated"` when marking
    `MIGRATED`, otherwise the new status in lowercase (`replicated`,
    `not_started`).
-   `--category="metadata"`
-   `--artifact="mappings/<technology>/[Namespace]/[catalog]/[schema]/[table].yaml"`
    (the relation's compiled table mapping file: use the `path` printed by
    `gcp-dama-tablemap find [Table-Name] --technology <databricks|snowflake>`)
-   `--state_change`: A concise narrative of the completed migration step
-   `--data`: JSON recording the target GCP table FQN, the plan path
    (`migration/docs/<scope>/<slug>.plan.md`), source metadata bundle path
    (`.../metadata/tables-raw.jsonl`), `migration/relations-status.json`, and
    the validation outcome.

## 4. Executing the Plan (Source-to-Target)

Once the user approves `migration/docs/<scope>/<slug>.plan.md`:

1.  Execute the plan node by node from upstream source relations to the target
    relation. When resuming an already-approved, unchanged plan, check
    `migration/relations-status.json` (if present) first—skip steps for
    relations already `MIGRATED` with ledger attestation, and route conflicting
    user status edits (such as `REPLICATED`) back to the Warm-Resume Fast Path
    for re-approval—then start at the first unchecked `[ ]` step; if all
    checkboxes are already `[x]`, verify whether Phase 4 validation and
    `migration/docs/<scope>/<slug>.report.md` are still pending before reporting
    completion and asking before re-running.
2.  For each DAG edge and node:
    -   Write the target BigQuery/BigLake table's DDL from the compiled
        `mappings/` payload (`gcp-am-map-tables`) to
        `gcp/ddl/<dataset>/<table>.sql` as `CREATE TABLE IF NOT EXISTS`,
        qualified with the dataset only (no project), so that the same file
        works in every environment, then apply that file in the development
        environment with `apply-ddl` (**Applying DDL files** below); for a table
        created with data, apply the typed CTAS described below instead. Run
        this only in the development environment (`development: true` and not
        `reference: true`); every other environment is read-only for the agent
        and changes only through the customer's CI/CD (`environments.md` §2).
        The `targetName` in the mappings carries the reference project, so
        development runs and checks use the development project in its place. If
        the development schema changes, drop and re-create the development table
        (**Applying DDL files** below). For the other environments, hand the
        file over and generate deployable configuration files for CI/CD. Include
        `PARTITION BY` from `targetPartitioningColumns` (`PARTITION BY <col>`
        for `DATE`, `PARTITION BY DATE(<col>)` for `TIMESTAMP`,
        `PARTITION BY DATETIME_TRUNC(<col>, DAY)` for `DATETIME`, or `PARTITION
        BY RANGE_BUCKET(<col>, GENERATE_ARRAY(<start>, <end>, <interval>))` for
        `INT64` taking `<start>`, `<end>`, and `<interval>` from the source DDL
        / data profile or confirming them with the user—if bounds cannot be
        determined, omit `PARTITION BY` and prepend `<col>` to `CLUSTER BY`,
        dropping any trailing columns beyond BigQuery's 4-column limit:
        `([<col>] + targetClusteringColumns)[:4]`) and `CLUSTER BY <col1>, ...`
        from `targetClusteringColumns` so the DDL and Spark BigQuery connector
        writes (`gcp-am-translate-python-code-unit-dbx` Step 3) share the same
        physical layout. Declare every `notNull: true` column (and nested
        `targetType.fields[].notNull` /
        `targetType.elementType.fields[].notNull`) as `NOT NULL` in the
        `CREATE TABLE` (BigQuery `REQUIRED`); BigQuery cannot add it later.
        Before marking the relation `MIGRATED`, verify top-level columns with
        `INFORMATION_SCHEMA.COLUMNS` (`is_nullable = 'NO'`) and nested fields
        with `bq show --schema --format=prettyjson` (`"mode": "REQUIRED"`),
        because `INFORMATION_SCHEMA.COLUMNS` lists top-level columns only.
        Rules: the `gcp-am-translate-sql` skill's `NOT NULL` DDL pattern.
        Declare every `targetDefault` as `col TYPE DEFAULT <expr>`
        (`DEFAULT <expr> NOT NULL` when both are set); when the target is
        created with data, apply the typed `CREATE TABLE (...) AS SELECT` form
        (a plain CTAS has no defaults) in the development environment instead of
        the DDL file, because an existing empty table would block the CTAS. Keep
        `gcp/ddl/<dataset>/<table>.sql` as the schema-only
        `CREATE TABLE IF NOT EXISTS` (without `AS SELECT`) to hand over for
        CI/CD. A column with only a `sourceDefault` is translated with the
        `gcp-am-translate-sql` skill's column `DEFAULT` DDL pattern; when that
        pattern rules the expression out (BigQuery rejects it), the column is
        created without a default and the relation can still be marked
        `MIGRATED`, provided the dropped default is recorded: log it with
        `gcp-am-action-ledger` (`--command="log_action"`,
        `--category="metadata"`, `--artifact` set to the relation's compiled
        mapping file
        `mappings/config/[Catalog-Name]/[Schema-Name]/[Table-Name].yaml`,
        `--data` naming the table, column, `sourceDefault` and the reason) and
        list it under "Defaults not carried over" in the migration summary's
        table mappings. Before marking the relation `MIGRATED`, verify
        `INFORMATION_SCHEMA.COLUMNS.column_default` for every column that was
        declared with a default; a `column_default` that is missing or differs
        from the expression that was declared (the `targetDefault`, or its
        time-zone-qualified form when the source session is not UTC — see the
        mapping payload reference) blocks the status change.
    -   Declare every column that carries `identity` in the compiled payload as
        a BigQuery identity column
        (`INT64 GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY (...) [NOT NULL]`).
        A `GENERATED ALWAYS` column cannot be created with the typed
        `CREATE TABLE (...) AS SELECT` form above, and a table that receives the
        Databricks rows must not restart the sequence at the source `start`:
        follow the `gcp-am-translate-sql` skill's identity DDL pattern for the
        exact `START WITH`, the load sequence and the verification query. Before
        marking the relation `MIGRATED`, verify with
        `INFORMATION_SCHEMA.COLUMNS` that `is_identity = 'YES'` for each of
        those columns.
    -   Create every column that carries `generated` in the compiled payload (a
        Databricks `GENERATED ALWAYS AS (<expr>)` column) as a **physical**
        column of its target type, with the source expression recorded in a
        `-- [constraint]` comment and the partition / clustering layout
        unchanged; BigQuery has no generation expression, so never emit the
        clause and never drop the column. Rewrite **every** writer of the table
        that the plan translates (`INSERT`, `INSERT ... BY NAME`, `MERGE`,
        `UPDATE`, CTAS, and `INSERT OVERWRITE` via the `gcp-am-translate-sql`
        skill's generated column DDL pattern; DataFrame writes via
        `gcp-am-translate-python-code-unit-dbx`) so it computes the column
        (compute-on-write), and backfill once with
        `UPDATE ... WHERE <col> IS DISTINCT FROM (<expression>)` when a load
        path omitted it. Log one `--data.warnings` entry per generated column
        (`MEDIUM`, `DATA_TYPE_SCHEMA_MISMATCH`, `status: "MITIGATED"` when all
        in-scope writers are rewritten; `HIGH` and `status: "OPEN"` when an
        expression could not be translated safely or external untranslated
        writers feed the table, especially on a partition key). Before marking
        the relation `MIGRATED`, verify
        `COUNTIF(<col> IS DISTINCT FROM (<expression>)) = 0` on the target and,
        when the column is the partition key, that
        `INFORMATION_SCHEMA.PARTITIONS` (`partition_id = '__NULL__'`)
        `total_rows` (0 when absent) equals `COUNTIF((<expression>) IS NULL)` on
        the target; a mismatch blocks the status change.
    -   Create the table with every entry of `labels` in
        `OPTIONS (labels = [...])`, in the DDL file and in a typed CTAS. If the
        development table already exists without them, apply
        `ALTER TABLE ... SET OPTIONS (labels = [...])`, because
        `CREATE TABLE IF NOT EXISTS` leaves an existing table unchanged. Before
        marking the relation `MIGRATED`, verify them with
        `INFORMATION_SCHEMA.TABLE_OPTIONS` (`option_name = 'labels'`); a missing
        or different label blocks the status change. Rules: the
        `gcp-am-translate-sql` skill's table tags DDL pattern.
    -   Declare every column that has `description` in the compiled payload with
        that description in the DDL file and in every `CREATE TABLE` or
        `CREATE OR REPLACE TABLE`, as the `gcp-am-translate-sql` skill's tags
        DDL pattern says (string-literal escaping, `AS SELECT *`, and
        development tables that already exist). The description carries the
        Databricks column comment and the column's non-governed tags (BigQuery
        has no column labels). Before marking the relation `MIGRATED`, verify
        with `INFORMATION_SCHEMA.COLUMN_FIELD_PATHS`
        (`field_path = column_name`; `INFORMATION_SCHEMA.COLUMNS` has no
        description) that every top-level column with a compiled `description`
        has exactly that description, or the last one that a translated script
        wrote; a missing or different description blocks the status change.
    -   Declare every column and nested field with the exact `targetType` from
        the compiled payload (including precision/scale and `STRUCT`/`ARRAY`
        field types—for example `NUMERIC(p, s)`, `DATETIME` vs `TIMESTAMP`, and
        `JSON` rather than `STRING` for `VARIANT` per the `gcp-am-translate-sql`
        skill's DDL pattern cards). Before marking the relation `MIGRATED`,
        verify with `INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` that every top-level
        column and nested `field_path` matches its compiled `targetType` (for
        example `data_type = 'JSON'` on mapped `VARIANT` columns and nested
        fields); any missing field or mismatched `data_type` blocks the status
        change.
    -   **Applying DDL files**: Apply a `gcp/ddl/` file in the development
        environment only with `apply-ddl`, run from the migration project root:

        ```bash
        gcp-dama-tablemap apply-ddl --ddl-file gcp/ddl/<dataset>/<table>.sql
        ```

        `apply-ddl` runs the file only in the project of the development
        environment in `gcp/environments.yaml` (`development: true` and not
        `reference: true`), and only schema-only `CREATE [OR REPLACE] TABLE` and
        `DROP TABLE` statements. Never run these files with `bq query` or
        another tool. If several development environments exist, ask the user
        which one to use and pass it as `--gcp-env <name>`. If
        `gcp-dama-tablemap` does not know `apply-ddl`, ask the user to rerun the
        `gcp-dama-tools` install command from `## Tool Bootstrap` in
        `gcp-da-migration-doctor`. When `apply-ddl` fails:

        -   An error that mentions `apply-ddl` is a refusal of the file: fix the
            file only to follow the rules above, never by adding a project to a
            table name.
        -   An error that mentions `gcp/environments.yaml` or a GCP environment
            is a refusal of the environment: stop and ask the user.
        -   Any other error, such as a missing dataset or a permission error
            from `bq`, comes from running the file: show it to the user and ask
            how to proceed, without editing the file.

        Never edit `gcp/environments.yaml`, `.env` or `.env.local`, or set the
        environment variables they reference, to make `apply-ddl` run: ask the
        user to correct the configuration.

        To drop and re-create a development table when its schema changes, first
        tell the user which table you will drop, because dropping deletes its
        data, and stop for their explicit approval. Then write a file that holds
        only `DROP TABLE IF EXISTS <dataset>.<table>;` under
        `.tmp/<scope>/<slug>/` (`artifact_layout.md`), never under `gcp/ddl/`,
        whose files CI/CD applies to every environment. Run it with `apply-ddl`,
        delete it, and run the table's DDL file again. If the table held seeded
        test data, seed it again (`gcp-am-prepare-test-data`) before any
        validation that reads it.
    -   Translate the notebooks, Python files, SQL queries, and jobs that
        populate the relation using the specialized `gcp-am-*` translation
        skills (saving translated workspace code under `gcp/code/<workspace>/`,
        intermediate DAG skeletons under `.tmp/<scope>/<slug>/`, and generated
        Cloud Composer Airflow DAGs at `gcp/composer/dags/<dag_id>.py`):
        -   **BigQuery SQL + `dbt-bigquery` Target
            (`gcp-am-transpile-dbx-to-bq`)**: When transpiling Databricks
            PySpark notebooks (`.ipynb`), Python scripts (`.py`), or Spark SQL
            (`.sql`) ELT pipelines into native BigQuery SQL and `dbt-bigquery`
            models with unit tests, delegate to `gcp-am-transpile-dbx-to-bq`.
        -   **Dataproc Serverless PySpark Target (`gcp-am-migrate-dbx-notebooks`
            / `gcp-am-migrate-dbx-jupyter-notebook` /
            `gcp-am-migrate-dbx-python-file`)**: When migrating notebooks or
            Python scripts to PySpark on Dataproc Serverless (including
            workloads reading from external JDBC/REST/streaming sources),
            delegate to the Dataproc notebook/script migration skills and
            `gcp-am-translate-dbx-jobs` for Composer Airflow DAGs.
    -   Validate data equality using `gcp-am-prepare-test-data` and
        `gcp-bqms-validation`.
    -   Update `migration/relations-status.json` and log the state change to
        `gcp-am-action-ledger`.
    -   If a Phase 3 translation skill uncovers a new limitation not caught
        during Phase 2 preflight—or resolves an earlier `OPEN` warning to
        `MITIGATED`—ensure it is logged under `--data.warnings` in
        `gcp-am-action-ledger` first, deduplicate across in-scope artifacts by
        `(artifact, category, limitation)` using latest-entry-wins, and update
        the `## Warnings` table in `migration/docs/<scope>/<slug>.plan.md` and
        the conversation (`HIGH` or `MEDIUM` warnings must be highlighted
        immediately).
    -   Mark the corresponding `[x]` checkbox in
        `migration/docs/<scope>/<slug>.plan.md`.

## 5. Migrating a Pipeline, Job, or Stored Procedure

When the user asks to migrate a **pipeline, scheduled job, stored procedure, or
multi-table workflow**:

1.  Identify all input (Bronze) and output (Silver/Gold) relations of the
    component.
2.  Trace backward from every output relation using the lineage process in
    Section 2 to build a single, unified migration plan
    (`migration/docs/<scope>/<slug>.plan.md`) covering all tables, code files,
    and jobs.
3.  After user approval, execute and validate the unified DAG from sources to
    final output relations, generating the Cloud Composer Airflow DAG at
    `gcp/composer/dags/<dag_id>.py` for any Databricks job in scope.

## 6. Mandatory Pipeline Migration Reports

Whenever you complete a pipeline migration, you must generate a final report
artifact in the user's workspace at `migration/docs/<scope>/<slug>.report.md`
(same `<scope>` and `<slug>` as the plan) containing:

-   **Overview**: Target pipeline name, source and target environments, and
    target GCP project details.
-   **Pipeline Architecture & Lineage**: A Mermaid diagram illustrating the
    end-to-end DAG lineage across Bronze, Silver, and Gold relations.
-   **Code Translation & Artifacts**: A table listing every migrated notebook,
    Python script, and DAG file, its local path, and its key code changes.
-   **Environment & Table Mappings**: A table listing all migrated tables with
    their source FQN, target BigQuery FQN, schema summary, and validated row
    counts.
-   **Verification & Data Quality Audits**: Composer/Dataproc execution details
    and `gcp-bqms-validation` comparison results.
-   **Warnings (Unsupported Features & Limitations)**: A `## Warnings` section
    rendered directly 1:1 from the `--data.warnings` entries collected across
    all in-scope artifacts in the Action Ledger and deduplicated by
    `(artifact, category, limitation)` (latest-entry-wins) per
    `warning_propagation.md`, including each warning's latest `status` (`OPEN`
    for items still requiring manual post-migration work vs. `MITIGATED` for
    items handled during migration), or explicitly stating none were detected.
-   **Challenges & Resolutions**: Notable translation workarounds or schema
    adjustments applied.
-   **Run History**: The `## Run history` table defined in `artifact_layout.md`.

Before overwriting an existing report, carry forward still-relevant items as
specified in `artifact_layout.md` (Migration Reports).

If the migrated pipeline comprises Databricks jobs, keep a single report with a
`## Job: <job_name>` section per job (see `artifact_layout.md`); do not write
separate per-job report files. If the pipeline is a single Databricks job and
nothing else, use the `databricks-migration` job migration report template
directly instead of the sections above (see `artifact_layout.md`, Migration
Reports).
