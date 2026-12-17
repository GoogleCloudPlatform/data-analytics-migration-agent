# Migration Warning Propagation & Highlighting Standards

## Contents

-   [1. Capture and Classify Unsupported Features and Limitations](#1-capture-and-classify-unsupported-features-and-limitations)
-   [2. Canonical Warning Schema, Leaf Return, and Action Ledger Persistence](#2-canonical-warning-schema-leaf-return-and-action-ledger-persistence)
-   [3. Orchestrator Collection, Deduplication, and Dual Surfacing](#3-orchestrator-collection-deduplication-and-dual-surfacing)

## 1. Capture and Classify Unsupported Features and Limitations

Whenever any skill or Python CLI script (`gcp-dama-*`, `dbx-dump`,
`python-datagen`, or `gcp_spark_utils`) encounters an unsupported feature,
dialect/syntax incompatibility, data type or schema mismatch, proprietary SQL
extension, skipped workspace object, `-- MANUAL REVIEW` marker, or **emits a
Python `Warning:` / `WARNING:` / `logging.warning` / `warnings.warn` message to
`stderr` (even when the command exits with code `0`)** during discovery,
planning, or translation, classify it by **Severity** and **Category**. All
specific constructs quoted below are **illustrative, non-exhaustive
examples**—do not limit detection only to those items; evaluate and surface
*any* unsupported feature, semantic trade-off, or limitation against these
general definitions:

*   **Severity (`severity`)** *(illustrative, non-exhaustive examples per
    severity)*:
    *   `HIGH`: Cannot be auto-migrated safely; requires manual code
        refactoring, external packaging, or user redesign (e.g., `%scala`/`%r`
        cells in PySpark jobs, unimplemented `dbutils.fs.mount()`, standalone
        `ALTER TABLE ... SET NOT NULL` marked `-- MANUAL REVIEW`, uncovered HOFs
        or Delta Time Travel queries, `SPARK_JAR_TASK` without source,
        unsupported Quartz cron `L`/`W`/`#` modifiers).
    *   `MEDIUM`: Automatically migrated, but introduces a semantic, constraint,
        or data-fidelity trade-off requiring user review (e.g.,
        `DECIMAL(p>38, s>9)` precision drop via `DROP_PRECISION`, `MAP<K,V>`
        converted to `ARRAY<STRUCT<key, value>>`, omitted BigQuery `CHECK` or
        enforced `PRIMARY KEY`/`FOREIGN KEY` constraints, stripped Delta
        `OPTIMIZE`/`VACUUM` statements, Quartz cron non-zero seconds rounded to
        minute boundary, stripped `run_as` job settings).
    *   `LOW`: Automatically adapted with physical storage, layout, or namespace
        changes only—no impact on query logic or data accuracy (e.g., extra
        partition column demoted to BigQuery clustering, clustering truncated to
        4 columns, 3-level Unity Catalog namespace mapped to 2-level Spark
        `DeltaCatalog`, skipped non-code files).
*   **Category (`category`)** *(illustrative, non-exhaustive examples per
    category)*:
    *   `DIALECT_SYNTAX_INCOMPATIBILITY`: Any source query syntax, operator,
        built-in/generator/higher-order function, collation, or identifier
        resolution rule that differs syntactically or semantically from target
        GCP SQL/Spark dialects (e.g., `LATERAL VIEW explode`, lambda HOFs such
        as `transform`, `aggregate`, `exists`, `zip_with`, collation clauses, or
        3-level vs. 2-level namespace differences).
    *   `DATA_TYPE_SCHEMA_MISMATCH`: Any lossy, widened, or reshaped column
        type, unsupported DDL constraint or value generator, table governance
        policy, or physical layout limit on the target engine (e.g., `DECIMAL`
        widening/truncation, `MAP`, `UNIONTYPE`, `NULL` array elements, omitted
        `CHECK`/`IDENTITY` or enforced PK/FK constraints, standalone
        `SET NOT NULL`, row filters/column masks, or BigQuery
        partitioning/clustering limits).
    *   `PROPRIETARY_SQL_EXTENSION`: Any vendor- or storage-format-specific
        DDL/DML command, table property, or storage feature with no direct 1:1
        equivalent in the target GCP engine (e.g., Databricks/Delta Lake
        `OPTIMIZE ... ZORDER BY`, `VACUUM`, `VERSION AS OF` / `TIMESTAMP AS OF`
        time travel, `table_changes()`, `COPY INTO`, `CLONE`, `CLUSTER BY`,
        `TBLPROPERTIES ('delta.*')`).
    *   `UNSUPPORTED_RUNTIME_FEATURE`: Any source execution language, notebook
        magic, proprietary SDK/runtime API, streaming/pipeline framework, task
        type, or scheduler feature not natively supported in the target GCP
        runtime (e.g., non-Python `%scala`/`%r` cells, unimplemented
        `dbutils.fs` mount/cache APIs, unsupported job task types such as
        `UNKNOWN_TASK`, `SPARK_JAR_TASK`, `RUN_JOB_TASK`, or unsupported Quartz
        cron schedule modifiers).
    *   `ENVIRONMENT_DEPENDENCY`: Any external library, cluster/init-script
        configuration, shared notebook state, identity/credential binding, or
        workspace/filesystem asset requiring external provisioning in GCP (e.g.,
        in-notebook `%pip`/`%conda` magics requiring external packaging, `%run`
        shared global variable mutations, stripped `run_as_*` job identities, or
        skipped workspace/DBFS files).

## 2. Canonical Warning Schema, Leaf Return, and Action Ledger Persistence

*   **Leaf Translation Skills (`gcp-am-translate-sql`,
    `gcp-am-translate-python-code-unit-dbx`,
    `gcp-am-map-proprietary-code-dbx`)**: Do not write to the Action Ledger or
    plan files directly; instead, return a `warnings` list in `## Outcomes`
    formatted with the single canonical 6-field schema (`severity`, `category`,
    `artifact`, `limitation`, `mitigation`, `status`, where `status` is `"OPEN"`
    when manual post-migration work is still required or `"MITIGATED"` when
    handled automatically during migration).
*   **File/DAG Wrapper & Orchestrator Skills (`gcp-am-migrate-dbx-*`,
    `gcp-am-translate-dbx-jobs`, `databricks-migration`, `gcp-da-migration`)**:
    Log each warning once against its owning `--artifact` so nested wrappers do
    not write duplicate ledger entries:

    *   Single-file skills (`gcp-am-migrate-dbx-jupyter-notebook`,
        `gcp-am-migrate-dbx-python-file`) persist the `warnings` returned by
        leaf skills for that file (`SOURCE_PATH`) via `gcp-am-action-ledger`
        (`--command="log_action"`) under `--data.warnings`, and return the
        `warnings` list in `## Outcomes`. They log any `bqms` workflow metadata
        that `gcp-am-translate-sql` returns for Snowflake SQL in the same entry
        under `--data.bqms`.
    *   Batch/DAG wrapper skills (`gcp-am-migrate-dbx-notebooks`,
        `gcp-am-translate-dbx-jobs`) do **not** re-log child file warnings that
        were already logged by the single-file skills; they only log their own
        artifact-level warnings (such as skipped non-code workspace files in
        `migrate-dbx-notebooks`, or DAG/schedule-level warnings on the source
        Databricks job definition, `JOB_DEFINITION_PATH`, in
        `translate-dbx-jobs`) under `--data.warnings`, while returning the
        combined deduplicated `warnings` list in `## Outcomes` to the
        orchestrator:

    ```json
    {
      "warnings": [
        {
          "severity": "LOW",
          "category": "DATA_TYPE_SCHEMA_MISMATCH",
          "artifact": "agentic_migration_1.bronze.orders",
          "limitation": "Multi-column partitioning (order_date, region) exceeds BigQuery 1-column partition limit",
          "mitigation": "Kept 'order_date' as partition column; demoted 'region' to BigQuery clustering column",
          "status": "MITIGATED"
        }
      ]
    }
    ```

## 3. Orchestrator Collection, Deduplication, and Dual Surfacing

*   **Cross-Artifact Collection & Deduplication
    (`(artifact, category, limitation)` with Latest-Entry-Wins)**:
    *   **How Orchestrators Collect Warnings Across Artifacts**: Because the
        Action Ledger stores entries per artifact, orchestrator skills
        (`gcp-da-migration` and `databricks-migration`) collect
        `--data.warnings` across all in-scope artifacts (table mappings,
        notebooks/scripts, and source Databricks job definitions) by querying
        `gcp-dama-action-ledger --command="get_history"` for each in-scope
        artifact (or reading
        `<project_root>/action_ledger/<in-scope-artifact>/*.jsonl` in
        chronological `timestamp` order) combined with any `warnings` returned
        in `## Outcomes` during the current pass.
    *   **Warning Key & Latest-Entry-Wins**: Each warning is uniquely identified
        by the key tuple `(artifact, category, limitation)`. Because the ledger
        is append-only, when multiple entries share the same
        `(artifact, category, limitation)` key, **the latest entry by
        `timestamp` wins** (for example, a Phase 3 entry with
        `status: "MITIGATED"` and an updated `mitigation` supersedes an earlier
        Phase 2 preflight entry with `status: "OPEN"`).
*   **Direct 1:1 Rendering Rule (Orchestrators Only)**: Orchestrator skills
    (`gcp-da-migration` and `databricks-migration`) own the plan and report
    files. Always ensure warnings are logged to `--data.warnings` in
    `gcp-am-action-ledger` first, deduplicate across in-scope artifacts by
    `(artifact, category, limitation)` using latest-entry-wins, and then render
    the Markdown warning table directly 1:1 from those deduplicated
    `--data.warnings` entries using the exact same 6 fields as columns
    (`| Severity | Category | Artifact | Limitation | Mitigation | Status |`).
    Never re-classify `severity`, `category`, or `status` between the Action
    Ledger and the rendered tables.
*   **Plan & Final Report Artifacts**: Always include a top-level `## Warnings`
    section immediately after `## Summary` in the pipeline plan
    (`migration/docs/<scope>/<slug>.plan.md`) and in the pipeline report
    (`migration/docs/<scope>/<slug>.report.md`, see `artifact_layout.md`)
    rendered from the deduplicated `--data.warnings` entries across all in-scope
    artifacts, reflecting any new entries or `status` transitions (`OPEN` ->
    `MITIGATED`) logged during Phase 3 execution.
*   **Agent Conversation**: At the Staged Approval Gate (and whenever a new
    `HIGH` or `MEDIUM` warning is logged during execution), prominently render a
    `### ⚠️ Warnings (Unsupported Features & Limitations)` section directly in
    the chat conversation from the same deduplicated `--data.warnings` entries
    before asking the user to proceed. If no warnings exist, explicitly state in
    the plan, conversation, and final report that no unsupported features or
    limitations were detected.
