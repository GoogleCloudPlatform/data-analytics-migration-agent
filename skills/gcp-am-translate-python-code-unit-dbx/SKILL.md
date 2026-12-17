---
name: gcp-am-translate-python-code-unit-dbx
description: >-
  Translates a single unit of Python code (notebook cell or script snippet) from Databricks to GCP PySpark,
  including Snowflake I/O (Spark Snowflake connector, JDBC, snowflake.connector, and Utils.runQuery) rewritten
  to the Spark BigQuery connector and the BigQuery client.
  Use when translating an individual Databricks Python or PySpark code block or notebook cell to GCP PySpark,
  including ones that read or write Snowflake.
  Don't use for migrating whole Python files or Jupyter notebooks end-to-end (use gcp-am-migrate-dbx-python-file
  or gcp-am-migrate-dbx-jupyter-notebook), transpiling PySpark into BigQuery SQL or dbt models (use
  gcp-am-transpile-dbx-to-bq), translating standalone SQL queries (use gcp-am-translate-sql), translating
  Databricks workflow jobs into Airflow DAGs (use gcp-am-translate-dbx-jobs), or mapping isolated Databricks
  runtime APIs and magic commands without Spark/I/O translation (use gcp-am-map-proprietary-code-dbx).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# gcp-am-translate-python-code-unit-dbx

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Operational Rules

*   Read `../gcp-da-migration/references/warning_propagation.md`.
*   While running this skill, read only the workspace files that the code unit
    references, the caller passes, or the steps below name, including files that
    a skill or reference a step sends you to tells you to read (a targeted
    search for such a file is fine); don't sweep the workspace (`find .`,
    `ls -R`) or open other notes, docs, archives, or `source/` dumps.

## Dependencies

*   `gcp-am-map-proprietary-code-dbx` (for proprietary runtime APIs and magic
    commands like `dbutils.notebook.run`, `dbutils.notebook.exit`,
    `dbutils.widgets`, `%run`, `%md`, `%sql`, `%fs`)
*   `gcp-am-map-tables` (only to build mappings, pick a namespace, resolve
    repeated `targetName`s, or handle a `gcp-dama-tablemap` error other than
    `command not found` or `No mapping found`; Step 3 gives the `find` and `get`
    calls)
*   `gcp-am-translate-sql` (for translating embedded SQL queries)

## Inputs

*   **`CODE_UNIT`**: A string containing the Python code unit (a cell's content
    or a file snippet).
*   **`METADATA`**: Metadata regarding the context (e.g., cell type, notebook
    source path, target GCP path).
*   **`ANSI_MODE` (`ansi_enabled`)**: Optional boolean flag indicating whether
    the source Spark runtime has ANSI mode enabled
    (`spark.sql.ansi.enabled = true` vs `false`), determined via the 4-tier
    precedence rule in `databricks-tools` (§4 Determining ANSI Mode).

## Instructions

0.  **Verify Inputs & Prerequisites**:

    *   If `CODE_UNIT` is empty or whitespace-only, return it unchanged with no
        warnings.
    *   Use `METADATA` (when provided) to distinguish a notebook cell from a
        script snippet or native Airflow `PythonOperator` / `@task` target; do
        not halt if `source path` or `cell type` is omitted.
    *   If `ANSI_MODE` is unset, resolve it via `databricks-tools` (§4
        Determining ANSI Mode) before translating Spark SQL expressions
        (`spark.sql(...)`, `%sql`, or Spark SQL strings).

1.  **Analyze and Delegate Proprietary Code**:

    *   Whenever you encounter proprietary Databricks code or magic commands
        (such as `%run`, `dbutils.notebook.run`, `dbutils.notebook.exit`,
        `dbutils.widgets`), delegate to `gcp-am-map-proprietary-code-dbx` to
        translate them into in-process dynamic scope execution supported by
        `gcp_spark_utils`.
    *   For `%run <path>`, apply Modular Python Refactoring: extract the
        referenced notebook into a clean `.py` module, refactor global variable
        mutations, and replace `%run` with explicit Python `import` statements.

2.  **Refactor Databricks Imports & Emulation**:

    *   Identify explicit imports from proprietary Databricks packages (e.g.,
        `dbruntime`, `dbutils`).
    *   **Remove** proprietary `dbutils` imports. If the translated code no
        longer references `dbutils`, don't add any `gcp_spark_utils` import.
        Otherwise, whether it needs `from gcp_spark_utils import dbutils`
        depends on where it runs (see `gcp-am-map-proprietary-code-dbx`, section
        2):
        *   By default (Dataproc Serverless PySpark scripts, whose job templates
            set `GCP_SPARK_UTILS_AUTO_INIT=1`), don't add it or other
            initialization code: `gcp_spark_utils` defines `dbutils` at startup.
        *   When `METADATA` targets a native Airflow `PythonOperator` or
            `@task`, or the code otherwise runs without that variable, add it
            with the other imports only if the translated code still references
            `dbutils`.
        *   For a notebook cell, don't add it:
            `gcp-am-migrate-dbx-jupyter-notebook` adds one first cell when the
            translated notebook references `dbutils`.
    *   `gcp_spark_utils` never defines `spark` (its startup hook defines only
        `dbutils`), and Dataproc Serverless batches don't predefine `spark`
        either; only `dbutils.notebook.run` passes its child script an isolated
        `spark` in its global namespace. When a script that Dataproc runs (a
        batch entry point or a `dbutils.notebook.run` child, not a notebook
        cell) uses `spark` without assigning it, add this once after its
        imports, with no other builder options (`gcp-da-hosted-spark` owns batch
        properties):

        ```python
        from pyspark.sql import SparkSession

        # dbutils.notebook.run injects an isolated spark; fall back for batch runs.
        spark = globals().get("spark") or SparkSession.builder.getOrCreate()
        ```

        `globals().get("spark")` preserves a child's isolated session, which a
        bare `getOrCreate()` or `SparkSession.getActiveSession()` in classic
        PySpark would replace with the parent's. If a `dbutils.notebook.run`
        child script already contains a bare
        `spark = SparkSession.builder.getOrCreate()`, guard it with
        `globals().get("spark") or ...` in the same way. Modules that other
        scripts import (for example ones extracted from `%run`) take `spark` as
        an argument instead of creating a session when imported. This step and
        `gcp-am-map-proprietary-code-dbx` cover everything translated code uses
        from `gcp_spark_utils`, so don't inspect its installed package, wheels,
        or zips.
    *   `FileInfo` and `MountInfo` tuples are defined in the
        `gcp_spark_utils.fs` module. If you see explicit imports for these from
        Databricks proprietary libraries, **replace** them with
        `from gcp_spark_utils.fs import FileInfo, MountInfo`.
    *   **`dbutils.jobs.taskValues` Translation**: By default (for Dataproc
        Serverless PySpark scripts), retain `dbutils.jobs.taskValues` calls so
        `gcp_spark_utils.jobs` emulates them via GCS state persistence. Only
        when `METADATA` explicitly targets a native Airflow `PythonOperator` or
        `@task`, refactor `dbutils.jobs.taskValues.set(key, value)` to
        `ti.xcom_push(key=key, value=value)` and
        `dbutils.jobs.taskValues.get(...)` to `ti.xcom_pull(...)`.
    *   `SecretMetadata` tuples are defined in the `gcp_spark_utils.secrets`
        module. If you see explicit imports for these from Databricks
        proprietary libraries, **replace** them with
        `from gcp_spark_utils.secrets import SecretMetadata`.
    *   `dbutils.secrets` operations (`dbutils.secrets.get(...)`,
        `dbutils.secrets.getBytes(...)`, `dbutils.secrets.list(...)`) are
        supported directly via the `dbutils` emulation layer. Do not rewrite
        them into verbose Secret Manager client boilerplate unless explicitly
        requested.
    *   **`dbutils.widgets` CLI Batch Argument Auto-Population**: `dbutils`
        automatically parses `--key value` and `--key=value` CLI batch arguments
        from `sys.argv[1:]` into the baseline widget context so task parameters
        passed via `pyspark_batch.args` override `dbutils.widgets.text(...)`
        defaults out of the box. Do **not** inject manual `sys.argv` parsing
        boilerplate into translated scripts.
    *   **Environment-Agnostic Mapping Loading**: `dbutils` loads
        `fs-mappings.json` on first use from runtime configuration (see
        `gcp-am-map-proprietary-code-dbx`, section 2). Do **not** add
        mapping-loading calls, hardcode environment-specific `gs://` bucket URIs
        in translated scripts, or emit `ENVIRONMENT_DEPENDENCY` warnings for
        `fs-mappings.json`.

3.  **Map Tables and Resolve Database Engine via `gcp-dama-tablemap`**:

    *   Identify all table references within the Python code (e.g.
        `spark.table(...)`, `spark.read.table(...)`,
        `df.write.saveAsTable(...)`, `df.write.insertInto(...)`,
        `df.write.format("bigquery").save(...)`).
    *   Query compiled table mapping payloads using `gcp-dama-tablemap` (if
        `gcp-dama-tablemap` returns `command not found`, follow the
        `## Tool Bootstrap` instructions in `gcp-da-migration-doctor` to install
        the migration CLIs):

        ```bash
        # Prints JSON objects: technology, namespace, sourceName, targetName
        gcp-dama-tablemap find <table_name> --technology databricks

        # Prints the tables.yaml mapping of the source table
        gcp-dama-tablemap get <source_fqn> --technology databricks
        ```
    *   Run the commands from the migration project root (they read `mappings/`
        there). If `get` reports that the FQN exists in several namespaces, add
        `--namespace <namespace>` of the workspace or metastore that owns the
        code (see "Getting a Mapping" in `gcp-am-map-tables`).
    *   If `mappings/` does not exist, or still has the old `mappings/config/`
        layout, run `gcp-dama-tablemap build --technology databricks` first (see
        `gcp-am-map-tables`).
    *   **Snowflake Spark and Python I/O**: When Snowflake signals are detected
        (`format("snowflake")` or `format("net.snowflake.spark.snowflake")`,
        `snowflake.connector`, `Utils.runQuery`, `jdbc:snowflake://`, or
        `sfURL`/`sfDatabase`/`sfSchema` options), load
        `references/snowflake_spark_io.md` and resolve Snowflake tables with
        `gcp-dama-tablemap get <DB.SCHEMA.TABLE> --technology snowflake` (adding
        `--namespace <ns>` if the FQN exists in multiple namespaces).
    *   **Engine Targets** (from `targetFormat` and `targetArchitecture` in the
        `gcp-dama-tablemap get` output):

        *   **Dataproc / Spark Delta tables** (`targetFormat: delta`): Map the
            3-tier source FQN (`<catalog>.<schema>.<table>`) to a 2-tier Spark
            catalog reference (`<target_schema>.<target_relation>`, e.g.
            `spark.table("silver.slv_orders")`).
        *   **BigLake / Lakehouse Iceberg tables** (`targetFormat: iceberg`):

            *   **Cluster config**: Do not emit Spark session catalog,
                extension, or package configuration inside translated units;
                Dataproc batch properties for Iceberg targets are owned by
                `gcp-da-hosted-spark`.
            *   **Target identifier & reads**: Keep the 3-part
                `<catalog>.<namespace>.<table>` identifier from `targetName` in
                `gcp-dama-tablemap get` verbatim (per-environment catalog
                binding is handled in batch properties via
                `gcp-da-hosted-spark`). Wrap `<catalog>` in backticks whenever
                it contains hyphens (e.g. ``"`my-catalog`.silver.slv_orders"``)
                in `spark.table(...)`, `spark.read.table(...)`,
                `spark.sql(...)`, and `df.writeTo(...)`; unquoted hyphenated
                catalogs fail with `ParseException: [INVALID_IDENTIFIER]`. Strip
                `.format("delta")` on reads (`spark.table(...)` /
                `spark.read.table(...)`) and keep reads on Spark rather than
                rewriting them to `.format("bigquery")`. For `spark.sql(...)` /
                `%sql` strings referencing Iceberg targets, delegate SQL dialect
                translation via Step 4 (passing `Dataproc PySpark / Delta Lake`
                as `Target Engine`), then enforce the backticked 3-part
                `targetName` and `OPTIMIZE` rules here (overriding 2-level Spark
                SQL catalog stripping).
            *   **Writes & DML**: Rewrite Delta-only DML APIs
                (`DeltaTable.forName(...).merge/update/delete`) to Spark SQL
                `MERGE INTO`, `UPDATE`, or `DELETE` against the backticked
                3-part FQN (`IcebergSparkSessionExtensions` auto-loads on
                Dataproc Serverless 2.3.10+); bind runtime Python scalar values
                with `:name` placeholders and
                `spark.sql(..., args={"name": value})` (never inside quotes;
                keep table and column identifiers backtick-quoted), and strip
                unused `delta` / `delta.tables` imports when all `DeltaTable`
                usages are rewritten and no `targetFormat: delta` targets remain
                in the unit (otherwise `gcp-da-hosted-spark` omits
                `io.delta:delta-spark_*` and startup fails with
                `ModuleNotFoundError`). Strip `.format("delta")`, rename any
                `df` columns where `columns[].sourceName` != `targetName` to
                `targetName` (updating filter column references to `targetName`)
                before name-matched writes, and map writes to
                `df.writeTo("<fqn>")` on the backticked 3-part FQN (never map
                `replaceWhere` or dynamic overwrite to `.createOrReplace()` or
                `.overwrite(F.lit(True))`):

                Source write pattern                       | `df.writeTo("<fqn>")` mapping
                :----------------------------------------- | :----------------------------
                `mode("append")`                           | `.append()`
                `insertInto(<table>, overwrite=...)`       | Align positionally with `df = df.toDF(*target_cols)` (`target_cols` = `columns[].targetName` order from `gcp-dama-tablemap get`). Explicit `overwrite=False` overrides `.mode("overwrite")` -> `.append()`; `overwrite=True` or `overwrite=None` with `.mode("overwrite")` -> `.overwritePartitions()` if dynamic `partitionOverwriteMode` is active else `.overwrite(F.lit(True))`; otherwise `.append()`.
                `.option("replaceWhere", "<pred>")`        | `.overwrite(F.expr("<pred>"))` (or `F.col(...)`; use Spark SQL `DELETE` + `INSERT` only if unexpressible as a DataFrame filter, noting two non-atomic commits)
                Dynamic `partitionOverwriteMode` overwrite | `.overwritePartitions()`
                Full `mode("overwrite")` on existing table | `.overwrite(F.lit(True))`
                `saveAsTable` creating a new table         | `.partitionedBy(...)` (target names from `sourcePartitioningColumns` mapped via `columns[].targetName`) + `.create()` (`errorifexists`/default) or `.createOrReplace()` (`mode("overwrite")`)

            *   **Options & maintenance**: Strip `mergeSchema` /
                `overwriteSchema`; if schema evolution is required, mark the
                `df.writeTo(...)` call with `# MANUAL REVIEW:` and emit a `HIGH`
                warning (`status: "OPEN"`, `DATA_TYPE_SCHEMA_MISMATCH`). Rewrite
                `OPTIMIZE` to:

                ```python
                spark.sql("CALL `<catalog>`.system.rewrite_data_files(table => '<namespace>.<table>')")
                ```

                For `OPTIMIZE ... ZORDER BY`, keep this compaction call and mark
                the dropped `ZORDER` with `# MANUAL REVIEW:`; comment out
                `VACUUM` with `# MANUAL REVIEW:`. Emit a `MEDIUM`
                `PROPRIETARY_SQL_EXTENSION` warning (`status: "OPEN"`) for
                dropped `ZORDER` or `VACUUM`.
        *   **BigQuery tables via Spark BigQuery connector**
            (`targetFormat: bigquery`, or omitted on a `bq_native` mapping):

            *   **Target table identifier (project rule)**: Use
                `<project>.<dataset>.<table>` from `targetName` with the
                development GCP project in place of the reference project,
                because translated code runs and is checked in the development
                environment. Do the same wherever this unit names the reference
                project: Step 4 SQL, `bigquery.Client(project=...)`, and staging
                table identifiers. Never rewrite projects of unrelated shared or
                public datasets. Resolve the development project from the
                development entry of `gcp/environments.yaml`
                (`development: true` without `reference: true`): its `project`,
                or `bqms.project` if `project` is omitted. Only if that value
                contains a `${...}` variable, resolve it as
                `../gcp-da-migration/references/environments.md` §3 describes.
                If several development entries exist, use the one named for this
                session, else ask the user (or report the ambiguity to the
                caller if running as a subagent). Fall back to the user's prompt
                or `gcp/<dev_env>/instructions.md` when `gcp/environments.yaml`
                is absent or its development entry sets neither project field;
                stop and report if no development project is available. Pass the
                identifier unquoted without backticks to
                `.option("table", "<project>.<dataset>.<table>")` or
                `.save("<project>.<dataset>.<table>")`, because the connector
                rejects backtick-wrapped identifiers with
                `Invalid resource name`.
            *   **Reads**: Rewrite `spark.table(...)` and
                `spark.read.table(...)` to
                `spark.read.format("bigquery").option("table",
                "<project>.<dataset>.<table>").option("enableReadSessionCaching",
                "false").load()`, because the connector caches Storage Read API
                sessions JVM-wide for 5 minutes per table, columns, and filter
                and never invalidates them on writes.
            *   **Writes — core invariants (consistent with
                `gcp/ddl/<dataset>/<table>.sql`)**:

                *   Rewrite `df.write...[saveAsTable|insertInto](...)` and
                    `.format("delta")` table writes to
                    `df.write.format("bigquery")`.
                *   Strip `.partitionBy(...)`, `.bucketBy(...)`, `.sortBy(...)`,
                    and `.clusterBy(...)`: `.partitionBy(...)` partitions staged
                    GCS files rather than declaring BigQuery partitioning.
                    Derive `clusteredFields` (comma-joined in exact list order,
                    no spaces, max 4 cols) and partitioning options solely from
                    `targetClusteringColumns` and `targetPartitioningColumns` in
                    `gcp-dama-tablemap get`, checking the partition column's
                    `columns[].targetType.name` (`DATE`/`TIMESTAMP`/`DATETIME`
                    -> `partitionField` + `partitionType="DAY"`, or
                    `HOUR`/`MONTH`/`YEAR` matching `gcp/ddl/`; `INT64` ->
                    `references/bigquery_spark_writes.md` for range partitioning
                    and `CLUSTER BY` fallback).
                *   Pass `.option("writeMethod", "indirect")`, bare
                    `.option("temporaryGcsBucket", "<temp_gcs_bucket>")` (no
                    `gs://`), and `.option("enableListInference", "true")`
                    (no-op without arrays; keep default Parquet
                    `intermediateFormat` because `avro` fails on Dataproc
                    Serverless 2.3) whenever `mode("overwrite")`, any
                    partitioning/clustering option, or an identity column
                    (`columns[].identity`; omit `GENERATED ALWAYS` identity
                    columns from the DataFrame schema) is present, because
                    `writeMethod="direct"` does not support partitioning load
                    options, atomic `WRITE_TRUNCATE`, or Storage Write API
                    writes to identity-column tables. For unpartitioned,
                    unclustered `append` writes without `columns[].identity`,
                    default to `.option("writeMethod", "direct")` without
                    `temporaryGcsBucket` to avoid GCS staging overhead.
                *   Fill `<temp_gcs_bucket>` with the bare name (no `gs://`
                    scheme or `/prefix` path) of a development bucket labeled
                    temporary or Dataproc/Spark staging, the kind
                    `gcp-am-translate-dbx-jobs` uses for `TEMP_GCS_BUCKET`:

                    1.  Look only in the user's prompt, then
                        `gcp/<dev_env>/instructions.md` (and literal dev buckets
                        in files it explicitly points to under
                        `gcp/infrastructure/`). A Dataproc staging bucket that
                        also holds code dependencies is fine.
                    2.  Never pick any other bucket, such as a validation, BQMS,
                        source, landing, or code-only bucket: the connector
                        writes at the bucket root as the Dataproc service
                        account, which such buckets may not allow, and BigQuery
                        can reject loads from a bucket in another location.
                    3.  If no bucket fits: when this session runs the code, ask
                        the user (or report the missing bucket to the caller if
                        running as a subagent); otherwise keep the
                        `<temp_gcs_bucket>` placeholder, mark that line with
                        `# MANUAL REVIEW:`, and emit a `HIGH`
                        `ENVIRONMENT_DEPENDENCY` warning (`status: "OPEN"`).

                *   Never translate `.option("replaceWhere", ...)` or dynamic
                    partition overwrite (`partitionOverwriteMode` set to
                    `dynamic` in session config or via `.option(...)` on an
                    overwrite of a partitioned table) to plain
                    `.mode("overwrite")`, which truncates the entire BigQuery
                    table.
                *   **Before translating BigQuery writes involving `insertInto`,
                    generated columns (`columns[].generated`), column renames
                    (`sourceName` != `targetName`), `INT64` partitioning,
                    `replaceWhere`, or dynamic partition overwrites, or any code
                    unit setting session-level
                    `spark.sql.sources.partitionOverwriteMode`, read
                    `references/bigquery_spark_writes.md`.**

            *   **Handover warning**: If the translated unit contains the
                development project or a development bucket, return one `MEDIUM`
                `ENVIRONMENT_DEPENDENCY` warning (`status: "OPEN"`) for the
                unit, because the script reaches other environments only through
                the customer's CI/CD. Name each such value in `limitation`, and
                in `mitigation` say what replaces it outside development: the
                reference project from `targetName`, and `<prod_temp_bucket>`
                for CI/CD to fill in.

4.  **Translate Embedded SQL**:

    *   For embedded SQL statements (e.g., in `spark.sql(...)`, `%sql` magic
        cells, or SQL query strings), delegate to `gcp-am-translate-sql`
        (passing `ansi_enabled`, resolving table references and engine dialects
        via `gcp-dama-tablemap`, and passing `Dataproc PySpark / Delta Lake` as
        `Target Engine` for `targetFormat: iceberg` tables).
    *   Replace the embedded SQL with the translated BigQuery / PySpark SQL
        dialect (for `targetFormat: iceberg` tables, apply the Step 3 Iceberg
        SQL overrides; for BigQuery targets, apply the Step 3 project rule).
    *   When SQL executed via `google.cloud.bigquery.Client` embeds runtime
        Python scalar values, bind them with `@name` placeholders and
        `job_config=bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("name",
        "<TYPE>", value)])` instead of string interpolation (single-quoted
        BigQuery literals reject raw newlines with `Unclosed string literal`,
        and quotes or backslashes break or inject SQL); never put `@name` inside
        quotes (build partial literals in SQL, e.g., `CONCAT('%', @prefix, '%')`
        instead of `'%{prefix}%'`); keep table and column identifiers
        interpolated in backticks.

5.  **Preserve Business Logic**:

    *   Modify only what is needed for GCP compatibility and `gcp_spark_utils`
        parity; do not alter business logic or refactor unrelated code.

6.  **Validate Translated Output (`validate -> fix -> retry`, max 3 attempts)**:

    *   Before returning `Outcomes`, validate the translated `CODE_UNIT` (never
        self-reporting completion when validation fails):
        1.  Verify valid Python syntax on the translated `CODE_UNIT` without
            leaving `__pycache__` or temp files (pass it to
            `python3 -I -m ast >/dev/null` via a single-quoted heredoc such as
            `python3 -I -m ast >/dev/null <<'PYEOF'` with a delimiter absent
            from `CODE_UNIT`, or stdin without shell expansion, dedenting
            indented snippets first; run
            `python3 -I -m ast -- '<shell-escaped target_file.py>' >/dev/null`
            (or pass the path without shell expansion) only if the translated
            file has already been written to disk), and check that no unmigrated
            `%` magic commands or proprietary `dbruntime`/`dbutils` imports
            remain. Comment out flagged `%scala`/`%r` blocks with
            `# MANUAL REVIEW:` and a `HIGH` `UNSUPPORTED_RUNTIME_FEATURE`
            warning instead of failing syntax validation.
        2.  Check Step 3–4 invariants: for BigQuery targets, the development
            project in every identifier that the Step 3 project rule covers
            (unquoted in connector options, backticked in SQL); bare
            `temporaryGcsBucket`; `@name` placeholders outside quotes; and
            partition-scoped overwrite handling per
            `references/bigquery_spark_writes.md` §4 (lowercase session
            `partitionOverwriteMode="dynamic"` removed, per-write uppercase
            `"DYNAMIC"` for eligible single-column matching-granularity targets,
            and transactional staging otherwise; never plain
            `.mode("overwrite")`). For Iceberg targets, full 3-part
            `<catalog>.<namespace>.<table>` preserved (never stripped to 2
            parts) with hyphenated `<catalog>` wrapped in backticks in
            `spark.table`, `spark.read.table`, `spark.sql`, and `df.writeTo`;
            reads kept on Spark (no `.format("bigquery")`); unused `delta` /
            `delta.tables` imports stripped when all `DeltaTable` usages are
            rewritten and no `targetFormat: delta` targets remain in the unit;
            and no `.createOrReplace()` or `.overwrite(F.lit(True))` where the
            source used `replaceWhere` or dynamic partition overwrite.
    *   If check 1 or 2 fails, fix the translated code unit and re-run
        validation, bounded to at most 3 `validate -> fix -> retry` attempts. If
        check 1 or a destructive partition-scoped overwrite violation (plain
        `.mode("overwrite")` on BigQuery, or `.createOrReplace()` /
        `.overwrite(F.lit(True))` on Iceberg, for `replaceWhere` or dynamic
        overwrite) still fails after 3 attempts, report the failure to the
        caller instead of returning a translated code unit. If any other check 2
        invariant still fails after 3 attempts, mark the affected call site with
        `# MANUAL REVIEW: ...` and add one canonical `HIGH` warning
        (`status: "OPEN"`, using the matching category from
        `../gcp-da-migration/references/warning_propagation.md`) per unresolved
        issue.
    *   **Aggregate and deduplicate warnings**: Unconditionally combine warnings
        from sub-skills, `gcp-dama-tablemap`, and this skill (including the Step
        3 handover warning, `sf_d_flag`, dynamic `USE` in
        `references/snowflake_spark_io.md`, and any unresolved check 2 warning
        above), deduplicating by `(artifact, category, limitation)` with
        latest-entry-wins per
        `../gcp-da-migration/references/warning_propagation.md`.

## Gotchas

*   **Omitting `clusteredFields` or partitioning options**: Load jobs that omit
    `clusteredFields` or `partitionField` options declared in `gcp/ddl/` fail
    with an incompatible layout error or create unpartitioned/unclustered
    tables; derive them from `gcp-dama-tablemap get` (Step 3 and
    `references/bigquery_spark_writes.md`).
*   **Keeping `.partitionBy(...)` or plain `.mode("overwrite")`**: Spark
    file-layout methods partition staged GCS files instead of BigQuery, plain
    `.mode("overwrite")` truncates the whole table on `replaceWhere` or dynamic
    overwrites, and lowercase session `partitionOverwriteMode="dynamic"` raises
    `IllegalArgumentException` (removing it requires per-write
    `.option("partitionOverwriteMode", "dynamic")` on any remaining non-BigQuery
    partitioned overwrites; see Step 3 and
    `references/bigquery_spark_writes.md`).
*   **`Invalid resource name`, `ParseException: [INVALID_IDENTIFIER]`, or
    `gs://` bucket errors**: Pass unquoted `project.dataset.table` (no
    backticks) to BigQuery `.option("table", ...)` / `.save(...)` and a bare
    bucket name (no `gs://`) to `temporaryGcsBucket`; by contrast, wrap
    hyphenated Iceberg `<catalog>` names in backticks (Step 3).
*   **`Schema mismatch ... list.element` or
    `Failed to find data source: avro`**: Always pass
    `.option("enableListInference", "true")` and keep default Parquet
    `intermediateFormat` on indirect writes (Step 3).

## Outcomes

*   A string containing the migrated, refactored Python code unit ready for GCP
    execution as part of a standalone `.py` script (following a strict
    single-strategy conversion of Databricks ETL notebooks directly into
    standalone `.py` scripts optimized for Dataproc Serverless PySpark batches
    and Cloud Composer); or a validation failure report to the caller (without a
    translated code unit) when Step 6 check 1 or a destructive partition-scoped
    overwrite check still fails after 3 attempts.
*   A concise processing summary noting translated magics, runtime APIs,
    imports, and table mappings.
*   An aggregated, deduplicated `warnings` list of canonical warning objects
    (keyed by `(artifact, category, limitation)` with latest-entry-wins per
    `../gcp-da-migration/references/warning_propagation.md`) combining warnings
    returned by `gcp-am-map-proprietary-code-dbx`, `gcp-am-translate-sql`, and
    `gcp-dama-tablemap`, plus this skill's own warnings (such as the Step 3
    handover warning, `sf_d_flag` and dynamic `USE` in
    `references/snowflake_spark_io.md`, or any unresolved Step 6 check 2
    warning), returned to the calling file-migration skill for Action Ledger
    persistence.
*   The `bqms` workflow metadata returned by `gcp-am-translate-sql` for each
    translated Snowflake statement, passed through unchanged to the calling
    file-migration skill for Action Ledger persistence.
