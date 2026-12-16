# BigQuery Spark Writes Reference

## Contents

-   [1. `insertInto` Write-Mode Precedence](#1-insertinto-write-mode-precedence)
-   [2. Generated Columns and DataFrame Alignment (`PAT-DBX-BQ-DDL-006`)](#2-generated-columns-and-dataframe-alignment-pat-dbx-bq-ddl-006)
-   [3. `INT64` `RANGE_BUCKET` Partitioning and `CLUSTER BY` Fallback](#3-int64-range_bucket-partitioning-and-cluster-by-fallback)
-   [4. Partition-Scoped Overwrites (`replaceWhere` and Dynamic Overwrite)](#4-partition-scoped-overwrites-replacewhere-and-dynamic-overwrite)

Core BigQuery write invariants (unquoted `project.dataset.table`, stripping
`.partitionBy`/`.bucketBy`/`.sortBy`/`.clusterBy`, `clusteredFields`, temporal
partitioning, `writeMethod="indirect"`, bare `temporaryGcsBucket`,
`enableListInference="true"`, Parquet `intermediateFormat`, and `direct` default
for unpartitioned/unclustered appends) live in Step 3 of `SKILL.md`; this
reference covers the specialized write cases below.

## 1. `insertInto` Write-Mode Precedence

For `df.write...insertInto(<table>, overwrite=<bool>)`, preserve its write-mode
precedence when rewriting to `df.write.format("bigquery")`:

-   `overwrite=True`: pass `.mode("overwrite")` (applying Section 4 when dynamic
    `partitionOverwriteMode` is active on a partitioned source table).
-   `overwrite` omitted (`None`) with `.mode("overwrite")` set on the writer:
    pass `.mode("overwrite")` (applying Section 4 when dynamic
    `partitionOverwriteMode` is active on a partitioned source table).
-   `overwrite` omitted (`None`) without `.mode("overwrite")`, or
    `overwrite=False` passed explicitly: pass `.mode("append")`.

## 2. Generated Columns and DataFrame Alignment (`PAT-DBX-BQ-DDL-006`)

First check `columns[]` in `gcp-dama-tablemap get` for any entry carrying
`generated` (a Databricks `GENERATED ALWAYS AS (<expr>)` column, which Delta
computed on write and BigQuery cannot):

-   **Name-matched writes (`saveAsTable(...)` and `.format("delta")` table
    writes)**: **Before** applying any `sourceName` -> `targetName` column
    renames, add
    `df = df.withColumn("<sourceName>", F.expr("<generated.sourceExpression>"))`
    for every generated column not already in `df.columns` (Spark evaluates
    `sourceExpression` natively over the source column names), prefixed with `#
    [constraint] compute-on-write for generated columns of <table>
    (PAT-DBX-BQ-DDL-006)`. Never skip this when the column is in
    `targetPartitioningColumns` (a `NULL` partition key sends rows to BigQuery's
    `__NULL__` partition).
-   **`insertInto(...)` writes**: PySpark `insertInto` matches columns **by
    position** whereas the Spark BigQuery connector matches **by name**.
    Positional renaming MUST use unpacked varargs —
    `df = df.toDF("<target_col_1>", "<target_col_2>", ...)` or
    `df = df.toDF(*target_cols)` — and **never** a single list argument
    `df.toDF(["col1", "col2"])`, because PySpark's `toDF(*cols)` expects
    individual string arguments and fails with a column-count or type error when
    given one `list` object.
    -   Exclude `GENERATED ALWAYS` identity columns (`columns[].identity` with
        `generated: ALWAYS`) from the writable `columns[]` list (`target_cols`
        and `non_generated_source_cols`; if `df` carries one, drop it from `df`
        after aligning positions if needed) so BigQuery load jobs omit them per
        Step 3 of `SKILL.md`.
    -   If `len(df.columns)` already equals the writable `columns[]` count,
        rename positionally with
        `df = df.toDF("<target_col_1>", "<target_col_2>", ...)` (or
        `df = df.toDF(*target_cols)`).
    -   If `df` contains only the non-generated writable columns, first rename
        positionally via `df = df.toDF(*non_generated_source_cols)`, compute
        each generated column via
        `withColumn("<sourceName>", F.expr("<generated.sourceExpression>"))`,
        and select / rename all writable columns in `columns[].targetName`
        order.
-   **Column renames on name-matched writes**: When any `columns[]` entry has
    `sourceName` != `targetName` (from `outputName` or `case` rules), rename
    those DataFrame columns (both base and newly added generated columns) to
    `targetName` before writing so they match `gcp/ddl/`,
    `targetPartitioningColumns`, and `targetClusteringColumns`.

## 3. `INT64` `RANGE_BUCKET` Partitioning and `CLUSTER BY` Fallback

When `targetPartitioningColumns` contains `[ <part_col> ]` whose
`targetType.name` in `columns[]` is `INT64`:

-   When `gcp/ddl/<dataset>/<table>.sql` declares `PARTITION BY
    RANGE_BUCKET(<part_col>, GENERATE_ARRAY(<start>, <end>, <interval>))`, pass
    `.option("partitionField", "<part_col>")`,
    `.option("partitionRangeStart", "<start>")`,
    `.option("partitionRangeEnd", "<end>")`, and
    `.option("partitionRangeInterval", "<interval>")` (never pass
    `partitionType` for `INT64`, which configures `TimePartitioning` only).
-   If range bounds were unavailable so `gcp/ddl/<dataset>/<table>.sql` omitted
    `PARTITION BY` and prepended `<part_col>` to `CLUSTER BY`, omit
    `partitionField` and `partitionRange*` and prepend `<part_col>` to
    `clusteredFields` — dropping any trailing columns beyond 4
    (`([<part_col>] + targetClusteringColumns)[:4]`) — to match the exact
    `CLUSTER BY` column list in `gcp/ddl/<dataset>/<table>.sql`.

## 4. Partition-Scoped Overwrites (`replaceWhere` and Dynamic Overwrite)

Never translate `.option("replaceWhere", "<predicate>")` or dynamic partition
overwrite (`spark.sql.sources.partitionOverwriteMode` set to `dynamic` in
`spark.conf.set(...)` / `SET` across cells in a multi-cell notebook, or via
`.option(...)` on an overwrite of a table with `.partitionBy(...)` or
`sourcePartitioningColumns`) to a plain `.mode("overwrite")`, which truncates
the entire BigQuery table.

-   **Session config cleanup**: Remove any session-level
    `spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")` (and
    equivalent `SET` statements), because the Spark BigQuery connector reads the
    session property and throws `IllegalArgumentException` on lowercase
    `"dynamic"`, breaking staging-table writes (`__stg_<table>_<run_id>`) and
    other BigQuery writes in the session. Add
    `.option("partitionOverwriteMode", "dynamic")` to any remaining non-BigQuery
    (`targetFormat: delta` or file-format) partitioned overwrite in the same
    session so it does not revert to `STATIC` mode.
-   **Select the BigQuery overwrite strategy**:

Source partition overwrite case | BigQuery translation
:--- | :---
Dynamic partition overwrite where **all** hold: (1) single source partition column (`.partitionBy(...)` or `sourcePartitioningColumns`), (2) mapped `targetName` remains in `targetPartitioningColumns` (not demoted or fallen back to `CLUSTER BY` in `gcp/ddl/`), and (3) BigQuery partition granularity matches source values: `DATE` with `DAY` granularity (`partitionType="DAY"`), or `INT64` with `partitionRangeInterval` `1` and every written value guaranteed within `[<start>, <end>)` of `gcp/ddl/` `RANGE_BUCKET` (out-of-range values land in one shared `__UNPARTITIONED__` partition) | Pass `.option("spark.sql.sources.partitionOverwriteMode", "DYNAMIC")` (uppercase `"DYNAMIC"` is required; lowercase raises `IllegalArgumentException`) with `.mode("overwrite")` and the Step 3 / Section 3 layout options.
`.option("replaceWhere", "<predicate>")`, **or** any dynamic partition overwrite where a condition above does not hold: multi-column source partitioning (`tablemap` keeps only the first in `targetPartitioningColumns` and overflows the rest into `targetClusteringColumns`), coarser BigQuery granularity (`DATE` truncated to `MONTH`/`YEAR`, `TIMESTAMP`/`DATETIME` truncated to `DAY`/`HOUR`/`MONTH`/`YEAR`, or `INT64` with `partitionRangeInterval` > `1` or values outside `[<start>, <end>)`), or a partition column demoted out of `targetPartitioningColumns` / to `CLUSTER BY` in `gcp/ddl/` | Write the aligned DataFrame in `overwrite` mode (`writeMethod="indirect"` and `temporaryGcsBucket`) to a per-run staging table and execute an atomic `BEGIN TRANSACTION; ...; INSERT ...; COMMIT TRANSACTION;` query (`DELETE ... WHERE <predicate>` for `replaceWhere`, `MERGE ... WHEN MATCHED THEN DELETE` for dynamic partition overwrite) via `google.cloud.bigquery.Client` inside `try ... finally` (deleting the staging table in `finally`). Translate `<predicate>` via `gcp-am-translate-sql` for `replaceWhere` (keeping `ASSERT` unless `replaceWhere.constraintCheck.enabled` was explicitly `false`, and binding any runtime Python scalar values in `<predicate>` as `@name` placeholders via `job_config=bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter(...)])` per Step 4 of `SKILL.md` instead of f-string interpolation), or match the mapped `targetName` of **all** source partition columns for dynamic partition overwrite:

```text
import uuid
from google.cloud import bigquery

stg_table = f"<project>.<dataset>.__stg_<table>_{uuid.uuid4().hex}"
bq_client = bigquery.Client(project="<project>")
try:
    (
        df.write.format("bigquery")
        .option("table", stg_table)
        .option("writeMethod", "indirect")
        .option("temporaryGcsBucket", "<temp_gcs_bucket>")
        .option("enableListInference", "true")
        .mode("overwrite")
        .save()
    )
    # If <translated_predicate> uses runtime Python scalar values, bind them as
    # @name placeholders via job_config (SKILL.md Step 4) instead of f-string
    # interpolation; omit job_config when the predicate has no runtime scalars.
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            # bigquery.ScalarQueryParameter("<name>", "<TYPE>", <value>),
        ]
    )
    bq_client.query(
        f"""
        BEGIN TRANSACTION;
        -- For replaceWhere:
        ASSERT NOT EXISTS (
          SELECT 1 FROM `{stg_table}`
          WHERE NOT IFNULL(<translated_predicate>, FALSE)
        ) AS 'replaceWhere predicate violated by staged rows';
        DELETE FROM `<project>.<dataset>.<table>` WHERE <translated_predicate>;
        -- Or, for dynamic partition overwrite (one null-safe OR conjunct per source
        -- partition column; DISTINCT is required because MERGE fails if a target row
        -- matches >1 source row; IS NOT DISTINCT FROM is never a join key, and EXISTS fails on mismatched key types):
        -- MERGE `<project>.<dataset>.<table>` t
        -- USING (SELECT DISTINCT <part_col_1>, <part_col_2> FROM `{stg_table}`) s
        -- ON (t.<part_col_1> = s.<part_col_1> OR (t.<part_col_1> IS NULL AND s.<part_col_1> IS NULL))
        --   AND (t.<part_col_2> = s.<part_col_2> OR (t.<part_col_2> IS NULL AND s.<part_col_2> IS NULL))
        -- WHEN MATCHED THEN DELETE;
        INSERT INTO `<project>.<dataset>.<table>` (<cols>)
        SELECT <cols> FROM `{stg_table}`;
        COMMIT TRANSACTION;
    """,
        job_config=job_config,
    ).result()
finally:
    bq_client.delete_table(stg_table, not_found_ok=True)
```
