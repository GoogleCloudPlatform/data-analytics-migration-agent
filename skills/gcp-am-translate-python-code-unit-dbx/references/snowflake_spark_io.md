# Snowflake Spark and Python I/O Translation Patterns

## Contents

-   [1. Shared Snowflake Translation Rules](#1-shared-snowflake-translation-rules)
-   [2. Pattern Catalog](#2-pattern-catalog)
-   [3. Worked Example 1: `snowflake_etl_spark_connector`](#3-worked-example-1-snowflake_etl_spark_connector)
-   [4. Worked Example 2: `snowflake_etl_native_pushdown`](#4-worked-example-2-snowflake_etl_native_pushdown)

## 1. Shared Snowflake Translation Rules

Apply these rules to every Snowflake Spark Connector or Python Connector code
unit before rewriting individual calls:

1.  **Qualify Unqualified `dbtable` Names**:
    -   Inspect the `sf_options` dictionary or `.option(...)` chain for
        `sfDatabase` and `sfSchema` (JDBC: the `db` and `schema` parameters of
        the `jdbc:snowflake://...?db=<DB>&schema=<SCHEMA>` URL; Python
        Connector: the `database` and `schema` arguments of
        `snowflake.connector.connect(...)`, overridden by `USE` statements as
        described in `sf_c_direct_sql`).
    -   Qualify 1-part (`<table_name>`) or 2-part (`<schema>.<table_name>`)
        `dbtable` values into 3-part Snowflake FQNs
        (`<SFDATABASE>.<SFSCHEMA>.<DBTABLE>`).
    -   Uppercase unquoted Snowflake identifiers (for example,
        `sfDatabase="TRADING_LAKEHOUSE"`, `sfSchema="MEDALLION"`, and
        `dbtable="SILVER_TRADES_SPARK"` resolve to
        `TRADING_LAKEHOUSE.MEDALLION.SILVER_TRADES_SPARK`). Preserve
        double-quoted identifiers with their exact casing.
2.  **Resolve Target Names via `gcp-dama-tablemap`**:

    -   Query `gcp-dama-tablemap get` with `--technology snowflake` (and
        `--namespace <ns>` when multiple Snowflake namespaces exist, where
        `<ns>` is the lowercase `<org>-<account>` directory name under
        `mappings/snowflake/` corresponding to the `accountId` in
        `source/environments.yaml`; if multiple namespaces contain the table and
        the owning account is ambiguous, stop and ask the user):

        ```bash
        gcp-dama-tablemap get <DB.SCHEMA.TABLE> \
            --technology snowflake \
            [--namespace <ns>]
        ```
    -   Use the returned `targetName` (`<project>.<dataset>.<table>`) as the
        BigQuery target table, applying the project rule and the handover
        warning in Step 3 of `SKILL.md`.
    -   **Fallback for Runtime-Created or Unmapped Tables**: If `tablemap get`
        exits non-zero because the table is absent from the static dump (for
        example, a table created at runtime via
        `CREATE OR REPLACE TABLE ... AS SELECT`), delegate a probe query
        (`SELECT 1 FROM <DB.SCHEMA.TABLE>`) to `gcp-am-translate-sql` (Snowflake
        dialect) with the project's
        `migration/table-mappings/snowflake/*.config.yaml` files and extract the
        rewritten `<project>.<dataset>.<table>` identifier.
3.  **Remove Snowflake Connection Boilerplate and Secrets**:

    -   Remove `sf_options` dictionaries and all `.option("sf*", ...)` or
        `.options(**sf_options)` calls (`sfURL`, `sfUser`, `sfPassword`,
        `sfWarehouse`, `sfDatabase`, `sfSchema`, `sfRole`, `sfAuthenticator`,
        `pem_private_key`), and the JDBC connection options of `format("jdbc")`
        reads and writes (`url`, `driver`, `user`, `password`, `fetchsize`,
        `batchsize`).
    -   Remove runtime package installations for Snowflake
        (`pip install snowflake-connector-python` via `subprocess.check_call` or
        `%pip install`) and `import snowflake.connector`.
    -   Remove `dbutils.secrets.get(...)` calls that only supplied Snowflake
        connection parameters. Keep any `dbutils.secrets.get(...)` calls still
        used by non-Snowflake code.

## 2. Pattern Catalog

### `sf_a1_read_table` — Spark Snowflake Connector Table Read

-   **Source signal**: `spark.read.format("snowflake")` or
    `spark.read.format("net.snowflake.spark.snowflake")` with
    `.option("dbtable", "<table_or_fqn>")`, or a JDBC table read
    (`spark.read.format("jdbc")` or `spark.read.jdbc(...)` with a
    `jdbc:snowflake://` URL and a `dbtable` / `table` that names a table).
-   **GCP rewrite**:

    -   Rewrite to the Spark BigQuery Connector using the resolved
        `<project>.<dataset>.<table>`, so downstream code still gets a Spark
        DataFrame:

        ```python
        df = (
            spark.read.format("bigquery")
            .option("table", "<project>.<dataset>.<table>")
            .option("enableReadSessionCaching", "false")
            .load()
        )
        ```
    -   **Column Casing**: Snowflake returns unquoted column names in
        `UPPERCASE` in Spark DataFrames, and `tablemap` preserves uppercase
        column names in BigQuery unless a `case:` rule or column rename is
        configured. Check the `columns` list in `tablemap get` output when
        downstream Spark operations reference specific column names.

### `sf_a2_append` — Spark Snowflake Connector Append Write

-   **Source signal**:
    `df.write.format("snowflake"|"net.snowflake.spark.snowflake")` with
    `.option("dbtable", ...)` and `.mode("append")`, or a JDBC append
    (`df.write.format("jdbc")` / `df.write.jdbc(...)` with a `jdbc:snowflake://`
    URL).
-   **GCP rewrite**:

    -   When `tablemap get` returns neither `targetPartitioningColumns` nor
        `targetClusteringColumns`, rewrite to the BigQuery Storage Write API
        (`writeMethod="direct"`):

        ```python
        (
            df.write.format("bigquery")
            .option("table", "<project>.<dataset>.<table>")
            .option("writeMethod", "direct")
            .mode("append")
            .save()
        )
        ```
    -   When `tablemap get` returns `targetPartitioningColumns` or
        `targetClusteringColumns`, switch to `writeMethod="indirect"` with
        `temporaryGcsBucket` and derive `partitionField`, `partitionType` (or
        `partitionRangeStart` / `partitionRangeEnd` / `partitionRangeInterval`
        for `INT64`), and `clusteredFields` per Step 3 of `SKILL.md` so the
        write matches `gcp/ddl/<dataset>/<table>.sql`.
    -   Align the DataFrame schema to `columns[].targetName` before writing: if
        the Snowflake Spark connector write sets `columnmap`, rename each mapped
        DataFrame column to the `targetName` of its mapped Snowflake column;
        otherwise, for Snowflake Spark connector writes without
        `column_mapping="name"`, align columns positionally to
        `columns[].targetName` order
        (`df = df.toDF("<target_col_1>", "<target_col_2>", ...)` or
        `df = df.toDF(*target_cols)` with unpacked varargs, never a single list
        argument `df.toDF([...])`, whenever DataFrame column names do not
        already match `columns[].targetName`); for `column_mapping="name"` or
        JDBC (`format("jdbc")` / `.jdbc(...)`) writes, rename any DataFrame
        column whose mapped Snowflake column has `sourceName` != `targetName`
        (or case mismatch against `targetName`). Then drop Snowflake-specific
        write options (`usestagingtable`, `autopushdown`, `columnmap`,
        `column_mapping`, `keep_column_case`).

### `sf_a3_overwrite` — Spark Snowflake Connector Overwrite Write

-   **Source signal**:
    `df.write.format("snowflake"|"net.snowflake.spark.snowflake")` with
    `.option("dbtable", ...)` and `.mode("overwrite")` (with or without
    `truncate_table` or `usestagingtable`), or the JDBC equivalent with a
    `jdbc:snowflake://` URL (with or without `truncate`).
-   **GCP rewrite**:

    -   Rewrite to the Spark BigQuery Connector in `overwrite` mode using
        `writeMethod="indirect"` and a temporary GCS bucket
        (`temporaryGcsBucket`), deriving `partitionField`, `partitionType` (or
        `partitionRangeStart` / `partitionRangeEnd` / `partitionRangeInterval`
        for `INT64`), and `clusteredFields` from `tablemap get` per Step 3 of
        `SKILL.md` so the load job matches `gcp/ddl/<dataset>/<table>.sql`:

        ```python
        (
            df.write.format("bigquery")
            .option("table", "<project>.<dataset>.<table>")
            .option("writeMethod", "indirect")
            .option("temporaryGcsBucket", "<temp_gcs_bucket>")
            .option("enableListInference", "true")
            # Add .option("partitionField", ...) with .option("partitionType", ...)
            # (or partitionRangeStart/End/Interval for INT64) and
            # .option("clusteredFields", ...) when present in tablemap get
            # (Step 3 of SKILL.md).
            .mode("overwrite")
            .save()
        )
        ```
    -   Align the DataFrame schema to `columns[].targetName` before writing
        using the same `columnmap`, positional (`df.toDF(...)`), or `sourceName`
        != `targetName` (`column_mapping="name"` / JDBC) rules as `sf_a2_append`
        above, then drop Snowflake-specific options (`truncate_table`,
        `usestagingtable`, `autopushdown`, `columnmap`, `column_mapping`,
        `keep_column_case`, JDBC `truncate`).

### `sf_a4_stage_merge` — Write with `preactions` / `postactions` or Staging `MERGE`

-   **Source signal**: A Spark Snowflake write that sets
    `.option("preactions", "<sql>")` or `.option("postactions", "<sql>")`, or
    writes a staging table followed by
    `Utils.runQuery(sf_options, "MERGE INTO ...")` /
    `cur.execute("MERGE INTO ...")`.
-   **GCP rewrite**:

    -   The Spark BigQuery Connector does not support `preactions` or
        `postactions`. Split the operation into explicit steps:

        1.  If `preactions` is present, translate each semicolon-separated SQL
            statement via `gcp-am-translate-sql` (Snowflake dialect) and execute
            it before the DataFrame write with
            `bigquery.Client().query("<translated_preaction_sql>").result()`.
        2.  Write the DataFrame to the staging or target BigQuery table using
            `sf_a2_append` or `sf_a3_overwrite`.
        3.  Translate the `postactions` or `MERGE` SQL via
            `gcp-am-translate-sql` (Snowflake dialect) and execute it after the
            write completes:

            ```python
            from google.cloud import bigquery

            bq_client = bigquery.Client()
            bq_client.query("<translated_merge_or_postaction_sql>").result()
            ```

### `sf_b_query_pushdown` — Spark Snowflake Connector Query Pushdown Read

-   **Source signal**:
    `spark.read.format("snowflake"|"net.snowflake.spark.snowflake")` with
    `.option("query", "<snowflake_select_sql>")`, or a JDBC query read with a
    `jdbc:snowflake://` URL (`.option("query", ...)`, or a `dbtable` subquery
    such as `"(SELECT ...) AS t"`).
-   **GCP rewrite**:

    -   Delegate `<snowflake_select_sql>` to `gcp-am-translate-sql` (Snowflake
        dialect, passing `sfDatabase` and `sfSchema`, or the JDBC URL `db` and
        `schema`, as the session context).
    -   Rewrite to a Spark BigQuery Connector query read with
        `viewsEnabled="true"` and `materializationDataset` set to the target
        BigQuery dataset:

        ```python
        df = (
            spark.read.format("bigquery")
            .option("viewsEnabled", "true")
            .option("materializationDataset", "<target_dataset>")
            .option("query", "<translated_bq_sql>")
            .load()
        )
        ```

### `sf_c_direct_sql` — Driver-Side Snowflake SQL via Python Connector or `Utils.runQuery`

-   **Source signal**: `snowflake.connector.connect(...)` with
    `cur.execute(...)`,
    `spark._jvm.net.snowflake.spark.snowflake.Utils.runQuery(...)`, or
    `sc._jvm.net.snowflake.spark.snowflake.Utils.runQuery(...)`. This pattern
    covers SQL that runs on the driver only. JDBC reads and writes
    (`format("jdbc")` with a `jdbc:snowflake://` URL) return or take Spark
    DataFrames, so rewrite them with `sf_a1_read_table`, `sf_b_query_pushdown`,
    `sf_a2_append` or `sf_a3_overwrite` instead.
-   **GCP rewrite**:

    -   **Capture the session context, then drop session/admin statements**:
        Track the session context of each connection (cursors of one connection
        share it), starting from the `database` and `schema` arguments of
        `snowflake.connector.connect(...)` (or `sfDatabase` / `sfSchema` for
        `Utils.runQuery`, which opens a new connection per call, so a `USE`
        statement there doesn't carry over to the next call). Before removing a
        session statement, apply it to the context: `USE DATABASE <db>` sets the
        database and resets the schema to `PUBLIC`, `USE SCHEMA <db>.<schema>`
        sets both, and `USE SCHEMA <schema>` sets the schema. Pass the current
        context with every later statement of that connection to
        `gcp-am-translate-sql` as `defaultDatabase` / `schemaSearchPath` (its
        session `environment.config.yaml`), and use it to qualify 1-part and
        2-part names for `gcp-dama-tablemap get`. Then remove
        `USE WAREHOUSE ...`, `USE ROLE ...`, `USE DATABASE ...`,
        `USE SCHEMA ...`, and `ALTER SESSION ...`. If a `USE` target is dynamic
        (built at runtime) and can't be resolved, keep the last known context
        and return a `MEDIUM` `DIALECT_SYNTAX_INCOMPATIBILITY` warning for the
        code unit.
    -   **Database / Schema bootstrap DDL**: Remove
        `CREATE DATABASE IF NOT EXISTS ...`. For
        `CREATE SCHEMA IF NOT EXISTS <db>.<schema>`:

        -   Remove it when the target dataset is pre-provisioned (it already
            exists in the target project, or Terraform / CI/CD creates it per
            `gcp-da-infrastructure`).
        -   Otherwise create the dataset in the location of the target
            environment, never with the default `US` multi-region: use the
            location of the target project's existing datasets, found as
            described in the `gcp-da-migration` BigQuery dataset location rule
            (`bq show --format=prettyjson <project>:<dataset>`). If no location
            can be determined, ask the user.

            ```python
            dataset = bigquery.Dataset("<project>.<dataset>")
            dataset.location = "<target_location>"
            bq_client.create_dataset(dataset, exists_ok=True)
            ```
    -   **Translate remaining SQL**: Delegate every DDL, DML, CTAS
        (`CREATE OR REPLACE TABLE ... AS SELECT`), or `SELECT` query to
        `gcp-am-translate-sql` (Snowflake dialect) with the captured session
        context.
    -   **Execute via `google.cloud.bigquery.Client`**:

        -   Statement execution (`cur.execute(sql)` with no fetch):

            ```python
            bq_client.query(translated_sql).result()
            ```
        -   Single scalar or row fetch (`cur.fetchone()[0]`):

            ```python
            row = next(iter(bq_client.query(translated_sql).result()))
            value = row[0]
            ```
        -   All rows fetch (`cur.fetchall()`):

            ```python
            rows = list(bq_client.query(translated_sql).result())
            ```
        -   Pandas DataFrame fetch (`cur.fetch_pandas_all()`):

            ```python
            pdf = bq_client.query(translated_sql).to_dataframe()
            ```
    -   Remove `cur.close()` and `conn.close()`.

### `sf_d_flag` — Manual-Review Snowflake Patterns

-   **Source signal**:
    -   Unity Catalog foreign catalog federated over Snowflake (3-part table
        names whose catalog is backed by a `SNOWFLAKE` connection in Unity
        Catalog rather than Delta/Spark).
    -   Snowflake-managed Iceberg tables (`CREATE ICEBERG TABLE`, external
        volume metadata).
    -   Snowpark Python API (`snowflake.snowpark.Session`,
        `session.table(...)`).
-   **GCP rewrite**:

    -   Insert an explicit `# MANUAL REVIEW: ...` comment at the call site
        describing the source construct and required target decision.
    -   Don't write to `gcp-am-action-ledger`. Add one canonical warning per
        flagged construct to the `warnings` list in this skill's Outcomes; the
        calling file-migration skill logs it to the Action Ledger:

        ```json
        {
          "severity": "HIGH",
          "category": "UNSUPPORTED_RUNTIME_FEATURE",
          "artifact": "<source file path>",
          "limitation": "Snowpark Python API (snowflake.snowpark.Session) has no automatic GCP rewrite",
          "mitigation": "Inserted '# MANUAL REVIEW' at the call site; port the Snowpark logic to PySpark or BigQuery SQL",
          "status": "OPEN"
        }
        ```

        Use `UNSUPPORTED_RUNTIME_FEATURE` for Snowpark and
        `PROPRIETARY_SQL_EXTENSION` for Unity Catalog foreign catalogs over
        Snowflake and Snowflake-managed Iceberg tables.

## 3. Worked Example 1: `snowflake_etl_spark_connector`

Combines `sf_c_direct_sql` (bootstrap DDL), `sf_a3_overwrite` (Silver write),
and `sf_a1_read_table` (Silver read feeding the Gold step), assuming
`TRADING_LAKEHOUSE.MEDALLION.*` maps to `my-gcp-project.medallion.*` and the
target project's datasets are in `us-central1`:

**Before (Databricks + Snowflake Spark Connector):**

```python
import subprocess
import sys
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "snowflake-connector-python"])

import snowflake.connector
from pyspark.sql import functions as F

sf_url = dbutils.secrets.get(scope="trading-scope", key="snowflake-url")
sf_user = dbutils.secrets.get(scope="trading-scope", key="snowflake-user")
sf_password = dbutils.secrets.get(scope="trading-scope", key="snowflake-password")
sf_warehouse = dbutils.secrets.get(scope="trading-scope", key="snowflake-warehouse")
sf_account = sf_url.replace(".snowflakecomputing.com", "")

conn = snowflake.connector.connect(
    user=sf_user, password=sf_password, account=sf_account, warehouse=sf_warehouse
)
cur = conn.cursor()
cur.execute(f"USE WAREHOUSE {sf_warehouse}")
cur.execute("CREATE DATABASE IF NOT EXISTS TRADING_LAKEHOUSE")
cur.execute("CREATE SCHEMA IF NOT EXISTS TRADING_LAKEHOUSE.MEDALLION")
cur.close()
conn.close()

sf_options = {
    "sfURL": sf_url,
    "sfUser": sf_user,
    "sfPassword": sf_password,
    "sfWarehouse": sf_warehouse,
    "sfDatabase": "TRADING_LAKEHOUSE",
    "sfSchema": "MEDALLION",
}

# Silver write (unqualified dbtable -> TRADING_LAKEHOUSE.MEDALLION.SILVER_TRADES_SPARK)
(
    df_silver.write
    .format("snowflake")
    .options(**sf_options)
    .option("dbtable", "SILVER_TRADES_SPARK")
    .mode("overwrite")
    .save()
)

# Gold read & write
df_silver_sf = (
    spark.read
    .format("snowflake")
    .options(**sf_options)
    .option("dbtable", "SILVER_TRADES_SPARK")
    .load()
)
```

**After (GCP Dataproc Serverless PySpark + BigQuery):**

```python
from google.cloud import bigquery
from pyspark.sql import functions as F

bq_client = bigquery.Client(project="my-gcp-project")
# Not pre-provisioned: create it in the target environment's location.
dataset = bigquery.Dataset("my-gcp-project.medallion")
dataset.location = "us-central1"
bq_client.create_dataset(dataset, exists_ok=True)

# Silver write mapped via tablemap get TRADING_LAKEHOUSE.MEDALLION.SILVER_TRADES_SPARK
(
    df_silver.write
    .format("bigquery")
    .option("table", "my-gcp-project.medallion.SILVER_TRADES_SPARK")
    .option("writeMethod", "indirect")
    .option("temporaryGcsBucket", "my-dataproc-temp-bucket")
    .option("enableListInference", "true")
    .mode("overwrite")
    .save()
)

# Gold read from BigQuery
df_silver_sf = (
    spark.read
    .format("bigquery")
    .option("table", "my-gcp-project.medallion.SILVER_TRADES_SPARK")
    .option("enableReadSessionCaching", "false")
    .load()
)
```

## 4. Worked Example 2: `snowflake_etl_native_pushdown`

Combines `sf_a3_overwrite` (Silver write), `sf_c_direct_sql` (native Snowflake
CTAS pushdown and scalar `SELECT COUNT(*)` verification), and `sf_a1_read_table`
(final Spark verification read):

**Before (Databricks + Native Snowflake SQL Pushdown):**

```python
pushdown_sql = """
CREATE OR REPLACE TABLE TRADING_LAKEHOUSE.MEDALLION.GOLD_TRADING_SUMMARY_PUSHDOWN AS
SELECT
    SYMBOL,
    ASSET_CLASS,
    SIDE,
    COUNT(TRADE_ID) AS TOTAL_TRADES,
    SUM(QUANTITY) AS TOTAL_VOLUME,
    ROUND(SUM(NOTIONAL_USD), 2) AS TOTAL_NOTIONAL_USD,
    ROUND(AVG(PRICE), 2) AS AVG_EXECUTION_PRICE,
    CURRENT_TIMESTAMP() AS COMPUTED_AT
FROM TRADING_LAKEHOUSE.MEDALLION.SILVER_TRADES_PUSHDOWN
GROUP BY SYMBOL, ASSET_CLASS, SIDE
ORDER BY SYMBOL, SIDE;
"""
cur.execute(pushdown_sql)

cur.execute("SELECT COUNT(*) FROM TRADING_LAKEHOUSE.MEDALLION.GOLD_TRADING_SUMMARY_PUSHDOWN")
gold_count = cur.fetchone()[0]
cur.close()
conn.close()

df_verify_pushdown = (
    spark.read
    .format("snowflake")
    .options(**sf_options)
    .option("dbtable", "GOLD_TRADING_SUMMARY_PUSHDOWN")
    .load()
)
```

**After (GCP Dataproc Serverless PySpark + `google.cloud.bigquery`):**

```python
pushdown_sql = """
CREATE OR REPLACE TABLE `my-gcp-project.medallion.GOLD_TRADING_SUMMARY_PUSHDOWN` AS
SELECT
    SYMBOL,
    ASSET_CLASS,
    SIDE,
    COUNT(TRADE_ID) AS TOTAL_TRADES,
    SUM(QUANTITY) AS TOTAL_VOLUME,
    ROUND(SUM(NOTIONAL_USD), 2) AS TOTAL_NOTIONAL_USD,
    ROUND(AVG(PRICE), 2) AS AVG_EXECUTION_PRICE,
    CURRENT_TIMESTAMP() AS COMPUTED_AT
FROM `my-gcp-project.medallion.SILVER_TRADES_PUSHDOWN`
GROUP BY SYMBOL, ASSET_CLASS, SIDE
ORDER BY SYMBOL, SIDE;
"""
bq_client.query(pushdown_sql).result()

count_query = "SELECT COUNT(*) FROM `my-gcp-project.medallion.GOLD_TRADING_SUMMARY_PUSHDOWN`"
gold_count = next(iter(bq_client.query(count_query).result()))[0]

df_verify_pushdown = (
    spark.read
    .format("bigquery")
    .option("table", "my-gcp-project.medallion.GOLD_TRADING_SUMMARY_PUSHDOWN")
    .option("enableReadSessionCaching", "false")
    .load()
)
```
