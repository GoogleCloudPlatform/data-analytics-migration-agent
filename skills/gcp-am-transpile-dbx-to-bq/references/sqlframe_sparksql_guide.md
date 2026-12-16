# SQLFrame SparkSQL Extraction Guide

This guide shows how to decompose procedural Databricks PySpark code and run
isolated DataFrame transformation chains through an ephemeral **`sqlframe`**
`StandaloneSession` to generate **SparkSQL** (for translation via the BigQuery
Translation Service, `gcp-am-translate-sql`) without requiring a live Spark
cluster.

## Contents

-   [1. Standard `sqlframe` `StandaloneSession` Pattern](#1-standard-sqlframe-standalonesession-pattern)
-   [2. PySpark DataFrame Transformations in `sqlframe`](#2-pyspark-dataframe-transformations-in-sqlframe)
    -   [2.1 Temp Views (`createOrReplaceTempView`)](#21-temp-views-createorreplacetempview)
    -   [2.2 Static Python `for` Loops](#22-static-python-for-loops)
    -   [2.3 Non-Deterministic Projections (`F.rand`, `F.uuid`, `F.monotonically_increasing_id`)](#23-non-deterministic-projections-frand-fuuid-fmonotonically_increasing_id)
-   [3. Procedural Constructs Delegated to Specialized Modules](#3-procedural-constructs-delegated-to-specialized-modules)
-   [4. Gotchas](#4-gotchas)

## 1. Standard `sqlframe` `StandaloneSession` Pattern

Write ephemeral extraction scripts in a private temporary scratch directory
(never inside the repository or target `gcp/` workspace, unless an explicit
audit output path is requested). For `.ipynb` (and Databricks SOURCE export)
inputs, create a private scratch directory and extract cells into it using
`gcp-dama-extract-notebook` (installed via `gcp-da-migration-doctor` Tool
Bootstrap):

```bash
OUT_DIR="$(mktemp -d "${TMPDIR:-/tmp}/extracted_sources.XXXXXX")"
echo "OUT_DIR=${OUT_DIR}"
gcp-dama-extract-notebook --include_markdown --input_path='<in>' --output_dir="$OUT_DIR"
```

Record the printed `OUT_DIR` path and substitute that literal `<out_dir>` in
later shell invocations (since environment variables do not persist across tool
calls); shell-escape any literal single quotes in `<in>`. Pass the target
Databricks workspace's `code/` root as `--input_path` (e.g.,
`source/<env>/databricks/<account_id>/<region>/workspaces/<workspace>/code`, or
the equivalent notebook root outside a `dbx-dumper` dump) to preserve
subdirectories, cross-folder `%run` resolution, and workspace-relative
`run_targets` (rather than the workspace parent directory or the entire
multi-workspace `source/` tree). Because `extract_path` aborts the batch on any
invalid `.ipynb` or output filename collision, fall back to a pipeline
subdirectory—noting that relative `%run` resolution is then rooted at that
subdirectory while `/...` targets remain workspace-root-relative—or per-file
`--input_path` (which writes flatly to `<out_dir>/<name>.{py,sql}`) if an
unrelated parse error or collision occurs. The CLI repairs dumper-redacted
`.ipynb` files, strips `MAGIC` prefixes, writes each notebook's cells in order
(headed `<comment> Cell N[: title]`) to `<out_dir>/<rel>.py` / `.sql` (and
`.scala` / `.r`), emits `%run`, `%sh`/`%pip`/`%fs`/`%conda`, and (with
`--include_markdown`) markdown / `%md` cells as comments so workload signals and
dbt `schema.yml` documentation are preserved, and prints stdout JSON with
`warnings` and workspace-relative `run_targets` (check `warnings` for
unresolved/rejected `%run` directives and verify every `run_targets` entry
resolves inside `source/` without `..` traversal before reading it per
`edge_case_resolution.md` §2) so downstream analysis and Step 5 subagents read
clean `.py` / `.sql` files and never raw `.ipynb` JSON. Run the script using
`uv run --with "sqlframe[standalone]" python3 '<out_dir>/extract_sql.py'` (or a
pre-installed `sqlframe-python` wrapper on `PATH` in offline sandboxes). **You
must execute `sqlframe` (`dialect="spark"`) for every PySpark DataFrame
pipeline** and capture its emitted SparkSQL (e.g., to
`<out_dir>/<pipeline>/sparksql.json`) using a uniform schema (`{"pipeline":
"<pipeline>", "models": {"<model_name>": {"source_file": "...",
"materialization": "table|incremental|view", "dialect":
"sparksql|databricks_sql", "udfs": [...], "queries": {"main": "..."}}}}` where
`"queries"` is always a `dict[str, str]`)—never bypass `sqlframe` by manually
writing SQL translations of PySpark DataFrames from memory. Exclude terminal
exploratory BI/display queries (e.g., `display(df_top_users)` or `.show()` cells
placed after the table write boundary) from the model's emitted SQL. Register
input table schemas from `gcp-am-map-tables` so `sqlframe` can resolve
`F.col("*")` expansions, column references, and join disambiguations accurately:

```python
from sqlframe import activate

# 1. Activate sqlframe in standalone mode BEFORE importing pyspark.sql
activate("standalone")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("transpile").getOrCreate()

# 2. Register upstream input table schemas in the StandaloneSession catalog
spark.catalog.add_table(
    "bronze.trades_raw",
    {
        "trade_id": "STRING",
        "account_id": "STRING",
        "symbol": "STRING",
        "quantity": "BIGINT",
        "price": "DECIMAL(18, 4)",
        "trade_ts": "TIMESTAMP",
        "status": "STRING",
    },
)

spark.catalog.add_table(
    "bronze.accounts",
    {
        "account_id": "STRING",
        "customer_tier": "STRING",
        "region": "STRING",
    },
)

# 3. Execute the isolated PySpark DataFrame transformation chain
df_trades = spark.table("bronze.trades_raw").filter(F.col("status") == "FILLED")
df_accounts = spark.table("bronze.accounts")

w_spec = Window.partitionBy("account_id").orderBy(F.col("trade_ts").desc())

df_silver = (
    df_trades.join(df_accounts, on="account_id", how="left")
    .withColumn("notional_value", F.col("quantity") * F.col("price"))
    .withColumn("rn", F.row_number().over(w_spec))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# 4. Emit optimized SparkSQL for translation via BigQuery Translation Service:
print(df_silver.sql(dialect="spark", optimize=True))
```

When registering many tables from `table_mappings.json` (generated per §1 of the
dbt pipeline architecture guide that `SKILL.md` lists, by recursively formatting
`sourceType` into Spark SQL types), load them in a short loop
(`for t, m in tm.items(): spark.catalog.add_table(t, m["columns"])`) rather than
copying column dictionaries inline.

## 2. PySpark DataFrame Transformations in `sqlframe`

### 2.1 Temp Views (`createOrReplaceTempView`)

Calling `df.createOrReplaceTempView("v_step1")` registers the intermediate view
in `sqlframe`'s `StandaloneSession` catalog. However, when upstream tables are
registered with 2-part or 3-part names (e.g.,
`spark.catalog.add_table("bronze.trades_raw", ...)`),
`sqlglot.schema.MappingSchema` enforces that same nesting depth on subsequent
`add_table` calls and raises
`SchemaError: Table v_step1 must match the schema's nesting level: 2` for 1-part
temp view names unless `match_depth=False` is set on the underlying schema
wrapper. Configure this once after creating `spark`:

```python
import functools

spark.catalog._schema.add_table = functools.partial(
    spark.catalog._schema.add_table, match_depth=False
)

df_filtered = df_trades.filter(F.col("quantity") > 0)
df_filtered.createOrReplaceTempView("v_filtered_trades")

# Resolved directly in subsequent DataFrame operations:
df_summary = spark.table("v_filtered_trades").groupBy("symbol").count()
```

### 2.2 Static Python `for` Loops

When code iterates over columns (e.g.
`for c in numeric_cols: df = df.withColumn(c, F.trim(F.col(c)))`), execute the
loop directly on the `sqlframe` DataFrame. When generating `>= 5` independent
new derived columns in a loop (without referencing earlier loop iterations),
rewrite the loop as a single `df.select("*", *[expr.alias(c) for ...])`
projection and keep `optimize=True` instead of chaining dozens of redundant
pass-through CTEs; use `optimize=False` (per §4) only when loop iterations
depend on earlier derived columns.

### 2.3 Non-Deterministic Projections (`F.rand`, `F.uuid`, `F.monotonically_increasing_id`)

When a PySpark DataFrame chains a non-deterministic projection and references
that derived column in a subsequent `.withColumn(...)`:

```python
df_mkt = df.withColumn("revenue_generated", F.round(F.rand() * 50000 + 5000, 2))
df_out = df_mkt.withColumn(
    "roi",
    F.round((F.col("revenue_generated") - F.col("budget_spent")) / F.col("budget_spent"), 4),
)
```

*   **Problem (`optimize=True`)**: In Spark Catalyst, `RAND()` is marked
    `Nondeterministic`, so Spark's `CollapseProject` optimizer refuses to inline
    `revenue_generated` into `roi`. In `sqlframe` with `optimize=True`,
    SQLGlot's `merge_subqueries` rule collapses the subquery and inlines
    `ROUND(RAND() * 50000 + 5000, 2)` into `roi`, causing BigQuery to evaluate
    `RAND()` **twice per row** (two independent random draws) and violating the
    algebraic invariant
    `roi == round((revenue_generated - budget_spent) / budget_spent, 4)`.
*   **Resolution (`optimize=False`)**: Pass `optimize=False` to
    `df.sql(dialect="spark", optimize=False)` whenever a DataFrame contains
    `F.rand()`, `F.uuid()`, or `F.monotonically_increasing_id()`. This keeps
    each `.withColumn()` step in its own CTE (`WITH t1 AS (...)`), so BigQuery
    evaluates `RAND()` once per row in the CTE scan and preserves exact
    algebraic consistency across downstream columns:

```python
print(df_out.sql(dialect="spark", optimize=False))
```

## 3. Procedural Constructs Delegated to Specialized Modules

To maintain strict modularity, procedural constructs outside pure DataFrame AST
transformations are handled in dedicated guides referenced in `SKILL.md`:

*   **PySpark UDFs (`@F.udf`, `@F.pandas_udf`)**: Because `sqlframe` cannot
    execute arbitrary Python workers, UDF calls are stubbed as symbolic
    `__UDF_<NAME>__(...)` placeholders during extraction and converted in Step 3
    following the UDF Conversion Guide (`stub_udf` pattern and 3-tier
    hierarchy).
*   **Delta Lake Merges (`DeltaTable.forName(...).merge(...)`)**: Extract the
    source updates DataFrame via `df_updates.sql(...)` and map merge keys and
    clauses to dbt's `incremental_strategy='merge'` following the dbt Pipeline
    Architecture Guide.
*   **Dynamic Runtime Branching (`dbutils.widgets`, `sys.argv`)**: Parameterize
    the DataFrame chain in a helper function `build_pipeline(param)` to emit SQL
    for each branch separately, then wrap in dbt Jinja `{% if var(...) %}`
    following the dbt Pipeline Architecture Guide.
*   **Scalar Watermark Queries**: Replace driver-side `.collect()[0][0]` queries
    with subqueries inside `{% if is_incremental() %}` following the dbt
    Pipeline Architecture Guide.
*   **Native Databricks SQL (`%sql` Cells, `spark.sql(...)`, `.sql` Files)**:
    Native SQL statements in notebooks or scripts are written in **Databricks
    SQL** dialect (not `sqlframe`-emitted SparkSQL). Extract them directly and
    send them to BQMS translation via `gcp-am-translate-sql`, explicitly noting
    that they are in **Databricks SQL** dialect (with BQMS
    `sourceDialect="SparkSQL"`) so there is no confusion between SparkSQL and
    Databricks SQL.
*   **Workload Routing & Dialect Edge Cases**: For external ingestion routing
    (JDBC, streaming) and post-translation SQL dialect fixes, follow the Edge
    Case Resolution Matrix.

## 4. Gotchas

*   **`activate("standalone")` import ordering**: Always call
    `activate("standalone")` before any `from pyspark.sql import ...` statement
    to prevent binding to the JVM runtime.
*   **Unregistered catalog schemas break `F.col("*")` and join disambiguation**:
    Register all upstream table columns and types in `spark.catalog.add_table`
    before building DataFrame chains so `sqlframe` can expand `F.col("*")` and
    qualify ambiguous join columns.
*   **`optimize=True` fallback vs. direct `optimize=False` cases**: For general
    DataFrames, wrap `df.sql(dialect="spark", optimize=True)` in a
    `try`/`except OptimizeError` fallback to `optimize=False`. Skip
    `optimize=True` and pass `optimize=False` directly whenever a query contains
    `F.rand()`, `F.uuid()`, `F.monotonically_increasing_id()`, `.pivot(...)`
    (SQLGlot's `annotate_types` optimizer raises
    `OptimizeError: Negative pivot column offset` when `optimize=True`), `>= 5`
    iterative `.withColumn()` / `.coalesce()` loop reassignments, or
    multi-branch `.union()` / `.unionByName()` / DAG-reused DataFrames (where
    `optimize=True` exponentially inlines shared upstream subgraphs into
    multi-thousand-line nested queries that trigger BQMS `AttributeNotFound` /
    `Unrecognized name` errors—or extract shared upstream DataFrames as separate
    CTEs and register them via `spark.catalog.add_table(...)`).
*   **Native SQL `UNION` / `MINUS` inside `spark.sql(...)`**: If
    `spark.sql(query)` raises
    `ValueError: Unknown expression type provided in the SQL` in `sqlframe`
    (common on top-level `UNION`, `MINUS`, or `EXCEPT` queries), either wrap as
    `SELECT * FROM (<query>) AS _q` or extract `query` directly as native
    Databricks SQL for Step 3 instead of forcing it through
    `sqlframe.spark.sql()`.
*   **Use one singleton `StandaloneSession` & stub helper views**: Never call
    `spark.catalog._schema.mapping.clear()` or `_temp_views.clear()` (raises
    `AttributeError` / `Unknown table`). For multi-stage pipelines where an
    upstream helper DataFrame/temp view is built via `MINUS`/`UNION` or dynamic
    checks and joined downstream, extract the helper query separately and
    register its schema with `spark.catalog.add_table("<view>", {...})` so
    downstream queries stay compact and modular.
*   **Never invoke a `Column` object as a callable**: Always call
    `F.coalesce(...)` / `F.when(...)` rather than calling a `Column` expression
    (which raises `UnsupportedOperationError: Tried to call a column`).
*   **Single-pass extraction (no cosmetic re-runs)**: Once your `sqlframe`
    script exits `0` with complete queries for all runnable models (passing
    `optimize=False` on `.pivot()`, `F.rand()`, or `>= 5` loop-unrolled
    `.withColumn()` chains), write `sparksql.json` + `schema.yml` and finish
    immediately—never spend extra turns inspecting `sparksql.json` to refactor
    for CTE deduplication or formatting (Step 3 BQMS normalizes SQL).
