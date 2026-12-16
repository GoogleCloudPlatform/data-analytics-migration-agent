---
pattern_id: "PAT-DBX-BQ-DDL-006"
title: "Databricks generated columns to BigQuery (compute-on-write)"
source_dialect: "Databricks Spark SQL / Delta Lake DDL"
target_dialect: "Google Cloud BigQuery Standard SQL (GoogleSQL)"
signatures:
  - "col TYPE GENERATED ALWAYS AS (<expr>)"
  - "ALTER TABLE t ADD COLUMN col TYPE GENERATED ALWAYS AS (<expr>)"
  - "INSERT / INSERT BY NAME / MERGE ... INSERT / UPDATE / CTAS / DataFrame write into a table with a generated column"
  - "tables.yaml: columns[].generated"
triggers:
  - "GENERATED ALWAYS AS ("
  - "delta.generationExpression"
  - "delta.feature.generatedColumns"
  - "generated:"
  - "sourceExpression:"
covers:
  - Delta generated (computed) columns only. Identity columns have their own
    card (`ddl_identity_column.md`, PAT-DBX-BQ-DDL-002), column DEFAULT values
    theirs (`ddl_default_value.md`, PAT-DBX-BQ-DDL-003) and NOT NULL theirs
    (`ddl_not_null_constraint.md`, PAT-DBX-BQ-DDL-001); CHECK constraints are
    out of scope.
complexity: "MEDIUM"
---

# DDL constraints: `GENERATED ALWAYS AS (<expr>)` — compute on write

Scope: this card applies to `col TYPE GENERATED ALWAYS AS (<expr>)` in
`CREATE TABLE` and `ALTER TABLE ... ADD COLUMN`, to `columns[].generated` in the
compiled `tables.yaml` mapping, and to **every writer** of such a table: SQL
`INSERT`, `INSERT ... BY NAME`, `MERGE`, `UPDATE`, typed
`CREATE TABLE ... AS SELECT`, `INSERT OVERWRITE`, and DataFrame writes
(`saveAsTable`, `insertInto`, and the BigQuery connector). It does not apply to
identity columns (`GENERATED ... AS IDENTITY`), which `ddl_identity_column.md`
(PAT-DBX-BQ-DDL-002) covers.

### Background

-   **Delta stores and maintains the value** — a generated column is a physical
    column; Delta computes `<expr>` on every `INSERT`, `MERGE`, and `UPDATE`
    (and recomputes it when a referenced column changes). An explicit value is
    accepted only when it equals the expression
    (`DELTA_VIOLATE_CONSTRAINT_WITH_VALUES` otherwise). The expression is a
    deterministic built-in function of the row's other **non-generated** columns
    (no UDFs, subqueries, aggregates, or references to other generated columns),
    and `PARTITIONED BY (<generated col>)` is a common layout
    (`CAST(ts AS DATE)`, `YEAR(d)`, `date_trunc(...)` give Delta partition
    pruning on predicates over the base column).
-   **BigQuery stores no expression with a column** — there is no
    `GENERATED ALWAYS AS (<expr>)` DDL clause; a column `DEFAULT` may not
    reference other columns; identity columns only cover `INT64` sequences.
    Nothing on BigQuery computes the column automatically: every writer must.
-   **Where the definition lives** — Unity Catalog exposes it as
    `type_json.metadata["delta.generationExpression"]`;
    `gcp-dama-tablemap build` compiles that into `columns[].generated` with
    `sourceExpression` (verbatim Spark SQL) and `dependsOn` (the referenced
    source columns, in table order). For a table created from its mapping, the
    mapping is the source of truth. When translating a `CREATE TABLE` statement,
    the clause in that statement is authoritative for the statement (also for
    tables without a mapping).
-   **What goes wrong without this card** — the column is created as a plain
    nullable column, every translated writer that omits it stores `NULL`, and
    when it is the partition key those rows land silently in BigQuery's
    `__NULL__` partition.

### Quick reference

-   **`col TYPE GENERATED ALWAYS AS (<expr>)`**: emit a **physical** column of
    the mapped type with the expression recorded in a `-- [constraint]` comment;
    never emit the clause, never drop the column, and keep the partition /
    clustering layout from the mapping (rule 1).
-   **Any writer that omits the column** (`INSERT (...)`, `INSERT ... BY NAME`,
    `MERGE ... INSERT`, CTAS, `INSERT OVERWRITE`): append the column and
    `<E(g)>` computed over the written values (rule 2). **`UPDATE` /
    `MERGE ... UPDATE` that assigns a column in `dependsOn`**: append
    `<gen> = <E(g)>` with each assigned column replaced by `(<new_rhs>)` in
    parentheses on whole-identifier boundaries (rule 2).
-   **History load / backfill**: a full-column copy carries the stored values;
    when a load path omitted the column or left stale rows, repair with
    `UPDATE ... WHERE <gen> IS DISTINCT FROM (<E(g)>)` (rule 3).
-   **DataFrame writers**: compute missing generated columns with
    `df = df.withColumn("<sourceName>", F.expr("<sourceExpression>"))` before
    column renaming and before the BigQuery write (rule 4, applied by the
    PySpark skill).
-   **External writers you cannot rewrite**: keep compute-on-write for all
    translated writers and offer `PARTITION BY DATE(<base>)` or a read view only
    under `-- MANUAL REVIEW:` (rule 5).
-   **Translating `sourceExpression` (`<E(g)>`)**: translate `sourceExpression`
    to GoogleSQL using rule 6 and `dialect_spark_sql.md` (mapping column names
    to `targetName`, honoring `spark.sql.session.timeZone` on `TIMESTAMP`
    inputs, using `TRIM(col, ' ')` for space-only Spark `trim`, and typing
    decimal literals as `NUMERIC 'x.y'` with `ROUND(CAST(... AS NUMERIC), s)`);
    when not confident, leave the column out of the write and flag
    `-- MANUAL REVIEW:` (rule 6).

## 1. Generated column in `CREATE TABLE` — physical column, expression recorded

<!-- Why: at the baseline tables.yaml carried no generation expression, so the
agent emitted a plain column and nothing downstream knew it was derived.
BigQuery rejects the clause; the physical column and layout map 1:1. -->

### 1.1 What to emit

-   Emit the column as an ordinary physical column of its `targetType`, in its
    source position, followed by a comment naming the source expression: `--
    [constraint] generated on Databricks: <sourceExpression>; maintained by
    compute-on-write (PAT-DBX-BQ-DDL-006)`.
-   Emit `NOT NULL` only when the mapping has `notNull: true` (or the source DDL
    explicitly declared `NOT NULL`): Delta generated columns are nullable by
    default, and the `NOT NULL` card (`ddl_not_null_constraint.md`) applies as
    usual.
-   Keep `PARTITION BY` and `CLUSTER BY` exactly as the mapping specifies
    (`targetPartitioningColumns` / `targetClusteringColumns`): the column is
    physical on both engines, so the layout maps 1:1. `gcp-dama-tablemap build`
    prints a `Warning:` on stderr when a generated column is a partition or
    clustering key — every writer of that table must follow rule 2 with no
    exception.
-   Drop the Delta table property `'delta.feature.generatedColumns'`.
-   `ALTER TABLE t ADD COLUMN c TYPE GENERATED ALWAYS AS (<expr>)` translates to
    `ALTER TABLE t ADD COLUMN c TYPE` with the same `-- [constraint]` comment,
    followed immediately by the backfill `UPDATE` of rule 3 so existing rows
    receive their computed values.

```sql
-- Databricks
CREATE TABLE c.s.orders (
  order_id INT,
  order_ts TIMESTAMP,
  amount DECIMAL(10,2),
  customer STRING,
  order_date DATE GENERATED ALWAYS AS (CAST(order_ts AS DATE)),
  tax DECIMAL(10,2) GENERATED ALWAYS AS (CAST(amount * 0.1 AS DECIMAL(10,2))),
  customer_uc STRING GENERATED ALWAYS AS (upper(customer)))
USING delta PARTITIONED BY (order_date)
TBLPROPERTIES ('delta.feature.generatedColumns' = 'supported');

-- BigQuery
CREATE TABLE IF NOT EXISTS `p.d.orders` (
  order_id INT64,
  order_ts TIMESTAMP,
  amount NUMERIC(10, 2),
  customer STRING,
  order_date DATE,      -- [constraint] generated on Databricks: CAST(order_ts AS DATE); maintained by compute-on-write (PAT-DBX-BQ-DDL-006)
  tax NUMERIC(10, 2),   -- [constraint] generated on Databricks: CAST(amount * 0.1 AS DECIMAL(10,2)); maintained by compute-on-write (PAT-DBX-BQ-DDL-006)
  customer_uc STRING    -- [constraint] generated on Databricks: upper(customer); maintained by compute-on-write (PAT-DBX-BQ-DDL-006)
)
PARTITION BY order_date;
```

### 1.2 What never to do

-   Never emit `GENERATED ALWAYS AS (<expr>)` or
    `DEFAULT (<expr over other columns>)` in BigQuery DDL — BigQuery rejects
    both.
-   Never drop the generated column or replace the table with a view by default:
    downstream queries select the column by name and BigQuery cannot partition
    or cluster a view. See rule 5 for the narrow external-writer escape hatch.

## 2. Writers — compute on write

<!-- Why: the E2E reproduction showed the agent inlining the expression into
only one notebook INSERT while mapping-path loads, MERGEs, UPDATEs, and
DataFrame writes stored NULL or left derived values stale. Driving every
writer rewrite from columns[].generated makes behaviour deterministic. -->

Let `G` be the generated columns of the target table (from `columns[].generated`
in `gcp-dama-tablemap get`, using each column's `targetName`) and `E(g)` be your
GoogleSQL translation of `generated.sourceExpression` per rule 6 (using target
column names when any column was renamed).

-   **Session time zone on `TIMESTAMP` inputs**: Delta evaluates `TIMESTAMP`
    (`TIMESTAMP_LTZ`) date casts, part extractions, and `date_trunc` / `trunc`
    in the writer's `spark.sql.session.timeZone`, whereas BigQuery `DATE(ts)`,
    `EXTRACT(... FROM ts)`, and `TIMESTAMP_TRUNC(ts, unit)` default to `'UTC'`.
    Unqualified `E(g)` assumes `spark.sql.session.timeZone` is `'UTC'`. When the
    writer explicitly configures a fixed non-UTC zone `<tz>`, pass `<tz>` in
    `E(g)` (`DATE(ts, '<tz>')`, `EXTRACT(... FROM ts AT TIME ZONE '<tz>')`,
    `TIMESTAMP_TRUNC(ts, <unit>, '<tz>')`); when a non-UTC session time zone is
    dynamic or unknown, flag `-- MANUAL REVIEW: verify
    spark.sql.session.timeZone for generated column <g> (BigQuery defaults to
    UTC)` and log a warning.

### 2.1 `INSERT` that omits a generated column

-   **`INSERT INTO t (c1, ..., cn) VALUES (...), (...)`** — append every missing
    `g` in `G` to the column list and compute `E(g)` from the row's own values.
    Rewrite `VALUES` as
    `SELECT ... FROM UNNEST([STRUCT<c1 T1, ..., cn Tn>(...), ...])` with
    explicit field types on the first `STRUCT<...>` (so a `NULL` in row 1 never
    defaults to `INT64` in BigQuery and causes a supertype mismatch across
    rows):

```sql
-- Databricks
INSERT INTO c.s.orders (order_id, order_ts, amount, customer) VALUES
  (1, TIMESTAMP '2026-03-01 10:15:00', 100.00, 'ann'),
  (2, TIMESTAMP '2026-03-02 23:50:00',  50.00, 'bo');

-- BigQuery
-- [constraint] compute-on-write: order_date = DATE(order_ts), tax = ROUND(CAST(amount * NUMERIC '0.1' AS NUMERIC), 2), customer_uc = UPPER(customer)
INSERT INTO `p.d.orders` (order_id, order_ts, amount, customer, order_date, tax, customer_uc)
SELECT order_id, order_ts, amount, customer,
       DATE(order_ts),
       ROUND(CAST(amount * NUMERIC '0.1' AS NUMERIC), 2),
       UPPER(customer)
FROM UNNEST([
  STRUCT<order_id INT64, order_ts TIMESTAMP, amount NUMERIC, customer STRING>(
    1, TIMESTAMP '2026-03-01 10:15:00', NUMERIC '100.00', 'ann'),
  STRUCT(2, TIMESTAMP '2026-03-02 23:50:00', NUMERIC '50.00', 'bo')
]);
```

-   **`INSERT INTO t (c1, ..., cn) SELECT ...`** (including
    `SELECT * FROM src_with_n_cols`) — append every missing `g` to the column
    list and `E(g)` to the `SELECT` list, written over the selected expressions
    (or over a CTE wrapping the `SELECT` when an input expression is non-trivial
    and should not be evaluated twice).
-   **`INSERT INTO t BY NAME SELECT ...`** — Databricks matches columns by name
    and computes omitted generated columns; BigQuery has no `BY NAME` clause.
    Rewrite to `INSERT INTO t (<selected target cols>, <missing g...>) SELECT
    <cols>, <E(g)...> FROM ...`.
-   **`INSERT INTO t (..., g, ...) VALUES (..., <v>, ...)`** — an explicit value
    for `g` passes through unchanged (Delta already enforced `<v> == expr`,
    failing with `DELTA_VIOLATE_CONSTRAINT_WITH_VALUES` otherwise). Still append
    any **other** generated column omitted by the statement.
-   **`INSERT ... VALUES (..., DEFAULT, ...)` for `g`** — replace `DEFAULT` with
    `E(g)` (BigQuery has no default on `g` and would store `NULL`).

### 2.2 `MERGE`

-   **`WHEN NOT MATCHED THEN INSERT (cols) VALUES (vals)`** — append every
    missing `g` in `G` and `E(g)` written over the `USING` source expressions
    (e.g., `DATE(s.order_ts)`).
-   **`WHEN MATCHED THEN UPDATE SET ...`** — check whether any assigned column
    corresponds to a column in `dependsOn(g)` (mapped to `targetName` if
    renamed). For every affected `g`, append `, t.<g> = <E_updated(g)>`, where
    `<E_updated(g)>` is built from `E(g)` by:
    -   replacing each column `d` assigned in `SET` (`t.d = <rhs>`) with
        `(<rhs>)` in parentheses (preserving operator precedence) while
        respecting whole-identifier / token boundaries (never substring-matching
        `d` inside a longer column name such as `id` inside `order_id`), and
    -   qualifying any **unmodified** column `u` in `dependsOn(g)` with the
        target alias (`t.u`) so it is never ambiguous with the `USING` source.
-   **`WHEN NOT MATCHED THEN INSERT *`** / **`WHEN MATCHED THEN UPDATE SET *`**
    — expand to explicit column lists and assignments when the `USING` source
    omits `G`, because BigQuery `INSERT ROW` requires exact schema arity and
    `UPDATE SET *` otherwise overwrites `g` or leaves it `NULL`/stale.

```sql
-- Databricks
MERGE INTO c.s.orders t USING c.s.staging s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET t.order_ts = s.order_ts
WHEN NOT MATCHED THEN INSERT (order_id, order_ts, amount, customer)
  VALUES (s.order_id, s.order_ts, s.amount, s.customer);

-- BigQuery
MERGE INTO `p.d.orders` t USING `p.d.staging` s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET
  t.order_ts = s.order_ts,
  t.order_date = DATE(s.order_ts)                      -- [constraint] compute-on-write (order_ts in dependsOn)
WHEN NOT MATCHED THEN INSERT (order_id, order_ts, amount, customer, order_date, tax, customer_uc)
  VALUES (
    s.order_id, s.order_ts, s.amount, s.customer,
    DATE(s.order_ts),
    ROUND(CAST(s.amount * NUMERIC '0.1' AS NUMERIC), 2),
    UPPER(s.customer)
  );                                                   -- [constraint] compute-on-write
```

### 2.3 `UPDATE`

-   **`UPDATE t SET <col> = <rhs> [, ...] WHERE ...`** — BigQuery evaluates all
    `SET` expressions against the row's **pre-update** values. For every `g` in
    `G` whose `dependsOn` contains any assigned `<col>` (mapped to
    `targetName`), append `, <g> = <E_updated(g)>` replacing each assigned
    column `d` in `E(g)` with `(<rhs>)` in parentheses while respecting
    whole-identifier / token boundaries (never substring-matching `d` inside a
    longer column name such as `id` inside `order_id`; for example, updating
    `amount` to `amount + 10` yields `(amount + 10) * NUMERIC '0.1'`, never
    `amount + 10 * NUMERIC '0.1'`), and qualifying any unmodified column in
    `dependsOn(g)` with the target table alias when an `UPDATE ... FROM` clause
    is present:

```sql
-- Databricks
UPDATE c.s.orders SET amount = amount + 10 WHERE order_id = 1;

-- BigQuery
UPDATE `p.d.orders`
SET amount = amount + 10,
    tax = ROUND(CAST((amount + 10) * NUMERIC '0.1' AS NUMERIC), 2)   -- [constraint] compute-on-write (amount in dependsOn; new value substituted)
WHERE order_id = 1;
```

-   **`UPDATE t SET g = ...`** — Delta rejects direct updates of a generated
    column unless the assigned expression matches the generation rule; if
    encountered, pass through and flag
    `-- MANUAL REVIEW: direct assignment to generated column g`.

### 2.4 Typed `CREATE TABLE ... AS SELECT` and `INSERT OVERWRITE`

-   Include every `g` in `G` in the column list and `E(g) AS g` in the `SELECT`
    list. On Databricks `INSERT OVERWRITE t SELECT ...` (or `REPLACE WHERE`)
    recomputes omitted generated columns when written with a column list or
    `BY NAME`; on BigQuery omitting `g` populates `NULL` across the overwritten
    partitions.

Mark every rewritten writer statement with
`-- [constraint] compute-on-write: <g> = <E(g)>` (a single comment naming all
added/updated generated columns on that statement is sufficient).

## 3. History load and backfill

<!-- Why: full-table exports already contain Delta's stored values, whereas
subset-column loads, synthetic seeding, ADD COLUMN, or a missed writer leave
NULL or stale values that a single BigQuery DML UPDATE can repair. -->

-   **Full-schema bulk copy (`LOAD DATA`, Spark `read.format("delta")` to the
    BigQuery connector, `bq load` of Parquet exported with all columns)**
    carries Delta's stored values directly into BigQuery: no backfill is needed.
    Still run the verification queries in rule 7 before marking the relation
    `MIGRATED`.
-   **Synthetic test data (`gcp-am-prepare-test-data`)**: load base columns into
    a BigQuery staging table (`targetName: <dataset>.__stg_<table>`) and
    `INSERT ... SELECT <base_cols>, <E(g)...>` into the target table so
    `NOT NULL` generated columns never need `DROP NOT NULL` (which BigQuery
    cannot undo).
-   **Load path that omitted a nullable generated column** (subset-column
    export, `ALTER TABLE ... ADD COLUMN`, or a missed writer caught at
    verification): run one idempotent backfill `UPDATE`. BigQuery allows
    updating a partitioning column in DML (rows move automatically out of
    `__NULL__` into their target partitions), and `IS DISTINCT FROM` repairs
    both `NULL` and stale rows while skipping rows whose base column is
    legitimately `NULL`:

```sql
UPDATE `p.d.orders`
SET order_date = DATE(order_ts),
    tax = ROUND(CAST(amount * NUMERIC '0.1' AS NUMERIC), 2),
    customer_uc = UPPER(customer)
WHERE order_date IS DISTINCT FROM DATE(order_ts)
   OR tax IS DISTINCT FROM ROUND(CAST(amount * NUMERIC '0.1' AS NUMERIC), 2)
   OR customer_uc IS DISTINCT FROM UPPER(customer);   -- [constraint] backfill of generated columns
```

## 4. DataFrame writers

<!-- Why: PySpark notebooks write via saveAsTable / insertInto more often than
via SQL, and Spark evaluates sourceExpression natively before column renames. -->

Applied by `gcp-am-translate-python-code-unit-dbx` when translating table writes
(`saveAsTable`, `insertInto`, `.format("delta")`). Because Spark evaluates Spark
SQL natively, compute every missing generated column **before** applying
`sourceName -> targetName` column renames using the verbatim
`generated.sourceExpression`:
`df = df.withColumn("<sourceName>", F.expr("<generated.sourceExpression>"))`,
then apply any `sourceName -> targetName` renames (and positional column
ordering for `insertInto`) before writing to the BigQuery connector. If `df`
already contains `<sourceName>` (for example, a full-width DataFrame passed to
`insertInto`), leave that column unchanged.

```python
# Databricks
df.write.mode("append").saveAsTable("c.s.orders")

# BigQuery (Dataproc PySpark)
from pyspark.sql import functions as F
# [constraint] compute-on-write for generated columns of c.s.orders (PAT-DBX-BQ-DDL-006)
df = (df.withColumn("order_date", F.expr("CAST(order_ts AS DATE)"))
        .withColumn("tax", F.expr("CAST(amount * 0.1 AS DECIMAL(10,2))"))
        .withColumn("customer_uc", F.expr("upper(customer)")))
df.write.format("bigquery").option("table", "p.d.orders").option("partitionField", "order_date").option("partitionType", "DAY").mode("append").save()
```

## 5. Writers you cannot rewrite — external loaders, streaming, views

<!-- Why: compute-on-write covers every writer in the migrated codebase, while
third-party ingestion or Storage Write API streams bypass translated SQL. -->

-   **Default** — physical column + compute-on-write across all translated SQL
    and PySpark writers; downstream views selecting the column need no change
    because the column remains physical.
-   **Partition key with external untranslated writers** — when the expression
    is one BigQuery accepts directly in `PARTITION BY` (`DATE(<timestamp_col>)`,
    `DATE_TRUNC(<date_col>, MONTH | QUARTER | YEAR)`,
    `TIMESTAMP_TRUNC(<ts_col>, HOUR | DAY | MONTH | YEAR)`,
    `DATETIME_TRUNC(<dt_col>, HOUR | DAY | MONTH | YEAR)`, or
    `RANGE_BUCKET(<int_col>, GENERATE_ARRAY(...))`), keep the generated column
    physical and computed in translated writers, and add a `-- MANUAL REVIEW:`
    comment on `PARTITION BY` noting that partitioning on the base column's
    expression (e.g., `PARTITION BY DATE(order_ts)`) prevents `__NULL__`
    partitions from external writers at the cost of moving partition-pruning
    predicates from `order_date` to `order_ts`.
-   **Non-key column with external untranslated writers only** — exposing
    `CREATE VIEW p.d.t AS SELECT *, <E(g)> AS g FROM p.d.t_base` over a base
    table is allowed **only** when `g` is in neither `targetPartitioningColumns`
    nor `targetClusteringColumns` (BigQuery cannot partition or cluster a view).
    Because this renames the physical write target to `t_base` and breaks direct
    `INSERT INTO p.d.t`, never emit it silently: propose it only under
    `-- MANUAL REVIEW:` (and point `bqms-validation` at the view if adopted).
-   **Storage Write API, `tabledata.insertAll`, and raw file `bq load` jobs**
    bypass SQL: the producer must populate `g` client-side or trigger the
    backfill of rule 3 after each load; flag `-- MANUAL REVIEW: generated column
    g is not computed automatically for <loader>`.

## 6. Translating `sourceExpression` to GoogleSQL

<!-- Why: columns[].generated carries sourceExpression verbatim so one place
(this card + dialect_spark_sql.md) owns Spark SQL -> GoogleSQL semantics. -->

Translate `columns[].generated.sourceExpression` to `E(g)` over BigQuery
`targetName` column identifiers using `dialect_spark_sql.md` and these rules:

-   **Date casts and conversions**: `CAST(c AS DATE)` on `TIMESTAMP`,
    `DATETIME`, or `DATE` -> `DATE(c)` (or `DATE(c, '<tz>')` on `TIMESTAMP` when
    the session time zone is a fixed non-UTC `<tz>`, per rule 2);
    `CAST(c AS DATE)` on `STRING` -> `CAST(c AS DATE)`; `to_date(c)` / `date(c)`
    on `TIMESTAMP`, `DATETIME`, or `DATE` -> `DATE(c)`.
-   **Date and time part extraction** (target `INT64`): `year(c)`, `quarter(c)`,
    `month(c)`, `day(c)` / `dayofmonth(c)`, `dayofyear(c)` on `DATE` /
    `DATETIME` / `TIMESTAMP` ->
    `EXTRACT(YEAR | QUARTER | MONTH | DAY | DAYOFYEAR FROM c)`; `hour(c)`,
    `minute(c)`, `second(c)` on `DATETIME` / `TIMESTAMP` / `TIME` ->
    `EXTRACT(HOUR | MINUTE | SECOND FROM c)` (adding `AT TIME ZONE '<tz>'` on
    `TIMESTAMP` when `<tz>` is non-UTC).
-   **Truncation**: `date_trunc('UNIT', c)` ->
    `TIMESTAMP_TRUNC(c, UNIT[, '<tz>'])` / `DATETIME_TRUNC(c, UNIT)` /
    `DATE_TRUNC(c, UNIT)` when `c` and the generated column share that temporal
    type (`'YYYY'`/`'YY'` -> `YEAR`, `'MON'`/`'MM'` -> `MONTH`, `'DD'` -> `DAY`,
    and **`'WEEK'` -> `ISOWEEK`** because Spark `date_trunc('WEEK', ...)`
    truncates to Monday whereas BigQuery `WEEK` defaults to Sunday);
    `trunc(c, 'YEAR' | 'QUARTER' | 'MONTH' | 'WEEK')` -> `DATE_TRUNC(c, ...)`
    (or `DATE_TRUNC(DATE(c[, '<tz>']), ...)` on `TIMESTAMP` / `DATETIME`).
-   **String and numeric unary functions**: `upper(c)` / `lower(c)` ->
    `UPPER(c)` / `LOWER(c)`; 1-argument `trim(c)` / `ltrim(c)` / `rtrim(c)` ->
    `TRIM(c, ' ')` / `LTRIM(c, ' ')` / `RTRIM(c, ' ')` (Spark 1-arg `trim`
    strips ASCII space `' '` only, whereas 1-arg BigQuery `TRIM` strips all
    Unicode whitespace); `abs(c)` -> `ABS(c)`.
-   **Decimal casts and `+` / `-` / `*` arithmetic**:
    `CAST(<arith> AS DECIMAL(p, s))` -> `ROUND(CAST(<bq_arith> AS NUMERIC), s)`
    (or `BIGNUMERIC`), rewriting decimal-point literals `x.y` to `NUMERIC 'x.y'`
    (`BIGNUMERIC 'x.y'` when scale > 9 or target is `BIGNUMERIC`) per
    `dialect_spark_sql.md` section 3 so BigQuery never evaluates decimal math in
    `FLOAT64` or rejects inserts with excess fractional digits; wrap plain `+` /
    `-` / `*` arithmetic in `ROUND(..., scale)` when fractional multiplication
    can exceed the target column's declared `scale`.
-   **Other expressions** (such as `date_format`, `unix_timestamp`, `concat`,
    `coalesce`, `substring`, `/` division, or `CASE ... END`): translate using
    `dialect_spark_sql.md` (never casting to parameterized `NUMERIC(p, s)` and
    never leaving Databricks decimal literals as bare `FLOAT64`). When you
    cannot prove the GoogleSQL expression is value-identical (or when a
    `TIMESTAMP` expression depends on an unknown non-UTC session time zone),
    omit `g` from the write and flag `-- MANUAL REVIEW: generated column g
    expression <sourceExpression> could not be translated safely; column left
    NULL` — never guess on a partition key.

Delta forbids non-deterministic functions, UDFs, and references to other
generated columns, so evaluation order among multiple generated columns on the
same table never matters.

## 7. Verification

<!-- Why: nothing checked derived values or __NULL__ partition row counts
before a relation was marked MIGRATED. -->

Before marking the relation `MIGRATED`, verify every generated column `g` on the
BigQuery target:

```sql
-- 1. Value equality across all rows (expect mismatched = 0)
SELECT COUNTIF(g IS DISTINCT FROM (<E(g)>)) AS mismatched
FROM `p.d.t`;

-- 2. When g is the partition key: __NULL__ partition rows must equal rows where E(g) itself is NULL (0 whenever base column is non-null)
SELECT
  IFNULL((
    SELECT total_rows
    FROM `p.d`.INFORMATION_SCHEMA.PARTITIONS
    WHERE table_name = 't' AND partition_id = '__NULL__'
  ), 0) AS null_partition_rows,
  (SELECT COUNTIF((<E(g)>) IS NULL) FROM `p.d.t`) AS expected_null_rows;
```

`bqms-validation` compares generated columns alongside base columns; any
mismatch after running a migrated job indicates a writer or load path that
missed rule 2 or rule 3.

**Processing summary** — list every generated column (source expression,
GoogleSQL expression used, and whether it is a partition or clustering key),
every writer **rewritten** (file/statement and columns computed), every
**backfill** executed, and every **manual-review** item (untranslated
expression, external writer, proposed base-column `PARTITION BY`, or read view).
