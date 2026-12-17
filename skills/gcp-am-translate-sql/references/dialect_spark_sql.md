# Databricks / Spark SQL Dialect Translation (`spark_sql`)

Use this reference when translating Databricks SQL (`%sql` notebook cells,
`spark.sql(...)` strings, or standalone Databricks `.sql` scripts) to BigQuery
GoogleSQL or Dataproc Spark SQL.

## Contents

*   [1. Engine-Specific Namespace Rules](#1-engine-specific-namespace-rules)
*   [2. Modular Pattern Catalog Usage](#2-modular-pattern-catalog-usage)
*   [3. BigQuery Guardrails](#3-bigquery-guardrails)

## 1. Engine-Specific Namespace Rules

*   **Spark SQL / Delta Catalog on Dataproc Serverless**:
    *   Spark's default `DeltaCatalog` supports **2-level namespaces**
        (`<schema>.<table>`).
    *   Strip the top-level Unity Catalog name from all Spark SQL DDL/DML:
        *   `CREATE SCHEMA IF NOT EXISTS <catalog>.<schema>` ->
            `CREATE SCHEMA IF NOT EXISTS <schema>`
        *   `SELECT ... FROM <catalog>.<schema>.<table>` ->
            `SELECT ... FROM <target_schema>.<target_relation>`
        *   `INSERT INTO <catalog>.<schema>.<table>` ->
            `INSERT INTO <target_schema>.<target_relation>`
*   **BigQuery SQL / Spark BigQuery Connector**:
    *   BigQuery requires **3-level namespaces**
        (`<project>.<dataset>.<table>`).
    *   Map `<catalog>.<schema>.<table>` to `` `<project>.<dataset>.<table>` ``
        (e.g., `` `my-project.silver.slv_corporate_actions_applied` ``). Always
        enclose the 3-level reference in backticks when the GCP project ID
        contains hyphens.

## 2. Modular Pattern Catalog Usage

Specialized Spark SQL dialect translation rules are maintained in modular
pattern cards indexed in Step 3 of `SKILL.md` (`hof_filter`,
`hof_exists_forall`, `ddl_not_null_constraint`, `ddl_default_value`,
`ddl_identity_column`, `ddl_generated_column`, `ddl_tags`, and
`ddl_variant_type`).

Each card states the exact functions it covers in its `signatures:` frontmatter.
A card is authoritative only for those signatures: if the input SQL uses a
higher-order function that no card lists (for example `transform()`,
`aggregate()`, or `zip_with()`), do not adapt another card's templates to it by
analogy. Translate it from the Databricks and BigQuery reference documentation
and the BigQuery guardrails below instead. Cards exist only for constructs that
failed in testing, so a missing card is expected.

*Progressive Disclosure*: When a trigger in the `SKILL.md` routing index
matches, read the referenced pattern card using `view_file` to retrieve the
authoritative BigQuery GoogleSQL rewrite templates and edge-case invariants
(NULL collection guards, strict `WITH OFFSET ... ORDER BY ...` sequence
preservation, and hygienic scoping).

## 3. BigQuery Guardrails

When the target is BigQuery, apply these rules:

*   Always translate the query; never return a constant `SELECT` of a
    precomputed result.
*   Never cast to a parameterized type such as `NUMERIC(p, s)`,
    `BIGNUMERIC(p, s)` or `STRING(n)`; cast to the plain type, and when the
    scale matters round after the cast: `ROUND(CAST(x AS NUMERIC), s)` (or
    `BIGNUMERIC`).
*   A Databricks numeric literal with a decimal point is DECIMAL: as an
    arithmetic operand emit `NUMERIC 'x.y'` (`BIGNUMERIC` if scale > 9), for
    example `x / NUMERIC '3600.0'`, never a bare `x.y` (FLOAT64 in BigQuery)
    unless the source has a `D` suffix or an exponent, or casts to `DOUBLE`.
    Keep percentile fractions bare
    (`PERCENTILE_CONT(x, 0.5) OVER (PARTITION BY k)`): `percentile`,
    `percentile_cont` and `median` return DOUBLE in Databricks, so the result
    must stay FLOAT64.
*   `CREATE OR REPLACE TABLE t SHALLOW CLONE s` becomes
    `CREATE OR REPLACE TABLE t CLONE s`; keep `OR REPLACE`.
*   `CREATE [OR REPLACE] TEMP[ORARY] FUNCTION` becomes `CREATE TEMP FUNCTION`
    with no `OR REPLACE`, and a temporary SQL function takes no
    `OPTIONS(description=...)`; BigQuery rejects both, so turn a `COMMENT` into
    a `--` comment.
*   BigQuery has no temporary views: replace
    `CREATE [OR REPLACE] TEMP[ORARY] VIEW v AS q` with a CTE or
    `CREATE TEMP TABLE v AS q`.
*   Put every `DECLARE` at the start of the script or `BEGIN` block, before any
    other statement.
*   `INSERT INTO t REPLACE WHERE p SELECT ...` becomes `DELETE FROM t WHERE p`
    followed by `INSERT INTO t SELECT ...` in one transaction.
*   Never add `SAFE.` to `JSON_VALUE`, `JSON_QUERY` or `JSON_EXTRACT*` on a
    STRING; BigQuery rejects it. `SAFE.PARSE_JSON` is valid.
*   In an aggregate `ORDER BY` (for example in `ARRAY_AGG`), BigQuery rejects
    `ASC NULLS LAST`; order by `x IS NULL, x` instead.
*   `RANGE BETWEEN INTERVAL n DAYS PRECEDING` over a DATE: order by
    `UNIX_DATE(d)` and use `RANGE BETWEEN n PRECEDING`.
*   BigQuery has no `GROUPING_ID`: build the bitmask from `GROUPING`, for
    example `GROUPING(a) * 2 + GROUPING(b)` for `GROUPING_ID(a, b)`.
*   `a <=> b` on STRUCT: compare `(a IS NULL) = (b IS NULL)` and each field with
    `IS NOT DISTINCT FROM`, which rejects STRUCT.
*   `GREATEST` and `LEAST` skip NULL arguments in Databricks but return NULL in
    BigQuery: for two arguments use `COALESCE(GREATEST(a, b), a, b)` and
    `COALESCE(LEAST(a, b), a, b)`; for more, use
    `(SELECT MAX(v) FROM UNNEST([a, b, c]) AS v)` (or `MIN`), but not inside
    `UPDATE` or `MERGE` `SET`.
*   BigQuery rejects a correlated subquery in `UPDATE` or `MERGE` `SET`: compute
    the value in the `FROM` or `USING` source.
*   BigQuery rejects a correlated subquery over another table that it cannot
    de-correlate, such as `LATERAL (... ORDER BY o LIMIT n)` or
    `UNNEST(ARRAY(SELECT ... WHERE t.k = outer.k ... LIMIT n))`: join the inner
    query on `k`, filtered with
    `QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY o) <= n`, and keep the
    source join type (`LEFT JOIN LATERAL` becomes `LEFT JOIN`, `JOIN LATERAL`
    stays `JOIN`).
*   `zip_with(a, b, f)`: return NULL when either array is NULL, otherwise loop
    over `GENERATE_ARRAY(0, GREATEST(ARRAY_LENGTH(a), ARRAY_LENGTH(b)) - 1)`
    with `a[SAFE_OFFSET(i)]` and `b[SAFE_OFFSET(i)]`; never `FULL JOIN` two
    `UNNEST`s.
*   When the order of exploded elements matters, use
    `UNNEST(arr) AS x WITH OFFSET AS pos` and order by `pos`.
*   **ANSI Mode & `try_*` Scoping (`ansi_enabled`)**: Respect `ansi_enabled`
    only for functions whose base form depends on ANSI mode (`/`, `div`, `%`,
    `mod`, `pmod`, `CAST`, `::`, `to_date`, `to_timestamp`, `unix_timestamp`,
    `make_date`, `make_timestamp*`, `make_interval`, `parse_url`, `arr[i]`,
    `element_at(arr, i)`, `size(arr)`, and `cardinality(arr)`). Do **not** wrap
    always-strict base functions (`parse_json`, `to_number`, `to_binary`,
    `parse_timestamp`, `url_decode`, `validate_utf8`, `variant_get`,
    `aes_decrypt`, `zstd_decompress`, `ip_*`, `to_geography`, `to_geometry`,
    `h3_validate`, `assert_true`, `raise_error`) in `SAFE.`/`SAFE_CAST` when
    `ansi_enabled = false`—they error in both modes, and only their `try_*` /
    `h3_try_*` twins return `NULL`. Furthermore, `try_f(arg)` (and `TRY_CAST` /
    `?::`) **only** makes `f`'s own operation (and implicit coercion of `arg`)
    lenient; nested sub-expressions inside `arg` still follow `ansi_enabled` or
    their own fixed strictness.
*   **Division, Modulo & Arithmetic (`/` vs `SAFE_DIVIDE`, `div`, `mod`,
    `try_*`)**:
    *   When `ansi_enabled = false` (Spark <= 3.5 / DBR <= 16.x default):
        Databricks division by zero returns `NULL` rather than failing. Rewrite
        division on column expressions (`a / b`) to `SAFE_DIVIDE(a, b)` (static
        non-zero divisors such as `x / 100` or `x / NUMERIC '3600.0'` may remain
        `/`), `DIV(a, b)` to `IF(b = 0, NULL, DIV(a, b))`, `MOD(a, b)` to
        `MOD(a, NULLIF(b, 0))`, and `pmod(a, b)` on integer/decimal operands to
        `IF(MOD(a, NULLIF(b, 0)) < 0, MOD(MOD(a, NULLIF(b, 0)) + b, NULLIF(b,
        0)), MOD(a, NULLIF(b, 0)))` (adding `b` only when the remainder is
        negative, so `a > 0` with `b < 0` preserves Spark's `Pmod` sign; for
        `FLOAT64`, let `r = a - TRUNC(SAFE_DIVIDE(a, b)) * b` and emit
        `IF(r < 0 AND b > 0, r + b, r)`). Integer `+`, `-`, `*`, `sum`, and
        `abs(INT_MIN)` wrap around in non-ANSI Spark whereas BigQuery throws on
        `INT64` overflow; keep `+`, `-`, `*`, `ABS(x)` (use
        `SAFE_ADD`/`SAFE.ABS` only when `NULL`-on-overflow is desired).
    *   When `ansi_enabled = true` (Databricks SQL Warehouses and DBR 17.0+ /
        Spark 4.0+ default): Division or modulo by zero raises a runtime error
        (matching BigQuery `/`, `DIV`, `MOD`). Retain `a / b`, `DIV(a, b)`, and
        `MOD(a, b)`, and rewrite `pmod(a, b)` (where BQMS emits unguarded
        `mod(mod(a, b) + b, b)`) to
        `IF(MOD(a, b) < 0, MOD(MOD(a, b) + b, b), MOD(a, b))` (or for `FLOAT64`,
        `IF(r < 0 AND b > 0, r + b, r)` with `r = a - TRUNC(a / b) * b`).
    *   In **both** modes: Rewrite explicit `TRY_DIVIDE(a, b)` (which BQMS
        leaves untranslated or rejects with
        `EmitterFailure: SafeDivideNumericNumericAsDoubleOpcode` on `DECIMAL` /
        `NUMERIC` operands) directly to `SAFE_DIVIDE(a, b)` in GoogleSQL
        (preserving `NUMERIC` precision by stripping spurious
        `CAST(b AS FLOAT64)` when both operands are `NUMERIC`), `TRY_MOD(a, b)`
        to `MOD(a, NULLIF(b, 0))`, integer `TRY_SUM(x)` to
        `SAFE_CAST(SUM(CAST(x AS BIGNUMERIC)) AS INT64)` (returning `NULL` for
        overflowing groups), numeric `TRY_AVG(x)` to `AVG(x)`, and strip
        spurious `CAST(... AS FLOAT64)` on `INT4` arguments in
        `SAFE_ADD`/`SAFE_SUBTRACT`/`SAFE_MULTIPLY` (or rewrite temporal
        `safe_add(dt, INTERVAL ...)` to `DATE_ADD`/`TIMESTAMP_ADD`; note
        BigQuery max year is `9999`).
*   **Type Casting (`CAST`, `::`, `TRY_CAST`, `?::` & Float-to-Int
    Truncation)**:
    *   Pre-sanitize `TRY_CAST(x AS T)` and `x ?:: T` before calling BQMS (as
        BQMS's Spark parser fails on `TRY_CAST(... AS ...)` and `?::`), and emit
        `SAFE_CAST(x AS T)` in both modes. Normalize `x :: T` to `CAST(x AS T)`.
    *   For float/decimal-to-integer casts (`CAST(float_col AS INT64)`), Spark
        truncates toward zero (`1.9` -> `1`) whereas BigQuery `CAST` rounds half
        away from zero (`1.9` -> `2`); use `CAST(TRUNC(float_col) AS INT64)` in
        ANSI mode and `SAFE_CAST(TRUNC(float_col) AS INT64)` in Non-ANSI mode
        (and for `TRY_CAST` / `?::`).
    *   When `ansi_enabled = false`: Invalid string casts return `NULL` in
        Databricks; translate string-to-numeric/date/timestamp/boolean `CAST` /
        `::` to `SAFE_CAST(x AS ...)`. When `ansi_enabled = true`: Retain strict
        `CAST(x AS ...)`.
*   **Array & Map Indexing (`arr[i]`, `get`, `element_at`, `try_element_at`)**:
    *   0-based `get(arr, i)` always returns `NULL` on out-of-bounds in both
        modes: translate to `arr[SAFE_OFFSET(i)]`.
    *   0-based `arr[i]`: BQMS emits `arr[SAFE_OFFSET(i)]`. Keep
        `arr[SAFE_OFFSET(i)]` when `ansi_enabled = false`, and rewrite to
        `arr[OFFSET(i)]` when `ansi_enabled = true` (unless the user explicitly
        requests lenient out-of-bounds handling).
    *   1-based `element_at(arr, i)` and `try_element_at(arr, i)` (which fail in
        BQMS): Null-intolerant (`NULL` when `arr` or `i` is `NULL`, even when
        `i = 0`); for non-null inputs, index `0` raises `INVALID_INDEX_OF_ZERO`
        in **both** modes even in `try_element_at`. For `try_element_at` (both
        modes) and `element_at` when `ansi_enabled = false`, rewrite positive
        literal `i > 0` to `arr[SAFE_ORDINAL(i)]`, negative literal `i < 0` to
        `arr[SAFE_OFFSET(ARRAY_LENGTH(arr) + i)]`, and dynamic `i` to `CASE WHEN
        arr IS NULL THEN NULL WHEN i > 0 THEN arr[SAFE_ORDINAL(i)] WHEN i < 0
        THEN arr[SAFE_OFFSET(ARRAY_LENGTH(arr) + i)] WHEN i = 0 THEN
        ERROR('INVALID_INDEX_OF_ZERO') ELSE NULL END`. For `element_at` when
        `ansi_enabled = true`, use `arr[ORDINAL(i)]` and
        `arr[OFFSET(ARRAY_LENGTH(arr) + i)]` in the `i > 0` and `i < 0` branches
        (keeping the leading `WHEN arr IS NULL THEN NULL` and
        `WHEN i = 0 THEN ERROR('INVALID_INDEX_OF_ZERO')`). For `MAP` represented
        as `ARRAY<STRUCT<key, value>>`, missing keys always return `NULL` in
        both modes: rewrite to `IF(map IS NULL OR k IS NULL, NULL, (SELECT value
        FROM UNNEST(map) WHERE key = k LIMIT 1))`.
*   **Array Size on NULL (`size(arr)`, `cardinality(arr)`)**:
    *   When `ansi_enabled = true`: `size(arr)` and `cardinality(arr)` of a NULL
        array return `NULL`: use `ARRAY_LENGTH(arr)`.
    *   When `ansi_enabled = false`: `size(arr)` and `cardinality(arr)` of a
        NULL array return `-1`: use `IFNULL(ARRAY_LENGTH(arr), -1)`.
*   **Date, Timestamp & Interval Constructors and Parsers (`to_date`,
    `to_timestamp`, `parse_timestamp`, `make_date`, `make_timestamp*`,
    `make_interval`)**:
    *   In **both** modes: Rewrite `try_to_date(s[, fmt])` to
        `SAFE_CAST(REGEXP_EXTRACT(s, r'^([^ ]*)') AS DATE)` /
        `SAFE.PARSE_DATE(bq_fmt, s)`, `try_to_timestamp(s[, fmt])` and
        `try_parse_timestamp(s[, fmt])` to `SAFE_CAST(s AS TIMESTAMP)` /
        `SAFE.PARSE_TIMESTAMP(bq_fmt, s)`, `try_make_timestamp[_ltz/_ntz]` to
        `SAFE.DATETIME(...)` / `SAFE.TIMESTAMP(SAFE.DATETIME(...)[, tz])`, and
        `try_make_interval(y, mo, w, d, h, mi, s)` to `SAFE.MAKE_INTERVAL(year
        => y, month => mo, day => w * 7 + d, hour => h, minute => mi, second =>
        CAST(TRUNC(s) AS INT64))`. Unlike `to_timestamp`,
        **`parse_timestamp(s[, fmt])` always errors in both modes**: rewrite to
        strict `CAST(s AS TIMESTAMP)` / `PARSE_TIMESTAMP(bq_fmt, s)` regardless
        of `ansi_enabled`.
    *   When `ansi_enabled = false`: Rewrite 1-arg `to_timestamp(s)` to
        `SAFE_CAST(s AS TIMESTAMP)`, `unix_timestamp` inner parse to
        `UNIX_SECONDS(SAFE_CAST(s AS TIMESTAMP))` /
        `UNIX_SECONDS(SAFE.PARSE_TIMESTAMP(bq_fmt, s))`, `make_date` to
        `SAFE.DATE(y, m, d)`, `make_timestamp[_ltz/_ntz]` to
        `SAFE.DATETIME(...)` / `SAFE.TIMESTAMP(SAFE.DATETIME(...)[, tz])`, and
        `make_interval` to `SAFE.MAKE_INTERVAL(...)` (keeping BQMS's safe
        `to_date` and 2-arg `to_timestamp`).
    *   When `ansi_enabled = true`: Keep strict `CAST(s AS TIMESTAMP)`,
        `DATE(y, m, d)`, `DATETIME(...)` / `TIMESTAMP(DATETIME(...)[, tz])`, and
        `MAKE_INTERVAL(...)`, and rewrite BQMS's safe `to_date` / 2-arg
        `to_timestamp` to strict `CAST` / `PARSE_DATE` / `PARSE_TIMESTAMP`
        (unless the user explicitly requests lenient parsing).
*   **Always-Strict (`2b`) vs. `try_*` JSON/Variant, Number, Binary, URL, UTF-8,
    IP, Geospatial, Crypto & Assertions**:
    *   In Databricks, the base forms below **always error on invalid input even
        when `ansi_enabled = false`**, while `unhex` and all `try_*` /
        `h3_try_*` forms return `NULL` in **both** modes:
        *   **JSON / Variant**: `parse_json(s)` -> strict `PARSE_JSON(s)` (both
            modes); `try_parse_json(s)` -> `SAFE.PARSE_JSON(s)`.
            `variant_get(v, p[, t])` -> `JSON_QUERY(v, p)` or strict
            `CAST(JSON_VALUE(v, p) AS BQ_TYPE)` (both modes); `try_variant_get`
            -> `SAFE_CAST(JSON_VALUE(v, p) AS BQ_TYPE)`.
        *   **Number & Binary**: `to_number(s, fmt)` -> strict
            `CAST(REGEXP_REPLACE(s, r'[\$,]', '') AS NUMERIC)` (both modes; use
            `CASE` sign handling when `fmt` has `PR`/`MI`, never
            `CAST ... FORMAT`); `try_to_number` -> `SAFE_CAST(...)`.
            `to_binary(s, 'HEX' | 'BASE64')` -> strict `FROM_HEX(s)` /
            `FROM_BASE64(s)` (both modes); `try_to_binary` and `unhex(s)` ->
            `SAFE.FROM_HEX(s)` / `SAFE.FROM_BASE64(s)`.
        *   **URL & UTF-8**: `parse_url(u, part)` -> `NET.HOST(u)` / regex
            (`ansi_enabled = true`) vs. `SAFE.NET.HOST(u)` / regex
            (`ansi_enabled = false` and `try_parse_url` in both modes; never
            `bqutil.fn.*`). `url_decode(s)` (errors in both modes) vs.
            `try_url_decode(s)` (`NULL` in both modes) -> JS UDF with
            `decodeURIComponent(s.replace(/\+/g, ' '))` (wrapped in `try/catch`
            returning `null` only for `try_url_decode`). `validate_utf8(b)` ->
            `CAST(b AS STRING)`, `try_validate_utf8(b)` ->
            `SAFE_CAST(b AS STRING)`, `is_valid_utf8(b)` ->
            `IF(b IS NULL, NULL, SAFE_CAST(b AS STRING) IS NOT NULL)`,
            `make_valid_utf8(b)` -> `SAFE_CONVERT_BYTES_TO_STRING(b)`.
        *   **IP, Geospatial, H3, Crypto, Compression & Errors**: `ip_as_binary`
            -> `NET.IP_FROM_STRING` vs. `try_ip_as_binary` ->
            `NET.SAFE_IP_FROM_STRING`; `ip_as_string` -> `NET.IP_TO_STRING` vs.
            `try_ip_as_string` -> `SAFE.NET.IP_TO_STRING` (`ip_host`/`ip_cidr`
            vs. `try_ip_*` via strict vs. `SAFE.NET.*`).
            `to_geography`/`to_geometry` -> strict `ST_GEOGFROMTEXT` /
            `ST_GEOGFROMGEOJSON` / `ST_GEOGFROMWKB` (both modes) vs.
            `try_to_geography`/`try_to_geometry` -> `SAFE.ST_GEOGFROM*`.
            `h3_validate`/`h3_try_*`, `aes_decrypt`/`try_aes_decrypt`, and
            `zstd_decompress`/`try_zstd_decompress` -> UDFs (or KMS
            `AEAD.DECRYPT_BYTES` / `SAFE.AEAD.DECRYPT_BYTES`) preserving error
            vs. `NULL` in both modes. `assert_true(c[, m])` ->
            `IF(c, CAST(NULL AS STRING), ERROR(IFNULL(m, 'assertion failed')))`;
            `raise_error(m)` -> `ERROR(m)`.
*   `date_format` single-letter tokens such as `d` are not zero-padded: use
    `%-d`, never `%d` or `%e`.
*   `ROUND` takes a rounding mode only for NUMERIC and BIGNUMERIC, and only
    `'ROUND_HALF_EVEN'` or `'ROUND_HALF_AWAY_FROM_ZERO'`; `bround(x, n)` becomes
    `ROUND(CAST(x AS NUMERIC), n, 'ROUND_HALF_EVEN')`.
*   BigQuery has no `%` operator: `a % b` becomes `MOD(a, b)`.
*   BigQuery has no `COUNT_IF`: `count_if(cond)` becomes `COUNTIF(cond)`.
*   **3-Arg Temporal Functions (`DATE_ADD`, `TIMESTAMPADD`, `DATEDIFF`,
    `TIMESTAMPDIFF`)**: BQMS expects 2-arg Spark `date_add(dt, days)` /
    `datediff(end, start)` and rejects 3-arg forms (`DATE_ADD(unit, n, ts)` /
    `DATEDIFF(unit, start, end)`). Do **not** rewrite `DATE_ADD(YEAR, n, ts)` to
    `ADD_MONTHS(ts, n)` (12x off and truncates `TIMESTAMP`). Translate directly
    to BigQuery GoogleSQL:
    *   `DATE` inputs: `DATE_ADD(dt, INTERVAL n unit)` (supports `DAY`, `WEEK`,
        `MONTH`, `QUARTER`, `YEAR`).
    *   `DATETIME` / `TIMESTAMP` inputs (`DATE_ADD` / `TIMESTAMPADD`):
        `DATETIME_ADD(dt, INTERVAL n unit)`,
        `TIMESTAMP_ADD(ts, INTERVAL n unit)` (for `MICROSECOND`..`DAY`),
        `TIMESTAMP_ADD(ts, INTERVAL 7 * n DAY)` or
        `TIMESTAMP(DATETIME_ADD(DATETIME(ts), INTERVAL n WEEK))` for `WEEK`, or
        `TIMESTAMP(DATETIME_ADD(DATETIME(ts), INTERVAL n unit))` when adding
        `MONTH`/`QUARTER`/`YEAR` to a `TIMESTAMP`.
    *   `DATEDIFF(unit, start, end)` / `TIMESTAMPDIFF(unit, start, end)`:
        *   `DATE` inputs with `DAY` or `WEEK`: `DATE_DIFF(end, start, DAY)` for
            `DAY`; `DIV(DATE_DIFF(end, start, DAY), 7)` for `WEEK` (unlike
            `DATE_DIFF(..., WEEK)`, which counts Sunday boundaries).
        *   `TIMESTAMP` inputs with `MICROSECOND`..`DAY` or `WEEK`:
            `TIMESTAMP_DIFF(end, start, unit)` for `MICROSECOND`..`DAY` (already
            counts whole elapsed units);
            `DIV(TIMESTAMP_DIFF(end, start, DAY), 7)` for `WEEK`.
        *   `DATE`, `DATETIME`, or `TIMESTAMP` inputs with
            `MONTH`/`QUARTER`/`YEAR`: BigQuery `DATE_DIFF` / `DATETIME_DIFF`
            counts calendar boundaries rather than elapsed whole units, and
            `DATETIME_ADD` clamps month-end dates (e.g., Jan 31 + 1 month -> Feb
            28), which silently returns `1` instead of `0` for partial months.
            Unify all three input types onto a single day-and-time comparison
            (assuming UTC for `DATETIME(ts)`; pass
            `DATETIME(ts, '<session_tz>')` if the source Databricks session uses
            a non-UTC `spark.sql.session.timeZone`): let `s = DATETIME(start)`
            and `e = DATETIME(end)` (for `DATE` inputs, `TIME(s) = TIME(e)` so
            `e_date = e`), compute `e_date = CASE WHEN DATE(e) > DATE(s) AND
            TIME(e) < TIME(s) THEN DATE_SUB(DATE(e), INTERVAL 1 DAY) WHEN
            DATE(e) < DATE(s) AND TIME(e) > TIME(s) THEN DATE_ADD(DATE(e),
            INTERVAL 1 DAY) ELSE DATE(e) END`, then compute whole elapsed months
            `m = DATE_DIFF(e_date, DATE(s), MONTH) - IF(e_date > DATE(s) AND
            EXTRACT(DAY FROM e_date) < EXTRACT(DAY FROM DATE(s)), 1, 0) +
            IF(e_date < DATE(s) AND EXTRACT(DAY FROM e_date) > EXTRACT(DAY FROM
            DATE(s)), 1, 0)` (so both `DATE'2021-01-31'` to `DATE'2021-02-28'`
            and `TIMESTAMP'2021-02-28 12:00:00'` to
            `TIMESTAMP'2021-03-28 11:59:59'` yield `0`, not `1`), and return `m`
            for `MONTH`, `DIV(m, 3)` for `QUARTER`, or `DIV(m, 12)` for `YEAR`.
*   **BQMS SparkSQL Parser & Emitter Gaps (Pre-BQMS SparkSQL vs. Direct
    GoogleSQL)**:
    *   `EXPLODE(MAP(...))` / `CREATE_MAP` (`NoTargetSupportForUnnest`): rewrite
        in SparkSQL pre-BQMS to `LATERAL VIEW EXPLODE(ARRAY(NAMED_STRUCT('key',
        k1, 'value', v1), ...)) m AS kv` and project
        `kv.key AS key, kv.value AS value`, or directly in GoogleSQL to `CROSS
        JOIN UNNEST([STRUCT(CAST(k1 AS STRING) AS key, v1 AS value), ...])`.
    *   `EXPLODE(SEQUENCE(to_date(a), to_date(b), INTERVAL 1 DAY))`
        (`EmitterFailure: UnnestGeneratorFromArrayOpcode`): translate directly
        in GoogleSQL to
        `UNNEST(GENERATE_DATE_ARRAY(DATE(a), DATE(b), INTERVAL 1 DAY))` and keep
        case-consistent column aliases across `UNION` / `UNION ALL` branches.
    *   Spark `PIVOT` CTEs (`AttributeNotFound` in BQMS): preserve the source
        `PIVOT`'s own aggregate function `<AGG>` (e.g., `SUM`, `COUNT`, `AVG`,
        `MIN`, `MAX`—never substitute `MAX`/`ANY_VALUE` when the source
        aggregates with `SUM`/`COUNT`/`AVG` over multiple rows per group) by
        rewriting to conditional `GROUP BY` aggregation
        (`<AGG>(CASE WHEN k = '...' THEN v END)` in SparkSQL pre-BQMS or
        `<AGG>(IF(k = '...', v, NULL))` in GoogleSQL), or translate directly to
        BigQuery's native `PIVOT(<AGG>(v) FOR k IN (...))` operator.
    *   `STACK(n, ...)` (`NoSuchFunction`): rewrite pre-BQMS to `UNION ALL`
        branches or directly in GoogleSQL to `CROSS JOIN UNNEST([STRUCT(...)])`
        / `UNPIVOT`.
    *   `LEFT ANTI JOIN` / `LEFT SEMI JOIN` (`NoTargetSupportForFeature`):
        rewrite pre-BQMS to `WHERE NOT EXISTS (SELECT 1 FROM b WHERE cond)` /
        `WHERE EXISTS (SELECT 1 FROM b WHERE cond)` (verifying null-key
        semantics and preventing row fan-out).
    *   Colon-prefixed aliases (`AS :name`): strip leading `:` or quote with
        backticks before calling BQMS (BQMS parses unquoted `:name` as a bind
        parameter).
    *   Post-BQMS cleanup: strip BQMS diagnostic comments
        (`/* expression of unknown or erroneous type */`) and parenthesize `OR`
        group-membership predicates before combining with `AND` row filters.
