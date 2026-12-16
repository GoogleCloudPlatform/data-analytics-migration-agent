# Troubleshooting & Known Limitations

## Contents

-   [1. Java Version Compatibility & JVM Flags](#1-java-version-compatibility-jvm-flags)
-   [2. Disabling Arrow in Databricks JDBC](#2-disabling-arrow-in-databricks-jdbc)
-   [3. NullPointerException on Empty Tables in Hash Aggregate Mode](#3-nullpointerexception-on-empty-tables-in-hash-aggregate-mode)
-   [4. String/Timestamp Comparison Keys on Databricks](#4-stringtimestamp-comparison-keys-on-databricks)
-   [5. Values Exceeding NUMERIC Range during Sample Load](#5-values-exceeding-numeric-range-during-sample-load)
-   [6. Table Name Identical to Column Name (BigQuery Struct Cast Error)](#6-table-name-identical-to-column-name-bigquery-struct-cast-error)
-   [7. Upgrading over an existing `validation_results` dataset](#7-upgrading-over-an-existing-validation_results-dataset)
-   [8. Primary Key Discovery Warnings on Databricks Unity Catalog](#8-primary-key-discovery-warnings-on-databricks-unity-catalog)
-   [9. Missing Connection Scope (`catalog`, `schema`, `database`, or `dataset` is required)](#9-missing-connection-scope-catalog-schema-database-or-dataset-is-required)
-   [10. Typed Temporal Literals in `whereClause` Fail Joined-Table Creation](#10-typed-temporal-literals-in-whereclause-fail-joined-table-creation)
-   [11. Empty `tables: []` Output from `run discover --tables-yaml`](#11-empty-tables-output-from-run-discover---tables-yaml)

Symptoms, causes, and workarounds for known errors of the BQMS Validation CLI.
Connection and table naming constraints are in `SKILL.md` (Troubleshooting &
Known Limitations).

## 1. Java Version Compatibility & JVM Flags

The validation tool relies on Hadoop libraries and Apache Arrow, which have
strict compatibility issues with newer JDKs:

-   **Hadoop Security (`getSubject` Exception)**: On Java 23+, Hadoop's
    authentication mechanism throws
    `java.lang.UnsupportedOperationException: getSubject is not supported`. On
    Java 24+, using `-Djava.security.manager=allow` is also rejected.
    -   **Resolution**: Run the tool under JDK 11 to 21 (`SKILL.md`, Verify Java
        Version Compatibility, explains how to find one).
-   **Arrow Memory Buffers on Java 17+**: Apache Arrow requires access to JVM
    internal buffers. You must pass the following VM flags to the `java`
    execution command:

    ```bash
    --add-opens=java.base/java.nio=ALL-UNNAMED
    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
    ```

## 2. Disabling Arrow in Databricks JDBC

If you experience Arrow deserialization errors (e.g.
`sun.misc.Unsafe or java.nio.DirectByteBuffer.<init>(long, int) not available`),
you can disable Arrow by appending `;EnableArrow=0` to the `httpPath` in your
connection configuration:

```yaml
connections:
  source:
    dialect: databricks
    host: <databricks-workspace-host>
    httpPath: /sql/1.0/warehouses/<warehouse-id>;EnableArrow=0
    catalog: <databricks-catalog>
    schema: <default-databricks-schema>
```

## 3. NullPointerException on Empty Tables in Hash Aggregate Mode

When performing comparisons in **Hash Aggregate mode** (where tables have no
primary keys or comparison keys configured) and the tables are **empty**, the
tool will fail with a `NullPointerException` in `countSourceOnlyRows` or
`countTargetOnlyRows`.

-   **Reason**: The comparison query uses `SUM(GREATEST(...))` which evaluates
    to `NULL` on an empty table instead of `0`. The tool does not null-check the
    returned result.
-   **Workaround**: Ensure that both source and target tables are seeded with at
    least one row of mock data before running validation.

## 4. String/Timestamp Comparison Keys on Databricks

-   **Symptom**: Pre-flight fails with `[ERROR] Pre-flight check failed: Source
    table '<table>' not found or inaccessible. Error: [Databricks][JDBC](10140)
    Error converting value to long.` The table exists; the error comes from the
    source table statistics query (`DatabricksDialectConnector.getTableStats`),
    which reads the MIN/MAX of the comparison key as a number.
-   **When**: A Databricks table has a string or timestamp comparison key, for
    example set with `sourceTable.comparisonKeys`. On `0.7.22` this fails even
    with `strategy: BRUTE_FORCE` or `disablePartitioning: true` (verified).
-   **Workarounds**:
    -   Use a numeric key column if the table has one, or leave `comparisonKeys`
        unset so the tool compares rows without keys (see
        [Primary Key Discovery Warnings on Databricks Unity Catalog](#8-primary-key-discovery-warnings-on-databricks-unity-catalog)).
    -   **BigQuery-to-BigQuery Validation**: Mirror source snapshots into a
        BigQuery staging dataset (BQMS Data Transfer Service or BigQuery Cloud
        Extractor) and validate between BigQuery datasets.
    -   **Custom SQL Validation Pillar (`--code`)**: Compare aggregate net
        volumes, row counts, and checksums with custom queries on both sides.

## 5. Values Exceeding NUMERIC Range during Sample Load

-   **Symptom**: The validation run fails during the `DATA` pillar with `Failed
    to load sample rows into native table: BigQuery job failed: The value for
    column '...' is out of valid NUMERIC range: Value is out of range after
    scaling to NUMERIC type`.

-   **Reason**: The tool extracts sample data from the source using `SELECT *`
    and attempts to load it into a temporary BigQuery table. If a column
    contains values that exceed BigQuery's default `NUMERIC` range (even if the
    target table uses `BIGNUMERIC` to support it), the load job fails. Defining
    `exclude: ["column_name"]` in `columnSettings` only excludes the column from
    the final comparison query, **not** from the initial extraction and load
    steps.

-   **Workaround (Source & Target Views)**:

    1.  Create a view on the source (Databricks) selecting only the columns you
        want to validate (excluding the problematic column).
    2.  Create a corresponding view on the target (BigQuery) with the same
        column selection.
    3.  Configure `validation-config.yaml` to point to these views instead of
        the base tables.

## 6. Table Name Identical to Column Name (BigQuery Struct Cast Error)

-   **Symptom**: Validation fails with
    `BigQuery query failed: Invalid cast from STRUCT<...> to BIGNUMERIC` (or
    other type) during the `AGGREGATE` or `DATA` pillars.
-   **Reason**: If a table has a column with the exact same name as the table
    itself, the unqualified queries generated by the validation tool cause
    BigQuery to resolve the column name as the table range variable
    (representing the whole row as a `STRUCT`), failing the cast.

-   **Workaround (Target View)**:

    1.  Create a view in BigQuery with a different name (e.g., prefix with `v_`)
        that selects all columns from the table (e.g.,
        `CREATE VIEW v_daily_revenue AS SELECT * FROM daily_revenue`).
    2.  In `validation-config.yaml`, map the source table to this target view
        name. Because the table/view name in the query (`v_daily_revenue`) no
        longer matches the column name (`daily_revenue`), BigQuery will resolve
        the column correctly.

## 7. Upgrading over an existing `validation_results` dataset

-   **Symptom**: After upgrading from a legacy release (for example `0.4.3`),
    every run logs `SEVERE: Failed to deploy generated view DDL:
    <your-gcp-project-id>.validation_results.run_history` (and `run_metrics`)
    with
    `... is not allowed for this operation because it is currently a TABLE`. The
    run itself can still finish, but the run-level observability views are not
    created.
-   **Reason**: Legacy releases (such as `0.4.3`) created `run_history` and
    `run_metrics` as tables. `0.7.x` releases (verified on `0.7.22`) deploy them
    as views over `run_history_raw` / `run_metrics_raw` tables and cannot
    replace an existing table with a view.
-   **Fix**: Confirm with the user that the old validation history can be
    discarded, then drop the dataset and rerun the validation, which recreates
    it with the current layout:

    ```bash
    bq rm -r -f -d <your-gcp-project-id>:validation_results
    ```

## 8. Primary Key Discovery Warnings on Databricks Unity Catalog

-   **Symptom**: For every Databricks table without configured comparison keys,
    `0.7.22` logs
    `WARNING: Failed to discover primary keys for DatabricksTableId{...}`
    followed by a long stack trace with
    `[PARSE_SYNTAX_ERROR] ... missing 'CATALOG'` for the query
    `SHOW PRIMARY KEYS IN <catalog>.<schema>.<table>`.
-   **Impact**: The warning is not fatal. The run continues without comparison
    keys. Judge the run by the `VALIDATION RUN SUMMARY` and the exit code, not
    by these stack traces.
-   **Tip**: If the table has a numeric (integer) key column, set it as the
    comparison key under `sourceTable` (a table-level `comparisonKeys` fails
    with `Unrecognized field "comparisonKeys"`). The tool then skips the
    discovery query, and the warning disappears:

    ```yaml
    tables:
      - sourceTable:
          connection: sourceraw
          name: raw_users
          comparisonKeys: [id]  # numeric key column
        targetTable:
          connection: targetclean
          name: raw_users
    ```

    Do not set a string or timestamp key here; see
    [String/Timestamp Comparison Keys on Databricks](#4-stringtimestamp-comparison-keys-on-databricks).
    Without a numeric key, leave `comparisonKeys` unset and ignore the warning.

## 9. Missing Connection Scope (`catalog`, `schema`, `database`, or `dataset` is required)

-   **Symptom**: `run validate` aborts at startup before running any query with
    one of:
    -   `java.lang.IllegalArgumentException: catalog is required for Databricks
        connection`
    -   `java.lang.IllegalArgumentException: schema is required for Databricks
        connection`
    -   `java.lang.IllegalArgumentException: database is required for Snowflake
        connection`
    -   `java.lang.IllegalArgumentException: schema is required for Snowflake
        connection`
    -   `java.lang.IllegalArgumentException: projectId is required for BigQuery
        connection`
    -   `java.lang.IllegalArgumentException: dataset is required for BigQuery
        connection`
-   **Reason**: `ConnectionManager.fromInput` validates every connection
    declared under `connections` (including connections not referenced by the
    selected `--table`) and appends the connection's default scope to the driver
    URL (`;ConnCatalog=<catalog>;ConnSchema=<schema>` on Databricks,
    `db=<database>&schema=<schema>&` on Snowflake, and
    `ProjectId=<projectId>;...;DatasetId=<dataset>;` on BigQuery). Even when
    every `sourceTable.name` and `targetTable.name` uses a 3-part qualified name
    from `run discover --tables-yaml`, omitting the connection-level defaults
    fails startup.
-   **Fix**:
    1.  Set non-empty default scope fields on every connection in
        `validation-config*.yaml` naming an existing schema or dataset in that
        environment, or export the matching environment variable override:
        -   `databricks`: `catalog` (including `validationCatalogSuffix` from
            `source/environments.yaml` in development environments) and
            `schema`, or `BQMS_VALIDATION_<CONNECTION>_CATALOG` and
            `BQMS_VALIDATION_<CONNECTION>_SCHEMA`.
        -   `snowflake`: `database` and `schema`, or
            `BQMS_VALIDATION_<CONNECTION>_DATABASE` and
            `BQMS_VALIDATION_<CONNECTION>_SCHEMA`.
        -   `bigquery`: `projectId` and `dataset`, or
            `BQMS_VALIDATION_<CONNECTION>_PROJECTID` and
            `BQMS_VALIDATION_<CONNECTION>_DATASET`.
    2.  Do not split `run discover --tables-yaml` configs into per-schema
        connections or strip their 3-part table identifiers; see `SKILL.md`
        (`Table Naming Constraints`).

## 10. Typed Temporal Literals in `whereClause` Fail Joined-Table Creation

-   **Symptom**: During the `DATA` pillar, validation fails in the joined-table
    creation step with `BigQuery query failed: No matching signature for
    operator = for argument types: STRING, DATE` (or `STRING, TIMESTAMP`,
    `STRING, DATETIME`, `STRING, TIME`).
-   **Reason**: In `0.7.22`, sampled source temporal columns are staged as
    `STRING` in a temporary BigQuery `sampleTable`, and the effective target
    filter (`targetTable.whereClause`, or table-level `whereClause` when unset)
    is spliced into both `sampleTable` (`STRING`) and `targetTable` (native
    types).
-   **Workaround**: Wrap temporal columns in `CAST(<col> AS DATE)` or
    `CAST(<col> AS TIMESTAMP)` in `whereClause` and `targetTable.whereClause`
    (e.g. `whereClause: "CAST(order_date AS DATE) = DATE '2025-01-01'"`), and
    avoid uncast space-separated timestamp strings.

## 11. Empty `tables: []` Output from `run discover --tables-yaml`

-   **Symptom**: `run discover --tables-yaml ...` exits with code `0` and no
    warning, but writes `tables: []` (or leaves `tables` unchanged under
    `--update`).
-   **Reason**: BQMS Validation CLI `0.7.22` only parses YAML documents with a
    top-level `tables:` list and exits `0` even when `0` tables are discovered.
    Passing a per-table `<db>/<schema>/<table>.yaml` file (or an older
    `mappings/<technology>/<namespace>/` directory built before `tablemap`
    started emitting `<namespace>/tables.yaml`), or passing `--schemas` /
    `--tables` filters that match no `sourceName`, yields zero tables silently.
-   **Fix**:
    1.  Verify `mappings/<technology>/<namespace>/tables.yaml` exists and starts
        with `tables:`. If it is missing (for example, in a project built with
        an older release before `<namespace>/tables.yaml` support or raw BQMS
        `translate-metadata` output), rebuild the namespace via
        `gcp-am-map-tables` (`tablemap build`, requiring a `gcp-dama-tools`
        release with `<namespace>/tables.yaml` support, `>= 0.1.0`, or local
        source until the release pin is bumped).
    2.  Pass the combined bundle path explicitly:
        `--tables-yaml mappings/<technology>/<namespace>/tables.yaml`.
    3.  If `tables.yaml` exists and `tables` is still empty, check `--schemas`
        and `--tables` against the exact `sourceName` segments in `tables.yaml`
        (`catalog.schema.table`).
