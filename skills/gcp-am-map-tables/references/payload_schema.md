# Table Mapping Framework: tables.yaml Output Schema

## Contents

-   [Compiled Table Mapping Schema](#compiled-table-mapping-schema)
-   [Field Descriptions](#field-descriptions)

This reference guide documents the structured `tables.yaml` specification
produced by `gcp-dama-tablemap build` and retrieved dynamically at runtime by
`gcp-dama-tablemap get`.

The generated files conform to the standard `tables.yaml` specification produced
by the BQMS Translation Service (one file per table, BQMS-cleaned
`<database>/<schema>/<relation>.yaml` names) and are stored as
`mappings/<technology>/<namespace>/<database>/<schema>/<relation>.yaml`
(alongside a combined `mappings/<technology>/<namespace>/tables.yaml` bundle
wrapping the same entries under `tables:` for BQMS Validation discovery). They
are consumed by downstream migration pipelines and agents. The `sourceName`
field, not the file path, identifies the source table.

--------------------------------------------------------------------------------

## Compiled Table Mapping Schema

For every source Databricks table, the compiled YAML mapping strictly follows
this `tables.yaml` layout:

```yaml
sourceName: agentic_migration_1.bronze.raw_orders
targetName: GCP_MIGRATION.bronze_layer.RAW_ORDERS_MAPPED
sourcePartitioningColumns:
  - order_date
targetPartitioningColumns:
  - order_id
targetClusteringColumns:
  - customer_id
sourcePrimaryKeyColumns:
  - order_id
sourceLocations:
  - /mnt/storage/raw_orders
targetLocations:
  - gs://migration-bucket/raw_orders
targetArchitecture: bq_native
targetFormat: bigquery
labels:
  cost_center: cc-1234
  certified: ''
  data_owner: finance
sourceTags:
  Cost Center: CC-1234
  certified: ''
  data_owner: Finance
columns:
  - sourceName: id
    sourceType:
      genericName: BIGINT
    targetName: id
    targetType:
      name: INT64
    notNull: true
    identity:
      generated: ALWAYS
      start: 1
      step: 1
      highWaterMark: 1042
  - sourceName: order_ts
    sourceType:
      genericName: TIMESTAMP
    targetName: order_ts
    targetType:
      name: TIMESTAMP
  - sourceName: order_date
    sourceType:
      genericName: DATE
    targetName: order_date
    targetType:
      name: DATE
    generated:
      sourceExpression: CAST(order_ts AS DATE)
      dependsOn:
        - order_ts
  - sourceName: order_amt
    sourceType:
      genericName: NUMERIC
      precision: 10
      scale: 2
    targetName: order_amount
    targetType:
      name: BIGNUMERIC
      precision: 10
      scale: 2
    description: 'Order total | Tags: certified, unit=USD'
    sourceDefault: "0.00"
    targetDefault: "0.00"
    sourceComment: Order total
    sourceTags:
      certified: ''
      unit: USD
  - sourceName: items
    sourceType:
      genericName: Array
      elementType:
        genericName: STRUCT
        fields:
          - name: item_id
            type:
              genericName: INTEGER
          - name: price
            type:
              genericName: NUMERIC
              precision: 10
              scale: 2
    targetName: items
    targetType:
      name: ARRAY
      elementType:
        name: STRUCT
        fields:
          - name: item_id
            type:
              name: INT64
          - name: price
            type:
              name: NUMERIC
              precision: 10
              scale: 2
  - sourceName: payload
    sourceType:
      genericName: VARIANT
    targetName: payload
    targetType:
      name: JSON
```

### Field Descriptions

-   **`sourceName`**: Fully Qualified Name of the table in the source catalog
    (`<catalog>.<schema>.<relation>`).
-   **`targetName`**: Fully Qualified Name of the table in the target GCP
    environment (`<project>.<dataset>.<relation>`).
-   **`sourcePartitioningColumns`**: Partition columns defined in source
    metadata.
-   **`targetPartitioningColumns`**: Single-element list containing the target
    partition column name (post-rename) when supported by BigQuery partitioning
    (`INT64`, `DATE`, `TIMESTAMP`, or `DATETIME`), omitted otherwise (additional
    or unsupported partition columns overflow into clustering).
-   **`targetClusteringColumns`**: Deduplicated target clustering column names
    (post-rename) filtered and capped per BigQuery clustering constraints (at
    most 4 columns); omitted if empty.
-   **`sourcePrimaryKeyColumns`**: Primary key attributes from source metadata.
-   **`sourceLocations` / `targetLocations`**: Storage URI paths (e.g., ADLS/S3
    source vs Cloud Storage target).
-   **`targetArchitecture`**: Target BigQuery architecture (e.g., `bq_native`,
    `bq_omni`).
-   **`targetFormat`**: Materialization format (e.g., `bigquery`, `iceberg`,
    `delta`).
-   **`description`**: Table description or comment from source metadata.
-   **`ddlPath`**: Relative path to translated DDL script file.
-   **`labels`**: Converted BigQuery table labels (`<label_key>: <label_value>`)
    derived from source table `tags`; omitted when the table has no tags, or
    when its tags cannot be converted (two tags become the same key, or there
    are more than 64), in which case `tablemap build` prints a warning and the
    tags stay in `sourceTags`. **Binding for DDL generation**: create the table
    with every entry in
    `OPTIONS (labels = [("<label_key>", "<label_value>"), ...])`, and restate
    them in every `CREATE OR REPLACE TABLE`, which otherwise drops them. Verify
    with `INFORMATION_SCHEMA.TABLE_OPTIONS` (`option_name = 'labels'`). Rules:
    the `gcp-am-translate-sql` skill's table tags DDL pattern.
-   **`sourceTags`**: Original Databricks table tags (`<tag_name>: <tag_value>`)
    preserved from source metadata; omitted when the table has no tags. Not used
    in DDL; SQL translation uses it to match `UNSET TAGS` names to label keys.
-   **`columns`**: List of attribute specifications:
    -   `sourceName`: Source column name.
    -   `sourceType`: Source type specification with `genericName` (e.g.,
        `BIGINT`, `VARCHAR`, `DECIMAL`, `VARIANT`), optional `precision` and
        `scale`, `elementType` (arrays), and `fields` (structs).
    -   `targetName`: Target column name after renames and casing transforms.
    -   `targetType`: Target BigQuery type specification with `name` (e.g.,
        `INT64`, `STRING`, `NUMERIC`, `JSON`), optional `precision` and `scale`,
        `elementType` (arrays), and `fields` (structs). **Binding for DDL
        generation**: every column and nested field in the target `CREATE TABLE`
        must use the compiled `targetType` (for example,
        `sourceType.genericName: VARIANT` compiles to `targetType.name: JSON`
        and must be emitted as `JSON`, never `STRING`; see the
        `gcp-am-translate-sql` skill's `VARIANT` DDL pattern).
    -   `description`: BigQuery column description: the source column comment,
        followed by the column's non-governed Databricks tags as
        `<comment> | Tags: <tag>=<value>, <tag>` (only `Tags: ...` when there is
        no comment). Tags are sorted by name (in Unicode code point order, so
        uppercase first), a tag without a value is written as its name, line
        breaks in values become spaces, and every line break in the comment is a
        line feed. With tags, whitespace at the start and end of the comment and
        of each value is removed. Omitted when the column has neither a comment
        nor tags. A description longer than BigQuery's 1,024 characters (where
        an emoji or another character outside the Basic Multilingual Plane
        counts as two) is cut to its first 1,021 characters followed by `...`,
        and `tablemap build` prints a `Warning:` on stderr. **Binding for DDL
        generation**: declare and verify it as the `gcp-am-translate-sql`
        skill's tags DDL pattern says, also in every `CREATE OR REPLACE TABLE`,
        which otherwise drops it.
    -   `notNull`: `true` when the column is `NOT NULL` (omitted when nullable).
        Compiled from Unity Catalog `"nullable": false` and **binding for DDL
        generation**: the column MUST be declared `col TYPE NOT NULL` in the
        target `CREATE TABLE` — BigQuery cannot add `NOT NULL` afterwards. The
        same flag appears on nested STRUCT fields
        (`targetType.fields[].notNull`, and
        `targetType.elementType.fields[].notNull` for `ARRAY<STRUCT<...>>`
        columns; compiled from the UC `type_json`), to be emitted as
        `STRUCT<field TYPE NOT NULL>`. Nested modes are not visible in
        `INFORMATION_SCHEMA.COLUMNS`; verify them with
        `bq show --schema --format=prettyjson` (`"mode": "REQUIRED"`). Rules:
        the `gcp-am-translate-sql` skill's `NOT NULL` DDL pattern.
    -   `sourceDefault`: the column `DEFAULT` expression exactly as written in
        Databricks (omitted when the column has none). Compiled from Unity
        Catalog `type_json.metadata.CURRENT_DEFAULT`.
    -   `targetDefault`: the same default in BigQuery GoogleSQL, present only
        when `tablemap build` could translate it mechanically: portable literals
        (`'NEW'`, `0`, `true`), typed `DATE`/`TIMESTAMP` literals on a column of
        that type, and the zero-argument functions
        `current_timestamp()`/`now()`, `current_date()`,
        `current_user()`/`session_user()`, `uuid()`, `rand()` renamed to the
        BigQuery function whose result type matches `targetType.name`
        (`CURRENT_TIMESTAMP()` on `TIMESTAMP` but `CURRENT_DATETIME()` on
        `DATETIME`, `SESSION_USER()`, `GENERATE_UUID()`, `RAND()`). Any other
        expression (column references, `DATE_ADD(...)`, Spark-only literal
        spellings such as `0L` or `X'0A'`, a function whose result type does not
        match the column) leaves `targetDefault` unset. **Binding for DDL
        generation**: when `targetDefault` is set, declare the column as
        `col TYPE DEFAULT <targetDefault>` (and `DEFAULT <expr> NOT NULL` when
        `notNull` is also set - BigQuery requires that order). One exception:
        `CURRENT_DATETIME()` and `CURRENT_DATE()` evaluate in UTC, while
        Databricks fills a `TIMESTAMP_NTZ` or `DATE` default in the session time
        zone (`spark.sql.session.timeZone`, `Etc/UTC` unless the workspace or
        warehouse overrides it), so these two `targetDefault` values assume a
        UTC session. When `SELECT current_timezone()` on the source returns
        another zone, declare the column with that zone instead
        (`DEFAULT CURRENT_DATETIME("Europe/Warsaw")`,
        `DEFAULT CURRENT_DATE("Europe/Warsaw")`) and record the substitution in
        the migration summary; `CURRENT_TIMESTAMP()` is an absolute instant and
        needs no zone. When only `sourceDefault` is set, translate it with the
        `gcp-am-translate-sql` skill's column `DEFAULT` DDL pattern, which also
        lists the expressions BigQuery rejects. Verify with
        `INFORMATION_SCHEMA.COLUMNS.column_default`, which echoes the declared
        expression including any time zone argument. Both fields are produced by
        the agent-side `tablemap build` only: a `tables.yaml` generated by the
        BigQuery Migration Service carries no default fields, so tables created
        from such a file have no defaults.
    -   `identity`: Present only for Databricks identity columns
        (`GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY`), read from the Unity
        Catalog `type_json.metadata` keys `delta.identity.*`. Fields:
        `generated` (`ALWAYS` | `BY_DEFAULT`), `start`, `step` and optional
        `highWaterMark` (last value allocated on Databricks). **Binding for
        DDL**: the column is a BigQuery identity column,
        `INT64 GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY (...) [NOT NULL]`
        (`NOT NULL` only when `notNull: true`); the `START WITH` value, the
        re-seeding after a history load and the `ALWAYS` reload sequence are
        defined by the `gcp-am-translate-sql` skill's identity DDL pattern, not
        here. Identity columns are never emitted in `targetPartitioningColumns`
        / `targetClusteringColumns` (BigQuery does not support it).
        `columns[].identity` is produced by the agent-side `tablemap build`
        only; a `tables.yaml` generated by the BigQuery Migration Service does
        not carry it.
    -   `generated`: Present only for Databricks generated columns
        (`GENERATED ALWAYS AS (<expr>)`), read from the Unity Catalog
        `type_json.metadata` key `delta.generationExpression`. Fields:
        `sourceExpression` (the Spark SQL expression verbatim) and `dependsOn`
        (the non-generated source columns the expression references, in table
        order; omitted when empty). GoogleSQL translation of `sourceExpression`
        is owned by `gcp-am-translate-sql` (`PAT-DBX-BQ-DDL-006`). **Binding for
        DDL and for every writer**: BigQuery has no generation expression, so
        the column is created as a **physical** column of `targetType` (never
        the clause, never dropped, `NOT NULL` only when `notNull: true`) and
        every translated `INSERT` / `MERGE` / `UPDATE` / CTAS / DataFrame write
        computes it (compute-on-write), per the `gcp-am-translate-sql` skill's
        generated column DDL pattern. Generated columns **stay** in
        `targetPartitioningColumns` / `targetClusteringColumns` (the column is
        physical on both engines); `tablemap build` prints a `Warning:` on
        stderr when one is a layout key because a writer that omits it would
        send rows to BigQuery's `__NULL__` partition. `columns[].generated` is
        produced by the agent-side `tablemap build` only; a `tables.yaml`
        generated by the BigQuery Migration Service does not carry it.
    -   `sourceComment`: The column's Databricks comment, uncut and trimmed,
        with every line break as a line feed, when the column also has
        `sourceTags` (`description` then holds both and may be cut); omitted
        otherwise. Not used in DDL; SQL translation starts from it to rebuild
        `description` for `ALTER COLUMN ... SET TAGS` / `UNSET TAGS` /
        `COMMENT`. Produced by the agent-side `tablemap build` only.
    -   `sourceTags`: The column's non-governed Databricks tags
        (`<tag_name>: <tag_value>`, `''` for a tag without a value) that
        `description` was built from, complete even when `description` was cut;
        omitted when the column has none. Governed tags (tag policies and the
        Databricks system tags `system.*`, `class.*`, `sap.*` and `ai.*`) are
        never included. Not used in DDL; SQL translation uses it to rebuild
        `description` for `ALTER COLUMN ... SET TAGS` / `UNSET TAGS`.
        `columns[].sourceTags` is produced by the agent-side `tablemap build`
        from the column tags that `gcp-dama-fetch-table-tags` adds to
        `tables-raw.jsonl`; a `tables.yaml` generated by the BigQuery Migration
        Service does not carry it.
