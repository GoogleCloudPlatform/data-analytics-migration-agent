---
name: gcp-am-translate-sql
description: >-
  Translates embedded or standalone SQL queries from Databricks/Spark SQL or
  Snowflake SQL to the target GCP database dialect (BigQuery GoogleSQL or
  Dataproc Spark SQL) within an Agentic Migrations project, resolving table
  mappings via gcp-dama-tablemap and returning canonical migration warnings.
  Use when translating an isolated SQL query, DDL/DML statement, %sql cell,
  spark.sql() string, Snowflake connector query/postactions string, or
  snowflake.connector cursor.execute() statement. Don't use for translating
  surrounding Python/PySpark DataFrame code (use
  gcp-am-translate-python-code-unit-dbx), compiling table mappings (use
  gcp-am-map-tables), or standalone ad-hoc BQMS SQL translation outside an
  Agentic Migrations project (use bigquery-migration-sql-translator).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# gcp-am-translate-sql

This skill translates embedded or standalone SQL queries from Databricks/Spark
SQL or Snowflake SQL into the dialect of the target GCP database engine
(BigQuery GoogleSQL or Dataproc Spark SQL).

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Operational Rules

*   Read `../gcp-da-migration/references/warning_propagation.md`.
*   While running this skill, read only the workspace files that the SQL
    references, the caller passes, or these instructions name, including files
    that a skill or reference they send you to tells you to read (a targeted
    search for such a file is fine). Don't sweep the workspace (`find .`,
    `ls -R`) or open other notes, docs, archives, or `source/` dumps.

## Execution Context

This skill should be executed by the calling agent or a specialized subagent.

## Dependencies

*   `gcp-am-map-tables` (only to build `mappings/{technology}/` when Step 2
    finds it missing, to pick a namespace when `get` lists several, to resolve
    repeated `targetName`s, or when `gcp-dama-tablemap` fails with an error
    other than `command not found` or `No mapping found`, which Step 2 handles;
    Step 2 gives the `find` and `get` calls)

## Inputs

*   **Raw SQL**: A string or file containing the raw SQL code unit.
*   **Source Dialect**: `spark_sql` (from `spark.sql(...)`, `%sql`, or
    Databricks `.sql` scripts) or `snowflake` (from Snowflake Spark connector
    `option("query", ...)`, `preactions`/`postactions`, `Utils.runQuery(...)`,
    `snowflake.connector` `cursor.execute(...)`, or Snowflake `.sql` scripts).
*   **Target Engine**: The target GCP database engine type (BigQuery GoogleSQL
    or Dataproc PySpark / Delta Lake).
*   **ANSI Mode (`ansi_enabled`, `spark_sql` Only)**: Optional boolean flag
    indicating whether the source Databricks environment operates in ANSI mode
    (`spark.sql.ansi.enabled = true` vs `false`). If omitted for `spark_sql`,
    determine it with the 4-tier precedence rule in `databricks-tools` (§4
    Determining ANSI Mode) only when the target is BigQuery and the SQL, or a
    generated-column expression you translate for it, uses a construct listed
    under "ANSI Mode & `try_*` Scoping" in `references/dialect_spark_sql.md`;
    otherwise leave it unset, because the translation doesn't depend on it.

## Instructions

1.  **Select the Source Dialect Guide**:

    *   **Databricks / Spark SQL (`spark_sql`)**: Read
        `references/dialect_spark_sql.md` for 2-level vs. 3-level namespace
        rules and BigQuery guardrails, and check the **Spark SQL Pattern Card
        Routing Index** below.
    *   **Snowflake SQL (`snowflake`, target: BigQuery GoogleSQL)**: Read
        `references/dialect_snowflake.md` for identifier qualification and
        uppercase folding, the temporary session `environment.config.yaml`
        (`defaultDatabase` / `schemaSearchPath`), session statement removal
        (`USE WAREHOUSE/ROLE`, `ALTER SESSION`), the G2 probe-translation rule
        for unmapped dynamic/CTAS tables, and dialect gotchas. Before
        translating any statement, pick the BQMS translation path once:

        BQMS MCP tools | Companion `SKILL.md` | Translation path
        :------------- | :------------------- | :---------------
        Available      | Found                | Read the companion `SKILL.md` and follow its workflow (`references/dialect_snowflake.md` Section 2, step 2).
        Available      | Not found            | Call the BQMS MCP tools directly (`references/dialect_snowflake.md` Section 2, step 2).
        Not available  | Any                  | Use the `gcloud` CLI fallback (`references/dialect_snowflake.md` Section 2, step 3).

        *   **BQMS MCP tools available**: BigQuery Migration Service MCP tools
            such as `translate_batch_queries`, `fetch_batch_translation`,
            `translate_query`, and `get_translation` are in your tool list.
        *   **Companion `SKILL.md` found**: the companion skill
            `bigquery-migration-sql-translator` is listed among your skills, or
            its `SKILL.md` exists in a skills directory of the workspace (for
            example `.gemini/skills/` or `.agents/skills/`).

        When the first row applies, do these steps in order:

        1.  Open the companion `SKILL.md` with `view_file` (for example
            `.gemini/skills/bigquery-migration-sql-translator/SKILL.md`)
            **before** the first BQMS MCP call. Do not skip it in favour of the
            MCP tool schemas.
        2.  Pick batch or interactive translation with its **Workflow
            Selection**, then call the BQMS MCP tools as it describes, with the
            project-specific inputs in `references/dialect_snowflake.md` Section
            2, step 2.
        3.  Return the `bqms` workflow metadata in `## Outcomes`.

2.  **Extract Table References & Resolve Target Mappings via
    `gcp-dama-tablemap`**:

    *   Identify all referenced table FQNs in the SQL statement (qualifying
        1-part or 2-part Snowflake names with connection `sfDatabase` and
        `sfSchema` first).
    *   Query compiled mappings from the migration project root via
        `gcp-dama-tablemap` (if `gcp-dama-tablemap` returns `command not found`,
        follow the `## Tool Bootstrap` instructions in `gcp-da-migration-doctor`
        to install the migration CLIs):

        ```bash
        # 1. Search mappings by table/relation name; prints JSON objects with
        #    technology, namespace, sourceName, targetName, and path
        gcp-dama-tablemap find {relation_name} --technology {databricks|snowflake}

        # 2. Retrieve the compiled target mapping payload of the source FQN
        gcp-dama-tablemap get {source_fqn} --technology {databricks|snowflake} [--namespace {namespace}]
        ```
    *   If `get` reports that the FQN exists in several namespaces, re-run it
        with `--namespace {namespace}` using the `namespace` field from the
        matching `find` result (or `{org}-{account}` from
        `source/environments.yaml` for Snowflake).
    *   **Always Query Mappings via `gcp-dama-tablemap get`**: Never inspect
        mapping files directly with `view_file`. Compiled mappings are stored
        one file per table under
        `mappings/{technology}/{namespace}/{database}/{schema}/{relation}.yaml`
        with BQMS-cleaned lowercase filenames.
    *   If `mappings/{technology}/` has not been built yet, run
        `gcp-dama-tablemap build --technology {databricks|snowflake}` (see
        `gcp-am-map-tables`) before translating.
    *   If no mapping matches a table:

        *   **Spark SQL**: keep its source name, never guess or probe for a
            target project, dataset or table name, and report it in `warnings`
            (see Outcomes).
        *   **Snowflake**: never guess the target name either; resolve it with
            the G2 probe-translation rule in `references/dialect_snowflake.md`
            Section 3. Report it in `warnings` only if the probe does not return
            a rewritten BigQuery name.

3.  **Spark SQL Pattern Card Routing Index (`spark_sql` Only)**:

    When translating Databricks / Spark SQL, scan the input SQL for these
    dialect-specific triggers and read the matching pattern card before
    translating:

    Arrays and higher-order functions (prefix `hof_`):

    *   `filter(` or `FILTER(`: the array `filter()` higher-order function and
        its lambdas. Read `references/sql_patterns/hof_filter.md`.
    *   `exists(`, `EXISTS(`, `forall(` or `FORALL(`: the array `exists()` and
        `forall()` higher-order functions and their NULL handling. Read
        `references/sql_patterns/hof_exists_forall.md`. An `EXISTS (subquery)`
        predicate is not covered by this card.

    Generators, `explode` and related (prefix `gen_`): no cards yet.

    DDL constraints (prefix `ddl_`):

    *   `NOT NULL`, `SET NOT NULL` or `DROP NOT NULL` (in `CREATE TABLE`, a
        `STRUCT<...>` type, or `ALTER TABLE ... {ALTER | CHANGE} COLUMN`): read
        `references/sql_patterns/ddl_not_null_constraint.md`.
    *   `DEFAULT <expr>` on a column, `SET DEFAULT`, `DROP DEFAULT`, or
        `sourceDefault:` / `targetDefault:` in the compiled mapping: read
        `references/sql_patterns/ddl_default_value.md`.
    *   `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY` in a column definition, or
        a target table whose mapping has `columns[].identity`: identity columns
        in `CREATE TABLE` and any `INSERT` / `MERGE` / `UPDATE` that names them.
        Read `references/sql_patterns/ddl_identity_column.md`
        (PAT-DBX-BQ-DDL-002); an identity clause is never dropped. Not for
        computed columns (`GENERATED ALWAYS AS (<expr>)`), which have their own
        card below.
    *   `GENERATED ALWAYS AS (<expr>)` in a column definition,
        `delta.feature.generatedColumns`, or a target table whose mapping has
        `columns[].generated`: generated (computed) columns in `CREATE TABLE`
        and **every writer** of that table (`INSERT`, `INSERT ... BY NAME`,
        `MERGE`, `UPDATE`, CTAS, `INSERT OVERWRITE`; DataFrame writes are
        handled by the PySpark skill with the same card). Read
        `references/sql_patterns/ddl_generated_column.md` (PAT-DBX-BQ-DDL-006):
        BigQuery stores no generation expression, so the column is created
        physical and computed on write; a writer that omits a generated column
        is never passed through unchanged, and an expression the skill cannot
        translate safely is flagged `-- MANUAL REVIEW:`.

    DDL tags, labels and column descriptions (prefix `ddl_`):

    *   `SET TAGS`, `UNSET TAGS`, `SET TAG ON` or `UNSET TAG ON` (on a table or
        a column), a `CREATE TABLE` / `CREATE OR REPLACE TABLE` statement on a
        table whose `gcp-dama-tablemap get` output has `labels` or
        `columns[].description` (a column comment alone is enough), or a comment
        change on a column with `columns[].sourceTags`
        (`ALTER TABLE ... {ALTER | CHANGE} [COLUMN] ... COMMENT`,
        `COMMENT ON COLUMN` or `COMMENT ON TABLE ... COLUMN (...)`): read
        `references/sql_patterns/ddl_tags.md` (PAT-DBX-BQ-DDL-004). Column tags
        become BigQuery column descriptions (never labels), governed column tags
        are not migrated, and BigQuery drops the labels and column descriptions
        of a table that `CREATE OR REPLACE TABLE` recreates without them.

    DDL and SQL semi-structured types (prefix `ddl_`):

    *   `VARIANT` (in `CREATE TABLE`, `ALTER TABLE ... ADD COLUMN`,
        `ARRAY<...>`, `STRUCT<...>`, `MAP<...>`, or `CAST`), `PARSE_JSON`,
        `TRY_PARSE_JSON`, `TO_VARIANT_OBJECT`, `VARIANT_GET`, `TRY_VARIANT_GET`,
        `IS_VARIANT_NULL`, `SCHEMA_OF_VARIANT`, `SCHEMA_OF_VARIANT_AGG`, or a
        target table whose mapping has `genericName: VARIANT` /
        `targetType.name: JSON`: read
        `references/sql_patterns/ddl_variant_type.md` (PAT-DBX-BQ-DDL-005);
        `VARIANT` always maps to BigQuery `JSON` (never `STRING`).

4.  **Translate Dialect Constructs & Apply Target Names**:

    *   Follow the selected dialect reference guide
        (`references/dialect_spark_sql.md`—applying `ansi_enabled` and `try_*`
        scoping rules—or `references/dialect_snowflake.md`) to translate SQL
        functions, types, DDL constraints, and table identifiers.
    *   For BigQuery SQL, enclose 3-level `<project>.<dataset>.<table>` names in
        backticks (e.g. `` `my-project.medallion.silver_trades` ``).

5.  **Strict Rule on Modifications**:

    *   **Do not optimize or fix business logic on your own.** Focus strictly on
        dialect and namespace translation to retain original semantics.
    *   **Preserve data-integrity constraints and canonical types.** Column
        `NOT NULL`, `DEFAULT`, `GENERATED ... AS IDENTITY`,
        `GENERATED ALWAYS AS (<expr>)`, and `VARIANT` (`JSON`) declarations in
        the source SQL or compiled `tables.yaml` mapping (`notNull`,
        `sourceDefault` / `targetDefault`, `identity`, `generated`,
        `targetType`) must survive translation; see
        `references/sql_patterns/ddl_not_null_constraint.md`,
        `references/sql_patterns/ddl_default_value.md`,
        `references/sql_patterns/ddl_identity_column.md`,
        `references/sql_patterns/ddl_generated_column.md`, and
        `references/sql_patterns/ddl_variant_type.md`.

## Outcomes

*   A string containing the translated SQL query with sanitized,
    engine-compatible table references.
*   A `warnings` list for the caller (in its notes if its answer has no such
    field) of canonical warning objects (`severity`, `category`, `artifact`,
    `limitation`, `mitigation`, `status` per
    `../gcp-da-migration/references/warning_propagation.md`) for any unsupported
    SQL features, semantic trade-offs, or limitations encountered (such as, as
    illustrative examples, uncovered HOFs, stripped proprietary statements like
    `OPTIMIZE` or `VACUUM`, or `-- MANUAL REVIEW` DDL markers), returned to the
    caller for Action Ledger persistence; an unmapped table is `HIGH` and
    `ENVIRONMENT_DEPENDENCY` (`status: "OPEN"`), with its source FQN as
    `artifact`.
*   **Snowflake only**: a `bqms` object with the BQMS workflow metadata, which
    the calling file-migration skill logs under `--data.bqms` in its own Action
    Ledger entry for the artifact (this skill never writes to the Action
    Ledger):
    *   `workflow`: `batch`, `interactive`, or `gcloud`.
    *   `translation_id`: the BQMS translation or workflow ID (for example
        `projects/{project_number}/locations/{location}/workflows/{id}`).
    *   `bqms_warnings`: BQMS log messages that remain after translation
        (category, severity, and message), also classified into `warnings`.
    *   `companion_skill_unavailable`: `true` when the `gcloud` CLI fallback was
        used.
