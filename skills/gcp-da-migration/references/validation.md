# Validation

## Contents

-   [1. Partition-Scoped Validation Strategy](#1-partition-scoped-validation-strategy)
-   [2. Validation Config Preflight Rules (`validation-config.yaml`)](#2-validation-config-preflight-rules-validation-configyaml)
-   [3. Validation Levels](#3-validation-levels)
-   [4. End-to-End Validation Loop](#4-end-to-end-validation-loop)

## 1. Partition-Scoped Validation Strategy

Validation compares data produced by migrated GCP pipelines against **reference
data** (the source test oracle).

Always process and validate specific **partitions** (typically a single day or
hour) rather than full tables to avoid unnecessary compute cost and runtime. If
the migrated pipeline's recalculation logic does not overwrite target partitions
idempotently, clear the target partition in the destination table before running
the test. Run this only in the development environment (`environments.md` §2);
the agent never clears partitions or runs tests in any other environment.

## 2. Validation Config Preflight Rules (`validation-config.yaml`)

Before running the BQMS Validation tool (`gcp-bqms-validation`), verify that the
validation configuration satisfies these runtime requirements:

1.  **Required Connection Scope Fields**: Ensure every connection under
    `connections` sets its required default scope fields naming an existing
    catalog/database/schema/dataset (`catalog` and `schema` on `databricks`,
    `database` and `schema` on `snowflake`, `projectId` and `dataset` on
    `bigquery`), even when `tables` uses 3-part names from
    `run discover --tables-yaml`. Omitting any of these fields fails startup
    with
    `IllegalArgumentException: <field> is required for <Dialect> connection`.
2.  **GCS Staging Path (`googleCloudStorage.gcsPath`)**: Ensure
    `validation-config.yaml` includes the `googleCloudStorage` block with a
    valid `gcsPath`. Omitting this block causes stream-mode validation to fail
    with a `NullPointerException`.
3.  **Disable Arrow Deserialization on Java 17/21 (`;EnableArrow=0`)**: Ensure
    every Databricks JDBC connection string in `validation-config.yaml` appends
    `;EnableArrow=0` to `httpPath`. Under Java 17 and Java 21, omitting
    `;EnableArrow=0` triggers JVM reflective access and direct memory allocation
    errors during Apache Arrow deserialization.
4.  **Results Location (`results.location`)**: If the target BigQuery datasets
    are not in the `US` multi-region, set `results.location` to their region.
    Otherwise the validation fails with
    `Not found: Dataset ... was not found in location US`.
5.  **Environment Pair Matching**: Compare `source/environments.yaml` and
    `gcp/environments.yaml` to identify environment pairs that share the same
    `dataset` value. Check which pairs already have validation configurations in
    `migration/` and offer to generate and verify validation configs for any
    unconfigured pairs via the `gcp-bqms-validation` skill, without writing a
    token (rule 6).
6.  **Credentials (no secrets in the file)**: Ensure no connection sets inline
    `password:`, `client_secret:` (`clientSecret:`, `azure_client_secret:`), or
    `token:` values or JDBC secret parameters, because validation configs are
    committed and read by the agent. Before reading or editing a config, run the
    line-numbers-only credential check from the `gcp-bqms-validation` skill
    (Credentials); if it reports a line, don't read the file. For interactive
    dev runs, the user exports `BQMS_VALIDATION_<CONNECTION>_PASSWORD` in their
    own terminal (one per Databricks host; per-schema connections on the same
    host get it inline, as the skill describes); shared, CI and production
    configs use `passwordSecret:` (Secret Manager). Follow Ground Rule 5 in
    `SKILL.md` for credential handling in validation notes and diagnostics.
7.  **Temporal Filters in `whereClause`**: Wrap `DATE` and `TIMESTAMP` columns
    in `CAST(<col> AS DATE)` or `CAST(<col> AS TIMESTAMP)` when filtering in
    `whereClause` or `targetTable.whereClause` (for example,
    `CAST(order_date AS DATE) = DATE '2025-01-01'`). BQMS Validation (`0.7.22`)
    stages sampled source temporal columns as `STRING` in BigQuery and applies
    the target `whereClause` to both staging and target tables, so uncast
    comparisons against typed literals (`order_date = DATE '2025-01-01'`) fail
    joined-table creation with
    `No matching signature for operator = for argument types: STRING, DATE` (see
    the `gcp-bqms-validation` skill).

## 3. Validation Levels

Select the validation level that matches the current migration stage,
progressing from fast smoke tests to full cross-environment comparisons:

### Level 1: Unit & Syntax Verification

-   **Quality**: Low | **Feedback cycle**: Fast
-   **When to use**: Immediately after translating SQL queries, PySpark scripts,
    or Airflow DAGs.
-   **How to apply**: Validate SQL syntax, Python AST/imports, and Airflow DAG
    import status (`dags list-import-errors`) before launching compute jobs.

### Level 2: Smoke Test with Synthetic Data

-   **Quality**: Low | **Feedback cycle**: Fast
-   **When to use**: After completing a single-node or multi-step code
    translation.
-   **Target environment**: Writable GCP development environment with synthetic
    data.
-   **How to apply**:
    1.  Generate and seed synthetic input data using the
        `gcp-am-prepare-test-data` skill.
    2.  Execute the migrated code on the GCP development environment.
    3.  Verify output table schemas, non-zero row counts, and partition outputs
        against the original code logic.

### Level 3: Comparative Test on Development Environment

-   **Quality**: Medium | **Feedback cycle**: Medium
-   **When to use**: After smoke tests pass, to verify end-to-end data
    equivalence for a table, job, or pipeline.
-   **Target environments**: Writable GCP development environment and source
    development environment seeded with identical data.
-   **How to apply**:
    1.  Seed identical synthetic data into both source and GCP development
        environments using `gcp-am-prepare-test-data` (and verify Bronze input
        parity with `gcp-bqms-validation`).
    2.  Execute the original pipeline on the source environment and the migrated
        pipeline on the GCP environment.
    3.  Compare output table schemas and data across environments using the
        `gcp-bqms-validation` skill, scoping to target partitions where
        applicable.

### Level 4: Comparative Test on QA / Staging Environment

-   **Quality**: High | **Feedback cycle**: Slow
-   **When to use**: Pre-production sign-off using anonymized or sampled
    production datasets linked via matching `dataset` identifiers in
    `source/environments.yaml` and `gcp/environments.yaml`.
-   **How to apply**: Generate the QA validation configuration files so CI/CD or
    human operators can run the migrated pipeline in the GCP QA environment and
    compare target partitions against the source QA/staging oracle via
    `gcp-bqms-validation`. The agent only generates these configs and never runs
    the pipeline or Level 4 validation from the agent workstation, because QA
    and staging get no live agent access (`environments.md` §2). The generated
    configs reference the Databricks token with `passwordSecret:` (Secret
    Manager), never a literal value. Ask the user for the secret resource path
    (and `secretProjectId` if the secret is in another project) instead of
    inventing or creating a secret.

### Level 5: Comparative Shadow Test on Production Data

-   **Quality**: Very High | **Feedback cycle**: Very Slow
-   **When to use**: Final cutover verification against live production data
    copies (configured via CI/CD without running ad-hoc agent mutations in
    production).
-   **How to apply**: Generate production validation configuration files so
    CI/CD or human operators can compare production output partitions via
    `gcp-bqms-validation`; never run Level 5 validation from the agent
    workstation. The generated configs reference the Databricks token with
    `passwordSecret:` (Secret Manager), never a literal value; ask the user for
    the secret path, as in Level 4.

## 4. End-to-End Validation Loop

Follow this sequence when validating a migrated table or pipeline, confirming
the validation plan with the user before executing compute jobs:

1.  Identify all input (Bronze) and output (Silver/Gold) relations of the
    migrated pipeline or component.
2.  Inspect `source/environments.yaml` and `gcp/environments.yaml` to select the
    target environment pair and validation level.
3.  Determine whether the pipeline can be parameterized or scoped to run on a
    specific partition (for example, a single date partition).
4.  Inspect each input table in the target partition:
    -   If the input tables are empty or lack deterministic test data, load
        `gcp-am-prepare-test-data` to generate and seed synthetic data across
        both source and GCP development environments.
5.  Run baseline validation on the input relations using `gcp-bqms-validation`
    to confirm the inputs are identical across source and target before
    executing the pipeline. If output partitions are non-empty, baseline-compare
    them first, or clear them in the development environment only.
6.  Execute the migrated pipeline on the GCP development environment (and on the
    source development environment when running a dual-environment comparative
    test).
7.  Compare output tables across source and target using the
    `gcp-bqms-validation` skill (`SCHEMA` and `DATA` validation modes) and
    verify physical BigQuery table properties (`bq show --format=prettyjson`)
    against the compiled `mappings/` payload.
8.  If any discrepancy is reported, diagnose the root cause in the translated
    code or schema mapping, apply the fix, and repeat from Step 5.
