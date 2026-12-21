# Environments & Project Setup

## Contents

-   [1. Environment Types and Dataset Linking](#1-environment-types-and-dataset-linking)
-   [2. Environments Configuration Files (`environments.yaml`)](#2-environments-configuration-files-environmentsyaml)
-   [3. Variables and Personal Overrides (`.env`, `.env.local`)](#3-variables-and-personal-overrides-env-envlocal)
-   [4. Setting Up Source Environments (`source/environments.yaml`)](#4-setting-up-source-environments-sourceenvironmentsyaml)
-   [5. Setting Up GCP Destination Environments (`gcp/environments.yaml`)](#5-setting-up-gcp-destination-environments-gcpenvironmentsyaml)
-   [6. BigQuery Dataset Location Alignment Rule](#6-bigquery-dataset-location-alignment-rule)
-   [7. Environment Instructions (`[Environment-Name]/instructions.md`)](#7-environment-instructions-environment-nameinstructionsmd)

## 1. Environment Types and Dataset Linking

During a migration project, teams typically work across multiple
**environments** on both the source platform and GCP:

-   **Development environments**: Used to author and smoke-test migrated code
    with synthetic data before pushing to a repository or deploying to
    environments containing production-like data.
-   **Test (QA) environments**: Used to validate migrated pipelines against a
    stable dataset using automated or manual quality checks to catch
    regressions.
-   **Staging (Pilot / Pre-prod) environments**: Close replicas of production
    that may contain anonymized or sampled datasets.
-   **Production environments**: Final environments running pipelines against
    live production data.

Each environment specifies a **`dataset`** string representing the data copy
stored in that environment (for example, `production`, `production-anonymized`,
or `test-data`). Matching `dataset` values between a source environment and a
GCP target environment link those two environments as a validation pair for data
equality checks.

The `dataset` field can also be empty (`""`), which indicates that no persistent
shared dataset exists—common in development environments where synthetic data is
generated on demand.

## 2. Environments Configuration Files (`environments.yaml`)

Environment configurations are stored in `source/environments.yaml` (for source
systems) and `gcp/environments.yaml` (for target GCP environments). See
`assets/example-environments.yaml` for a complete template: it contains a
`source/environments.yaml` example (uncommented) and a commented-out
`gcp/environments.yaml` example at the bottom. Do not copy source-only fields
such as `systems` into `gcp/environments.yaml`, or the gcp-only `bqms` block
into `source/environments.yaml`.

Each file is a YAML mapping where each environment name maps to a block with the
following fields:

-   **`dataset`** (`string`, optional, defaults to `""`): Name of the dataset or
    data copy (`""` if none).
-   **`development`** (`boolean`, optional): Set to `true` if the environment is
    writable and used for development and testing. Defaults to `false`.
-   **`reference`** (`boolean`, optional): Set to `true` if the environment
    serves as the read-only source of truth for metadata and code dumps.
    Defaults to `false`. **At most one environment** per file may set
    `reference: true`.
-   **Which environments the agent may access or change** (the single definition
    that the other skill files point to): only an environment that has
    `development: true` and does not have `reference: true` gets live agent
    access. There, the agent may use a Databricks CLI `profile` and other
    credentials, run DDL (`CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `bq mk`,
    `bq rm`) and DML, run live discovery (`dbx-dump`,
    `gcp-dama-fetch-table-tags`) and other live Databricks CLI or API calls, and
    run tests and validation. Every other environment (QA, staging,
    `reference: true`, and production) gets no agent credentials and no live
    agent calls, and its entries in these files stay metadata-only. Its source
    metadata and code arrive as a reviewed, administrator-run offline dump
    (Track A in `databricks_discovery.md`), and it changes only through the
    customer's CI/CD: hand over generated files (such as the DDL files under
    `gcp/ddl/` and Level 4–5 validation configs) instead of applying or running
    them.
-   **Source-only fields (`source/environments.yaml`)**:
    -   **`systems`** (`list`, required on every source environment, at least
        one entry): The source systems (accounts) of the environment. Each entry
        has:

        -   **`technology`** (`string`, required): `databricks` or `snowflake`.
        -   **`accountId`** (`string`, required): The source system account ID
            (the Databricks account ID, or the Snowflake `<org>-<account>`
            identifier). Must be a non-empty quoted string in YAML (for example,
            `accountId: "7405604966170554"`); unquoted numeric IDs are rejected.
            It is used as a directory name, so it must not contain `/` or `\`.
        -   Only on `technology: databricks` entries:
            -   **`profile`** (`string`, optional): Databricks CLI profile used
                for this account. Set `profile` **only** on the development
                environment (see the access rule above); omit it on every other
                environment, whose discovery uses an offline, administrator-run
                dump.
            -   **`validationCatalogSuffix`** (`string`, optional): Catalog
                suffix (such as `"_test"` or `"_dev"`) appended during
                Databricks baseline validation routing in development
                environments.

        The same `(technology, accountId)` pair may appear only once per
        environment. There is no environment-level `accountId`,
        `databricksProfile` or `validationCatalogSuffix`.

        ```yaml
        prod:
          dataset: production
          reference: true
          systems:
          - technology: databricks
            accountId: "00000000-0000-0000-0000-000000000000"
          - technology: snowflake
            accountId: "myorg-myaccount"
        ```

-   **GCP-only fields (`gcp/environments.yaml`)**:

    -   **`project`** (`string`, optional): The GCP project of the environment
        (takes precedence over `bqms.project` when both are set).
        `gcp-dama-cross-env-runner`, `gcp-dama-tablemap apply-ddl` and the
        test-data loader require it (or `bqms.project`) on the development
        environment and require `project` on every non-development environment
        in `gcp/environments.yaml`: they refuse when any entry omits a project
        or when a non-development environment lists the same project as the
        development environment.
    -   **`bqms`** (`object`, optional): BigQuery Migration Service staging
        settings used when `gcp-dama-tablemap` runs BQMS metadata translation
        (not needed when mappings are imported from pre-existing BQMS output via
        `--bqms-output`). Only allowed on a `development: true` environment, and
        on at most one environment of the file. All fields are required:
        **`project`**, **`location`** and **`gcsBasePath`**
        (`gs://<bucket>[/<prefix>]`). Give each variable a team default inline,
        so that teammates and CI jobs without the variables can still validate
        the file, and keep personal overrides in `.env.local`:

        ```yaml
        dev:
          dataset: ""
          development: true
          bqms:
            project: ${AM_DEV_PROJECT:-my-team-project}
            location: ${AM_BQMS_LOCATION:-us}
            gcsBasePath: ${AM_BQMS_GCS_BASE_PATH:-gs://my-team-bucket/am}
        ```

-   **No other fields**: The validator rejects unknown (for example, misspelled)
    fields and snake_case spellings of the keys above. Apart from `project` and
    `bqms`, no GCP project IDs are stored in these files.

Every time you create or edit `source/environments.yaml` or
`gcp/environments.yaml`, validate the file before presenting it to the user:

```bash
gcp-dama-validate-gcp-metadata --type environments.yaml --file <file>
```

## 3. Variables and Personal Overrides (`.env`, `.env.local`)

Any string value in `environments.yaml` can reference a variable using
`${NAME}`, or `${NAME:-default}` to fall back to `default` when the variable is
unset or empty. Use `$$` for a literal `$`. Variables are resolved from, in
order of precedence:

1.  The process environment.
2.  `.env.local` in the migration project root: personal values (for example,
    own validation catalog suffixes or development account IDs/profiles).
    **Never commit it**; make sure it is listed in the project's `.gitignore`.
3.  `.env` in the migration project root: shared, non-secret defaults that may
    be committed.

Both files use `KEY=VALUE` lines (`#` comments and an optional `export` prefix
are allowed; on Windows, use forward slashes `C:/...` or single quotes
`'C:\...'` so backslashes inside double quotes are not treated as `\n` / `\t`
escapes). Referencing a variable that is not defined anywhere and has no default
is an error. Example:

```yaml
# source/environments.yaml (committed)
dev:
  dataset: ""
  development: true
  systems:
  - technology: databricks
    accountId: "00000000-0000-0000-0000-000000000000"
    validationCatalogSuffix: "${VALIDATION_CATALOG_SUFFIX:-_test}"
```

```shell
# .env.local (not committed)
VALIDATION_CATALOG_SUFFIX=_my_user
```

When the user provides values specific to them (rather than to the whole team),
put them in `.env.local` and reference them from `environments.yaml` instead of
hardcoding them. Never store secrets (`client_secret`, `password`, `token`) in
any of these files; before reading or editing an existing `.env.local`, run the
line-numbers-only secret check in Ground Rule 5 of `SKILL.md` and do not open
the file if any line number is returned. The same applies to
`migration/validation-config-*.yaml`: the Databricks credential comes from
`BQMS_VALIDATION_<CONNECTION>_PASSWORD` or `passwordSecret:`, as the
`gcp-bqms-validation` skill (Credentials) describes.

## 4. Setting Up Source Environments (`source/environments.yaml`)

When setting up or verifying `source/environments.yaml`:

1.  If the migration project is a git repository, ensure its `.gitignore`
    contains `.env.local` so that personal variable overrides used by
    `environments.yaml` are never committed.
2.  Ensure the file defines:
    -   At least one **development** environment (`development: true`) for
        testing pipelines.
    -   One **reference** environment (`reference: true`, typically production
        or pre-production) whose offline, administrator-run dump is the source
        of truth for metadata and code. At most one environment may set
        `reference: true`.
3.  If `source/environments.yaml` does not exist, ask the user which source
    environments they have (suggesting development and production) and which
    `dataset` each contains:
    -   Explain that an empty `dataset` (`""`) means no persistent data copy is
        expected.
    -   Recommend configuring at least one matching `dataset` pair between
        `source/environments.yaml` and `gcp/environments.yaml` for validation.
4.  For each environment, ask the user which source systems it contains and add
    one `systems` entry per system with its `technology` (`databricks` or
    `snowflake`) and `accountId`. Every source environment needs at least one
    system. For the development environment's Databricks system, also ask for
    the Databricks CLI `profile` (omit `profile` on every other environment;
    inspect configured profiles via `databricks auth profiles -o json` and
    `databricks auth describe --profile <name>` per Ground Rule 5 in
    `SKILL.md`). Prefer a single Databricks system per environment: tools that
    look up a Databricks system by environment name fail when an environment
    lists several. If an environment needs more than one, point the
    `--environment` tools at one account with
    `--account-file source/<env>/databricks/<accountId>/databricks-account.json`.
    Only `gcp-dama-cross-env-runner` also accepts a Databricks CLI `profile` in
    place of the environment name; give each system a distinct `profile` that is
    not also the name of an environment.
5.  **Validation Routing (`validationCatalogSuffix`)**: If the development
    environment includes a `technology: databricks` system, ask the user for the
    validation catalog suffix used for Databricks baseline validation in
    development (recommend `_test` or `_dev`), and set it on that
    `technology: databricks` entry of the development environment's `systems` in
    `source/environments.yaml` (for example, `validationCatalogSuffix: _test`).
    `validationCatalogSuffix` is optional and only allowed on
    `technology: databricks` entries; the validator rejects it on
    `technology: snowflake` entries, so skip this step for an environment
    without a Databricks system. If the suffix is specific to the user rather
    than shared by the team, reference a variable instead (for example,
    `validationCatalogSuffix: "${VALIDATION_CATALOG_SUFFIX:-_test}"`) and put
    the value in `.env.local` (see
    [3. Variables and Personal Overrides](#3-variables-and-personal-overrides-env-envlocal)).
    `gcp-dama-cross-env-runner` requires `validationCatalogSuffix` on the
    development environment's Databricks system and refuses to run without it.
    Re-run the validator afterwards.
6.  For `technology: databricks` entries, ensure
    `source/[Environment-Name]/databricks/[Account-ID]` exists. For
    `technology: snowflake` entries, keeping an extracted dump under
    `source/[Environment-Name]/snowflake/[Account-ID]/metadata/` (via
    `gcp-dama-tablemap import-snowflake <dumper.zip> --env [Environment-Name]`)
    is optional because Phase 1
    (`gcp-dama-tablemap build --technology snowflake`) can read `--bqms-output`
    or `--dump` directly (see `gcp-am-map-tables`). If `gcp-dama-tablemap` will
    invoke BQMS (`--dump` without `--bqms-output`), ensure the `bqms` block is
    set on the development environment in `gcp/environments.yaml` (see Section
    2).

## 5. Setting Up GCP Destination Environments (`gcp/environments.yaml`)

1.  Ensure `gcp/environments.yaml` exists and defines at least one writable
    development environment (`development: true`), plus metadata-only entries
    for non-development environments (QA, staging, reference/production) without
    granting the agent credentials for them (§2). Set `project` on every
    environment in `gcp/environments.yaml` (see §2); on the development
    environment it may be omitted if its `bqms` block already names it.
    `gcp-dama-cross-env-runner`, `gcp-dama-tablemap apply-ddl` and the test-data
    loader require `project` on every non-development environment (QA, staging,
    production) so they can verify that the development GCP project is not
    shared with any of them.
2.  Ask the user how they manage their GCP environments:
    -   Document current project and resource structure in
        `gcp/[Environment-Name]/instructions.md`.
    -   If the user provides existing Terraform configurations, store them under
        `gcp/infrastructure/` for reference and ensure environment names match
        `gcp/environments.yaml`.
    -   To create or update Terraform infrastructure for GCP environments, load
        and follow the `gcp-da-infrastructure` skill.

## 6. BigQuery Dataset Location Alignment Rule

The steps below create datasets with `bq mk`. Run this only in the development
environment (§2). Datasets in the other environments are created by CI/CD or
Terraform, so record the location each dataset needs in the handover.

When creating target datasets in BigQuery:

1.  **Query Existing Dataset Location**: Inspect the GCP region or multi-region
    location of pre-existing source or input datasets in the project:

    ```bash
    LOCATION=$(bq show --format=prettyjson \
      "${PROJECT_ID}:${EXISTING_DATASET}" | jq -r '.location')
    ```

2.  **Pass `--location` Explicitly**: Supply `--location="${LOCATION}"` to `bq
    mk` when creating target datasets:

    ```bash
    bq mk --location="${LOCATION}" --dataset "${PROJECT_ID}:${TARGET_DATASET}"
    ```

3.  **Why This Matters**: Omitting `--location` causes BigQuery to default to
    the `US` multi-region. Dataproc Serverless Spark jobs or BigQuery queries
    executing in a single region (such as `us-central1`) fail when joining or
    writing across mismatched regional and multi-regional datasets.

## 7. Environment Instructions (`[Environment-Name]/instructions.md`)

Record any environment-specific operational rules provided by the user in
`source/[Environment-Name]/instructions.md` or
`gcp/[Environment-Name]/instructions.md`. Typical contents include:

1.  Environment resource topology and how it maps across dev, test, and prod
    (including pointers to Terraform modules under `gcp/infrastructure/`).
2.  Authentication, service account impersonation, and CI/CD access patterns
    (record profile names, environment variable names, and Secret Manager
    resource paths only—never paste credential values; follow Ground Rule 5 in
    `SKILL.md`).
3.  Known discrepancies between environments (such as catalog suffixes or
    regional overrides).
