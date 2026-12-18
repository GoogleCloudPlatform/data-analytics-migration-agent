---
name: gcp-bqms-validation
description: >-
  Compares data in Databricks or Snowflake source tables with migrated
  BigQuery/BigLake target tables using the BQMS Validation Service. Use when
  verifying a Databricks-to-BigQuery or Snowflake-to-BigQuery migration, or
  comparing pipeline outputs between source and destination.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# BQMS (BigQuery Migration Services) Validation Service

Instructions to configure, deploy, and run the **BQMS Validation Service** to
validate data equality during **Databricks** or **Snowflake** to
**BigQuery/BigLake** migrations.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Configuration layout

Validation configuration needs to be created for each environments pair that is
used for validation. Follow pattern
`migration/validation-config-{source-env}-{dest-env}.yaml` to name and use the
files. These files are meant to be committed, so they never contain a token (see
[Credentials](#credentials)).

> [!IMPORTANT] Never read or filter credential files (`~/.databrickscfg`,
> `~/.snowflake/`, `~/.config/gcloud/`), dump the environment (`env`,
> `printenv`, `env | grep ...`), print credential variables (such as
> `echo $BQMS_VALIDATION_SOURCE_PASSWORD`), or run secret-printing commands
> (`databricks auth token`, `databricks auth env`,
> `databricks auth describe --sensitive`, `databricks tokens create`,
> `gcloud secrets versions access`), not even while debugging a failed
> connection. Check that a password variable is set only with
> `[ -n "$BQMS_VALIDATION_SOURCE_PASSWORD" ] && echo set || echo unset`, and if
> it is `unset`, ask the user to export it in their terminal and restart the
> agent (see [Credentials](#credentials)).

## Prerequisites & Setup

### 1. Verification of existing setup

Verify that the BQMS Validation Service tool is installed and properly
configured on your local machine by performing the following checks:

#### A. Verify Java Version Compatibility

Run `java -version` to check the default JDK. The tool requires **Java 11 to
21**; JDK 21 is recommended.

*   **If Java version is 23 or higher** (for example JDK 25, the default on some
    machines): Hadoop security libraries will fail with
    `UnsupportedOperationException: getSubject is not supported`.
*   **Action**: You **must** run the tool under a JDK from 11 to 21 (21
    preferred) by prepending its `bin` directory to `PATH`. The location varies
    by machine, so find one first instead of assuming a path. Check
    `$JAVA_HOME`, `ls -d /usr/lib/jvm/*/`, `update-alternatives --list java`,
    and `~/.sdkman/candidates/java/`, and confirm with
    `<jdk>/bin/java -version`. If none is installed, ask the user to install or
    point to one.

    ```bash
    PATH=<jdk-11-to-21>/bin:$PATH run validate ...
    ```

#### B. Verify CLI Binary Availability

Verify that the `run` binary is on `PATH` and functional (`run --help`); if not
found, check `PATH` or see
[Requirements & Installation](#2-requirements-installation).

#### C. Test Connection for a Specific Environment Config Pair

Run only the schema pillar on
`migration/validation-config-{source-env}-{dest-env}.yaml` to verify that both
connections, credentials, and network paths work (reads table metadata only,
finishing in about a minute without scanning data):

```bash
run validate migration/validation-config-{source-env}-{dest-env}.yaml --schema
```

-   **Expected Output**: The CLI exits with code `0` and the
    `VALIDATION RUN SUMMARY` shows `Status: COMPLETED`, `Errors: 0`, and
    `Passed` equal to the number of table pairs checked. A
    `Schema: COMPLETED_WITH_MISMATCHES` line still proves that both connections
    work (such tables still count as `Passed`); it only means the table schemas
    differ (see `column_details.txt`).
-   **Single table**: add `--table <source_table_name>`. Matching against
    `sourceTable.name` is case-sensitive, and a name that matches no table exits
    with code `0` and `Passed: 0` without connecting to anything, so always
    check `Passed`.
-   **Common Errors**:
    -   A broken connection makes the CLI exit with code `1` and print
        `Status: ERROR` with details such as
        `Failed to hydrate metadata: Failed to get schema for table`.
    -   If this command fails with a timeout or credentials error, check if you
        need to authenticate via `gcloud auth application-default login`, or if
        the source credential is missing or expired. Check only whether the
        exported per-host variable (normally `BQMS_VALIDATION_SOURCE_PASSWORD`)
        is set (never print it or read `~/.databrickscfg`); if it is `unset`, or
        `set` but the source rejects it (`401`, expired token), ask the user to
        export a new one in their terminal and restart the agent, without asking
        for the value. For `passwordSecret`, ask the user to check that the
        Secret Manager secret version and resource path exist (see
        [Credentials](#credentials)).
    -   If the BigQuery connection fails with `400 Bad Request: Project
        'projects/...' not found or deleted` (`USER_PROJECT_DENIED`), your
        Application Default Credentials (ADC) quota project is out of sync with
        the target GCP project. Run `gcloud auth application-default
        set-quota-project <your-gcp-project-id>` to synchronize it.

> [!NOTE] `run config --test-connections` (legacy `0.4.x` releases) does not
> exist in `0.5.x` and later (verified on `0.7.22`), and `run validate` has no
> `-f` flag. Always pass the config path as a positional argument.

### 2. Requirements & Installation

-   **Java** (see
    [Verify Java Version Compatibility](#a-verify-java-version-compatibility)),
    **gcloud CLI** (authenticated), and network access to the source database
    (Databricks JDBC `443` or `<account>.snowflakecomputing.com:443`) and GCP
    APIs.
-   Verify if the `run` command is available in the workspace or paths. If it is
    not, choose one of the install paths below based on what the user provides.
-   **Pinned install** (required for production, regulated, or egress-restricted
    environments): use it when the user provides an approved
    `VALIDATION_VERSION` and its SHA-256 digest (`APPROVED_SHA256`) recorded
    during their own release vetting. Never look up the expected digest yourself
    from `bqms-validation-prod` or any other registry you download the archive
    from, because a digest from the download source cannot detect a tampered
    archive. If such an environment has no approved version and digest, ask the
    user for them instead of installing the latest version. Verify the digest
    before unzipping (on macOS, substitute `shasum -a 256 -c -` for
    `sha256sum --strict -c -`):

    ```bash
    VALIDATION_VERSION="<approved-version>"
    APPROVED_SHA256="<approved-64-hex-sha256>"
    gcloud artifacts generic download \
      --project=bqms-validation-prod --location=us-west1 --repository=prod \
      --package=standalone --version="${VALIDATION_VERSION}" --destination="." && \
    printf '%s  %s\n' "${APPROVED_SHA256}" "bqms-validation-standalone.zip" | sha256sum --strict -c - && \
    unzip bqms-validation-standalone.zip -d bqms-validation && cd bqms-validation
    ```

    If the user mirrors the archive in an internal Cloud Storage bucket or
    Artifact Registry repository, replace the
    `gcloud artifacts generic download` step with a download from that mirror
    (for Artifact Registry, use the mirror's `--project`, `--location`, and
    `--repository`) and keep the same checksum check before `unzip`, for
    example:

    ```bash
    gcloud storage cp "gs://<mirror-bucket>/<path>/bqms-validation-standalone.zip" .
    ```

    If the user asks how to obtain `APPROVED_SHA256`, tell them to record it
    during release vetting, for example with `gcloud artifacts files list
    --project=bqms-validation-prod --location=us-west1 --repository=prod
    --package=standalone --version=<version> --flatten=hashes
    --filter='name~":bqms-validation-standalone\.zip$" AND hashes.type=SHA256'
    --format='value(hashes.value)'`, but never run it yourself to fill in
    `APPROVED_SHA256` during an install.

-   **Development workstation latest install** (non-production only, when the
    user provides no approved version and digest): download the latest
    `standalone` package from `bqms-validation-prod` in a single shell command:

    ```bash
    VALIDATION_VERSION=$(gcloud artifacts versions list \
      --project=bqms-validation-prod --location=us-west1 --repository=prod \
      --package=standalone --sort-by=~create_time --limit=1 \
      --format='value(name.basename())') && \
    gcloud artifacts generic download \
      --project=bqms-validation-prod --location=us-west1 --repository=prod \
      --package=standalone --version="${VALIDATION_VERSION}" --destination="." && \
    unzip bqms-validation-standalone.zip -d bqms-validation && cd bqms-validation
    ```

Work with the user to choose an install location (e.g. `~/bin/bqms-validation`)
and add `run` to `$PATH`. Check the version with `run --version`, and upgrade an
existing development installation in place (configuration, state, and `drivers/`
preserved) with `run update --latest`. Do not run `run update` on a CLI that was
installed for you (e.g. a pre-staged `bin/run` wrapper or read-only install
directory) or in locked-down environments; use it as is and tell the user if it
is too old.

> [!WARNING] Installations downloaded from the legacy `bqms-datavalidation`
> project (for example `0.4.3`) update from that legacy project, which stops at
> `0.5.10`. Replace them with a fresh download from `bqms-validation-prod`
> instead of running `run update`. After upgrading, see "Upgrading over an
> existing `validation_results` dataset" in `references/troubleshooting.md`.

## Connection Configuration

Configure `connections` in your configuration file (usually
`validation-config.yaml` placed in the `migration/` directory).

-   **Required default scope per connection**: The CLI appends each connection's
    default scope fields to the driver URL and fails at startup if any is
    omitted
    (`IllegalArgumentException: <field> is required for <Dialect> connection`).
    Set them on every connection to an existing schema or dataset as shown
    below; see [Table Naming Constraints](#table-naming-constraints) for how
    discovered 3-part names and hand-written 1-part names interact with these
    defaults.
-   **Development target project**: set the target `projectId` and
    `billingProjectId` to the development project (`project` of the development
    environment in `gcp/environments.yaml`). Compiled mappings
    (`mappings/<technology>/<namespace>/tables.yaml`) name the reference project
    in `targetName` instead.

### Databricks Source Connection

```yaml
connections:
  source:
    dialect: databricks
    host: <databricks-workspace-host>
    port: 443
    httpPath: sql/protocol/v1/o/...;EnableArrow=0
    catalog: <databricks-catalog> # Append validationCatalogSuffix from source/environments.yaml in dev
    schema: <default-databricks-schema>
    user: token
    # No password key: the user exports BQMS_VALIDATION_SOURCE_PASSWORD (see Credentials).
  target:
    dialect: bigquery
    projectId: <development-gcp-project-id>
    billingProjectId: <development-gcp-project-id>
    dataset: <default-bigquery-dataset>
```

**Note:** Always append `;EnableArrow=0` to the Databricks `httpPath` connection
string. Under Java 17/21, Apache Arrow memory deserialization attempts direct
memory JVM reflection restricted by modern JDK module boundaries, causing
validation connection failures.

### Snowflake Source Connection

```yaml
connections:
  source:
    dialect: snowflake
    account: <accountId>.snowflakecomputing.com
    warehouse: <SNOWFLAKE_WAREHOUSE>
    database: <SNOWFLAKE_DATABASE>
    schema: <SNOWFLAKE_SCHEMA>
    user: <snowflake-user>
    passwordSecret: projects/<project>/secrets/<secret-name>/versions/latest
  target:
    dialect: bigquery
    projectId: <development-gcp-project-id>
    billingProjectId: <development-gcp-project-id>
    dataset: <default-bigquery-dataset>
```

-   **Host (`account`)**: `source/environments.yaml` and the
    `mappings/snowflake/<namespace>/` folders hold only the bare account
    identifier, so append `.snowflakecomputing.com` to the Snowflake system's
    `accountId` (resolve a `${VAR}` value first). An `<org>-<account>` ID such
    as `myorg-myaccount` becomes `myorg-myaccount.snowflakecomputing.com`; a
    regional account locator keeps its region segments
    (`xy12345.us-east-1.aws.snowflakecomputing.com`). The namespace folder name
    keeps only the first label of a locator, so take the host from `accountId`,
    not from the folder name.
-   **Credentials**: alternatively, omit `passwordSecret` and have the user
    export `BQMS_VALIDATION_SOURCE_PASSWORD` (or
    `BQMS_VALIDATION_SOURCE_PASSWORD_SECRET` for `passwordSecret`) in their
    terminal; never add a `password` key to the config file (see
    [Credentials](#credentials)).
-   **Float tolerance**: Snowflake `FLOAT` / `DOUBLE` values are approximate, so
    exact matches can fail on representation differences. The BQMS Validation
    Snowflake guide recommends a tolerance on every floating-point column:
    `columnSettings.columns.<column>.aggregate.tolerance: 0.0001`.

Test connection health with
`run validate migration/validation-config-{source-env}-{dest-env}.yaml --schema`
(see
[Test Connection](#c-test-connection-for-a-specific-environment-config-pair)).

### Credentials

Validation configs are committed and the agent reads them, so a token written
there ends up in Git and in the conversation and logs. Keep it out of the file:

-   **Interactive dev runs**: leave out `password:`. The user creates a
    short-lived personal access token for pre-production use only and exports
    `BQMS_VALIDATION_<CONNECTION>_PASSWORD` in their own terminal before
    starting the agent. The connection name is uppercased (`source` →
    `BQMS_VALIDATION_SOURCE_PASSWORD`). The CLI reads one variable per
    Databricks connection, but the user exports only one per `host` (normally
    `BQMS_VALIDATION_SOURCE_PASSWORD`, even when `connections:` lists only
    per-schema connections such as `sourceraw`): for every other connection on
    that `host`, pass its variable inline from the exported one when you run the
    CLI. The command then names only the variables, never the token:

    ```bash
    BQMS_VALIDATION_SOURCERAW_PASSWORD="$BQMS_VALIDATION_SOURCE_PASSWORD" run validate <config> --schema
    ```

    Don't write a `${...}` reference in `password:` instead: the CLI sends it
    literally and the connection fails with `401`. Which environments the agent
    may change is defined in `gcp-da-migration/references/environments.md` §2.
-   **Shared, CI or production configs**: reference Secret Manager with
    `passwordSecret: projects/<project>/secrets/<name>/versions/latest`
    (optional `secretProjectId` and `secretImpersonateServiceAccount`). Ask the
    user for the secret resource path instead of inventing or creating a secret.
    A `passwordSecret:` value is a resource path, not a token, so you may read
    and write it.
-   **Agent rules**: never ask the user to paste secrets, and never read, print,
    or rewrite credential lines yourself. Before reading or editing a config,
    check for inline credentials (prints line numbers only):

    ```bash
    grep -n -E "(^|[{,])[[:space:]]*[\"']?(password|client_secret|clientSecret|azure_client_secret|token)[\"']?[[:space:]]*:|(^|[^[:alnum:]])(dapi|dose)[0-9a-f]{32}|[;&?]([Pp][Ww][Dd]|[Pp][Aa][Ss][Ss][Ww][Oo][Rr][Dd]|Auth_ClientSecret|Auth_AccessToken|OAuth2Secret|OAuth2AccessToken)=" <config> | cut -d: -f1
    ```

    No output means no `password`/`client_secret`/`token` key (`user: token` and
    `passwordSecret:` do not match), JDBC secret, or `dapi…`/`dose…` token, so
    you may edit normally without adding credentials. Any line number means do
    not open or filter the file (`grep -v` still leaks multi-line or
    `client_secret` values); follow **Leaked credential**. In diagnostics,
    replace any value after a `client_secret`, `token`, or `password` key with
    `[REDACTED]`.
-   **Check the variables without printing them**: run the top note's
    `[ -n ... ]` check for the per-host variable and each connection with a
    different `host`, then `run validate <config> --schema`.
-   **Leaked credential**: if a config holds a secret or one appears in output,
    don't repeat it; tell the user to remove it and rotate it in Databricks or
    their identity provider (such as Microsoft Entra ID for
    `azure_client_secret`).

## Table & Column Migration Mapping

### 1. Table-Level Mapping

Choose the connection layout by how the `tables` list is produced:

-   **You write `tables` yourself** (no `run discover` output) and the tables
    span more than one schema or dataset: use one source connection per source
    schema and one BigQuery connection per target dataset, with **unqualified**
    table names (no dots), not the single `source`/`target` pair shown above.
    Template: `references/column_and_scope_mappings.md` (`Table-Level Mapping`).
-   **`run discover --tables-yaml` wrote `tables`**: keep its single
    `source`/`target` pair and its qualified table names.

```yaml
connections: # plus host, port, httpPath, user, billingProjectId as above
  sourcebronze: { dialect: databricks, catalog: <databricks-catalog>, schema: bronze }
  targetbronze: { dialect: bigquery, projectId: <development-gcp-project-id>, dataset: lake_bronze }
tables:
  - sourceTable: { connection: sourcebronze, name: raw_orders }
    targetTable: { connection: targetbronze, name: raw_orders }
```

### 2. Column-Level Mappings & Value Normalization

Read **`references/column_and_scope_mappings.md`**
(`Column-Level Mappings & Value Normalization`) when configuring
`columnSettings` on a table entry for column renames (`targetColumn`), wildcard
column exclusions (`exclude`, including dynamic runtime/audit timestamps such as
`*_timestamp` or `*_at`), floating-point/timestamp rounding (`precision`),
casing/SQL expression normalization (`transform` / `transformExpression`), or
aggregate tolerances (`aggregate.tolerance` for low-scale `DECIMAL(p, s)` `AVG`
rounding on Databricks and `FLOAT` columns on Snowflake).

## Automated Discovery & Run

### 1. Discover Schema & Scaffold Config

Scaffolds or updates table and column mappings—table/column renames
(`targetColumn`), unsupported-type exclusions, and primary keys—from the
combined `mappings/<technology>/<namespace>/tables.yaml` bundle emitted by
`tablemap build` (`databricks` or `snowflake`) or a Dumper ZIP (`--zip`). Online
JDBC discovery is not available:

```bash
run discover --tables-yaml mappings/<technology>/<namespace>/tables.yaml \
  [--schemas <source_schema>] [--target-dataset <bq_dataset>] \
  --combine --update -f migration/validation-config-{source-env}-{dest-env}.yaml
```

Pass `--tables-yaml` the combined `tables.yaml` bundle (not a per-table YAML or
legacy `mappings/` folder lacking `tables.yaml`, which `0.7.22` skips with
`tables: []`). `--update` merges into `-f` without overwriting `connections`,
`googleCloudStorage`, or manual `columnSettings` (`run validate` takes a
positional path, not `-f`; omit `--target-dataset` for multi-dataset `mappings/`
to keep `<project>.<dataset>.<table>`; omitting `--combine` writes to
`validation_config/`).

#### Post-discovery checklist

After every `run discover --update`, verify each generated `tables` entry:

-   [ ] `tables` is non-empty (`run discover` exits `0` with `tables: []` when
    `0` tables match; see `references/troubleshooting.md`).
-   [ ] `sourceTable.connection` and `targetTable.connection` match keys under
    `connections` (`run discover --tables-yaml` always writes `source` and
    `target`).
-   [ ] Every connection under `connections` sets its required default scope
    fields to an existing schema or dataset, while keeping the discovered table
    names intact (see [Table Naming Constraints](#table-naming-constraints)).
-   [ ] `targetTable.name` uses the development project (replace any
    `<reference-project>.` prefix from compiled `targetName` with the
    development `projectId`).
-   [ ] On Databricks development sources, `sourceTable.name` and the
    connection's `catalog` include the development environment's
    `validationCatalogSuffix` from `source/environments.yaml` (see
    `gcp-da-migration/references/environments.md` §4).
-   [ ] On Databricks sources, `sourceTable.comparisonKeys` lists only numeric
    key columns; remove string or timestamp keys (see
    `references/troubleshooting.md`, Sections 4 and 8).
-   [ ] On Databricks sources, `DECIMAL(p, s)` columns with `s < 5` (or `p > 34`
    and `p - s > 29`) set scalar
    `columnSettings.columns.<column>.aggregate.tolerance` per
    `references/column_and_scope_mappings.md` (`Aggregate Tolerances`), e.g.
    `0.000001` for `DECIMAL(5, 2)`.
-   [ ] On Snowflake sources, floating-point columns have an aggregate tolerance
    (see [Snowflake Source Connection](#snowflake-source-connection) and
    `references/column_and_scope_mappings.md`, `Aggregate Tolerances`).
-   [ ] `run validate <config> --schema` reports `Errors: 0` and `Passed` equal
    to the number of table pairs.

### 2. Execute Validation

Pass the config path as a positional argument (no `-f` flag; relative, absolute,
`~`, directory, and glob paths resolve). Restrict to specific tables with
`--table <source_table_name>` (repeatable or comma-separated, case-sensitive):

```bash
run validate migration/validation-config-{source-env}-{dest-env}.yaml [--table <source_table_name>]
```

Other flags: `--output-dir <dir>` (default `/tmp/validation_outputs`),
`--gcs-path <gs://...>`, and `--schema` / `--aggregate` / `--data` (see
`run validate --help`).

### 3. Execution Strategies (`SMART` Mode)

The validation engine dynamically assigns strategies by table size:

-   **Small Tables (< 100k rows):** `BRUTE_FORCE` (full direct scan).
-   **Large Tables with PKs:** bisection (highly accurate recursive hashing).
-   **Large Tables without PKs:** sampling (native validation on a subset).

To force a strategy, set `strategy:` on the table entry. Valid values are
`SMART` (default), `SAMPLE`, `BRUTE_FORCE`, and `MANUAL`; other names such as
`SAMPLING` or `BISECT` fail with `No enum constant ... ValidationStrategy`.

## Limiting Comparison Scope (Filters & Partitioning)

To validate large tables efficiently or compare a single partition/date window,
read **`references/column_and_scope_mappings.md`** (`Limiting Comparison Scope`)
for **`whereClause`** and **`partitioning`** (`INTEGER_RANGE` / `partitionSize`)
templates. In `whereClause` / `targetTable.whereClause`, always cast temporal
columns explicitly (e.g. `CAST(order_date AS DATE) = DATE '2025-01-01'`,
`CAST(created_at AS TIMESTAMP) >= TIMESTAMP '2025-01-01 00:00:00'`); uncast
columns compared to typed `DATE`/`TIMESTAMP` literals fail joined-table creation
because sampled source temporal columns are staged as `STRING` in BigQuery.

## Staging & Lifecycle Settings

> [!IMPORTANT] **GCS Staging Configuration**: Include `googleCloudStorage` in
> `validation-config.yaml` with a valid `gcsPath` (e.g.,
> `gs://<project-id>-bqms-validation-staging`). Omitting `googleCloudStorage`
> during stream-mode validations (`staging: STREAM`) or partitioned executions
> causes `bqms-validation` to fail with a `NullPointerException`.

```yaml
googleCloudStorage:
  gcsPath: gs://my-validation-bucket # Required: Valid GCS bucket path
  format: PARQUET # PARQUET or CSV
  staging: STREAM # STREAM (recommended) or LOCAL
resultTtlHours: 24 # Auto-prunes validation run tables in BigQuery (omit for infinite)
results:
  location: us-central1 # Must match the region of the target datasets (defaults to US)
```

### Results Dataset Location (`results.location`)

The tool runs its aggregate and comparison queries in the location of the
`validation_results` dataset, which is created in the `US` multi-region unless
`results.location` is set. If the target BigQuery datasets live in another
region (e.g. `us-central1`), set `results.location` to that region, or the run
fails with `Not found: Dataset <your-gcp-project-id>:<dataset> was not found in
location US`. Check the target dataset region with
`bq show --format=prettyjson <your-gcp-project-id>:<dataset>` (`location`
field). An existing `validation_results` dataset cannot be moved to another
region; drop it (after confirming with the user) so the next run recreates it in
the configured location.

## Advanced Performance Optimization

Read `references/performance.md` when tuning `maxConcurrency` or
`skipRandomization` for very large or heavily loaded tables.

## Outputs & Analyzing Validation Results

The validation service writes local/GCS report files (`validation_summary.txt`,
`column_details.txt`, `results.json`, `queries.sql`) and BigQuery tables/views
(`run_history`, `run_metrics`, `slice_execution`, and mismatch tables). Start
with `validation_summary.txt`, then `column_details.txt` for tables with
mismatches. Read `references/analyzing_results.md` when interpreting `COMPLETED`
/ `COMPLETED_WITH_MISMATCHES` / `HEALED` / `ERROR` statuses, report files, the
`validation_results` BigQuery tables and views, or common failure scenarios
(precision, `NULL` vs. empty string, timezones, padding, binary data).

## Troubleshooting & Known Limitations

Read `references/troubleshooting.md` for symptoms, causes, and workarounds (Java
23+ `getSubject`, Java 17+ Arrow `;EnableArrow=0`, empty-table
`NullPointerException` in hash aggregate mode, string/timestamp `comparisonKeys`
errors and `Failed to discover primary keys` warnings on Databricks,
`out of valid NUMERIC range` sample loads, `Invalid cast from STRUCT<...>` when
a column matches the table name, `Failed to deploy generated view DDL` over a
legacy `validation_results` dataset,
`IllegalArgumentException: <field> is required` connection scope errors,
`STRING, DATE` / `STRING, TIMESTAMP` joined-table errors from uncast typed
temporal literals in `whereClause`, and empty `tables: []` output from
`run discover --tables-yaml`). Connection keys under `connections` must be
strictly **alphanumeric** (underscores `_` fail with
`Connection names must be alphanumeric`).

### Table Naming Constraints

`tables` entries accept no `schema` or `dataset` property, and every connection
requires non-empty default scope fields naming an existing schema or dataset
(`catalog` + `schema` on `databricks`, `database` + `schema` on `snowflake`,
`projectId` + `dataset` on `bigquery`). Follow
[Table-Level Mapping](#1-table-level-mapping): never mix 1-part and 2-part names
in hand-written configs, and keep the generated 3-part (or `--target-dataset`
2-part) names in `run discover --tables-yaml` configs, which override connection
defaults without double-qualifying.
