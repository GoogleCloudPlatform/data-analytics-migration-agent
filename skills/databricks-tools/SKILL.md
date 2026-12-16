---
name: databricks-tools
description: >-
  Skill to use each time you connect to Databricks or use Databricks CLI or need
  any information from Databricks, including running notebooks, jobs or SQL
  statements in the development environment. Don't use for Databricks
  discovery, metadata or code dumps, or table lineage (use
  databricks-migration), or for seeding synthetic test data (use
  gcp-am-prepare-test-data).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Authentication

-   You can find the workspace name in the Databricks host URL:
    `https://<workspace-name>.cloud.databricks.com` or
    `https://adb-<workspace-id>.10.azuredatabricks.net/`. To see the host of
    every configured profile, run `databricks auth profiles -o json`. To check
    one profile, run `databricks auth describe --profile <name>`; without
    `--profile` it describes the default profile. It masks tokens and secrets.

-   Never run commands or read files that expose Databricks or environment
    credentials, because the output stays in the conversation and in logs:

    *   `databricks auth env`, which prints credentials such as the access token
        in plain text.
    *   `databricks auth describe --sensitive`.
    *   `databricks auth token`.
    *   Anything that reads, prints, or filters `~/.databrickscfg` (or
        `$DATABRICKS_CONFIG_FILE`) or secret environment variables
        (`DATABRICKS_TOKEN`, `DATABRICKS_CLIENT_SECRET`, `DATABRICKS_PASSWORD`),
        including partial filters such as `grep -v token ~/.databrickscfg`,
        `sed`, `awk`, `head`, `cat`, `env`, `printenv`, or
        `echo $DATABRICKS_TOKEN`. Filtering `token` lines alone is unsafe
        because service principal and basic-auth profiles store `client_secret`,
        `azure_client_secret`, and `password` values. To check that a variable
        is set, test it without printing it: `[ -n "$DATABRICKS_TOKEN" ]`.

    To check authentication, use only `databricks auth profiles -o json` and
    `databricks auth describe --profile <name>` (without `--sensitive`). When
    quoting command output or writing diagnostics or summaries, replace any
    value after a `client_secret`, `token`, or `password` key with `[REDACTED]`
    (this never makes it safe to run a command that prints secrets). If a
    credential appears in command output anyway, don't repeat it, and tell the
    user to rotate it in Databricks or their identity provider (such as
    Microsoft Entra ID for `azure_client_secret`).

## Inspecting Compute Configuration & Runtime Defaults (Clusters, Jobs, Warehouses)

Before transpiling or migrating code, inspect the source compute environment to
determine the runtime version and configuration defaults—most critically,
whether ANSI mode is enabled (`spark.sql.ansi.enabled` = `true` vs `false`).
This setting controls SQL evaluation behavior for division by zero (`/` vs
`SAFE_DIVIDE`), string casts, date/timestamp parsing, array indexing, and
`size()` on `NULL`.

### 1. Inspecting All-Purpose Clusters

List and fetch cluster definitions:

```bash
# List all clusters
databricks clusters list --profile <profile> -o json

# Get details for a specific cluster by ID (positional argument)
databricks clusters get <cluster_id> --profile <profile> -o json
```

Key fields to extract:

*   `spark_version`: The Databricks Runtime (DBR) version string (e.g.,
    `"15.4.x-scala2.12"`, `"16.4.x-scala2.12"`, `"17.3.x-scala2.13"`).
*   `spark_conf`: Dictionary of Spark configuration properties. Look
    specifically for `"spark.sql.ansi.enabled"`.

### 2. Inspecting Automated Job Clusters (Workflows)

List and fetch job definitions:

```bash
# List all jobs
databricks jobs list --profile <profile> -o json

# Get details for a specific job by ID (positional argument)
databricks jobs get <job_id> --profile <profile> -o json
```

Inspect `settings.job_clusters[]` or `settings.tasks[].new_cluster`:

*   Check `spark_conf["spark.sql.ansi.enabled"]` and `spark_version`.
*   If `existing_cluster_id` is referenced instead, query that cluster using
    `databricks clusters get <cluster_id> --profile <profile> -o json`.

### 3. Inspecting Databricks SQL Warehouses

List and fetch SQL warehouse configurations:

```bash
# List all SQL warehouses
databricks warehouses list --profile <profile> -o json

# Get details for a specific warehouse by ID (positional argument)
databricks warehouses get <warehouse_id> --profile <profile> -o json
```

### 4. Determining ANSI Mode (`ansi_enabled`)

Use this deterministic 4-tier precedence rule to determine the effective
`ansi_enabled` flag:

1.  **Priority 1 (Highest) — Explicit Code / Session Configuration**:
    *   If the notebook or script sets
        `spark.conf.set("spark.sql.ansi.enabled", "true" | "false")` or
        `SET spark.sql.ansi.enabled = ...` / `SET ANSI_MODE = ...`, use that
        explicit boolean value (overrides all cluster and runtime defaults).
2.  **Priority 2 — Cluster / Job Configuration (`spark_conf`)**:
    *   If `spark_conf` contains `"spark.sql.ansi.enabled": "true"`, then
        `ansi_enabled = true`.
    *   If `spark_conf` contains `"spark.sql.ansi.enabled": "false"`, then
        `ansi_enabled = false`.
3.  **Priority 3 — Runtime Default for DBSQL Warehouses & DBR 17.0+ (Spark
    4.0+)**:
    *   **Databricks SQL Warehouses** (Serverless, Pro, Classic): Default to
        **ANSI mode** (`ansi_enabled = true`, default since Oct 2022).
    *   **DBR 17.0+ (Apache Spark 4.0+)**: Defaults to **ANSI mode**
        (`ansi_enabled = true`).
4.  **Priority 4 — Runtime Default for DBR 16.x and Earlier (Spark <= 3.5)**:
    *   **DBR 16.x and earlier (Apache Spark 3.x / 2.x, e.g. DBR 7.x–16.x)**:
        Defaults to **Non-ANSI (Permissive) mode** (`ansi_enabled = false`),
        even though `try_*` functions (`try_divide`, `try_cast`,
        `try_element_at`) were introduced in Spark 3.2 (DBR 10.0) and extended
        in Spark 3.4+ (DBR 13.0+).
5.  **Priority 5 — Offline Fallback (When Compute Metadata Is Unavailable)**:
    *   Check local dumped job/cluster JSON files (`source/.../jobs/*.json`)
        before running live `databricks` CLI commands. If no cluster, job, or
        runtime version metadata is available in the workspace, default to
        `ansi_enabled = false` for PySpark notebooks and Python scripts
        (`.ipynb`, `.py`) to preserve permissive `SAFE_DIVIDE` / `SAFE_CAST`
        safety, and `ansi_enabled = true` for standalone Databricks SQL
        warehouse queries (`.sql`) unless specified otherwise.
6.  **Forwarding to Migration & Translation Skills**: Pass `ansi_enabled`
    (`true` or `false`) to `gcp-am-translate-sql` and
    `gcp-am-transpile-dbx-to-bq` to ensure correct post-BQMS dialect
    adjustments.

## Running Databricks Notebooks and Jobs

Any command that starts a job or notebook run (for example
`databricks jobs submit` or `databricks jobs run-now`), and any write statement,
changes data. Run this only in the development environment (`development: true`
and not `reference: true`); every other environment is read-only for the agent
and changes only through the customer's CI/CD (see
`gcp-da-migration/references/environments.md`).

Don't start job or notebook runs or send write statements with the profile of a
`reference: true` or any other non-development environment: other people and
pipelines rely on that data, and the agent cannot undo the change.

### Before you start a job or notebook run or send a write statement

1.  **Pick the environment and profile.**

    *   Read `source/environments.yaml` and find the one environment with
        `development: true` and not `reference: true`. If there is none, or
        there are several, stop and ask the user.
    *   Take `profile`, `accountId` and `validationCatalogSuffix` from that
        environment's `technology: databricks` `systems` entry. Resolve any
        `${NAME}` or `${NAME:-default}` variable in `source/environments.yaml`
        (including `accountId` on other environments) as section 3 of
        `gcp-da-migration/references/environments.md` describes, and use the
        resolved values in the steps below.
    *   If the profile is missing, or the environment has several Databricks
        systems, ask the user.
    *   Always pass `--profile <development-profile>` explicitly on the CLI (or
        `WorkspaceClient(profile="<development-profile>")` in the Python SDK).
        Don't rely on the default profile or `DATABRICKS_CONFIG_PROFILE`, which
        may point to another environment.

2.  **Check the host, and stop on any doubt.**

    *   Run `databricks auth describe --profile <development-profile>`, take the
        URL from its `Host` line, and check the source it reports for the host
        and credentials: if either comes from an environment variable rather
        than `<development-profile>`, stop and ask the user. Use the text
        output, because its JSON shape is not verified.
    *   Remove any trailing `/` from that URL and from each value you compare it
        with. It must match one of the
        `<region>.workspaces.<workspace_name>.host` values in
        `source/<development-env>/databricks/<accountId>/databricks-account.json`
        (see `gcp-da-migration/references/databricks_account_schema.md`).
    *   It must not appear in any other environment's
        `source/<env>/databricks/*/databricks-account.json`, because one account
        can serve development, QA and production. If another environment in
        `source/environments.yaml` has a Databricks system
        (`technology: databricks`) with the same `accountId` but no
        `databricks-account.json`, the host can't be shown to be
        development-only: stop and ask the user.
    *   On a mismatch, a missing file or a command error, stop and tell the
        user. Don't fall back to matching workspace names.

3.  **Check the catalogs (the catalog rule).** Create, change, reset,
    recalculate or drop tables, views, schemas or volumes only in catalogs whose
    name ends with the development Databricks system's
    `validationCatalogSuffix`. To find what a job or notebook writes, read the
    job spec (the `--json` file for `submit`, or the output of
    `databricks jobs get <job_id> --profile <development-profile>` for
    `run-now`) and the notebook or other code of every task, with the task and
    job parameters resolved (including any runtime `--json` overrides passed to
    `run-now`, such as `job_parameters`, `notebook_params`, `python_params`,
    `python_named_params`, `sql_params`, `jar_params`, or
    `spark_submit_params`). If you can't tell every object it writes from these,
    if an object the job, notebook or statement writes is outside such a
    catalog, or if no suffix is configured, stop and ask the user instead of
    guessing.

4.  **Ask for approval.** Show the environment name, the profile, the host, the
    job spec path (or for `run-now`, the job ID and any `--json` parameter
    override payload; or the statement), and every table, view, schema or volume
    the job, notebook or statement writes. Then stop until the user explicitly
    says yes. Do this before the submit or run-now: with `--no-wait` there is no
    chance to stop the run afterwards.

### Configuring and submitting jobs

1.  **Prefer Serverless Compute (Recommended)**: To run tasks on Serverless
    compute, **do NOT define `new_cluster` or `existing_cluster_id`** in the
    task settings. By default, Databricks will execute the tasks on Serverless
    compute.

    *   *Benefits*: Serverless starts instantly (~5 seconds vs ~5 minutes for
        dedicated VM clusters) and avoids Azure subscription VM quota limits
        (e.g. `AZURE_QUOTA_EXCEEDED_EXCEPTION`).
    *   *Unity Catalog*: Serverless compute automatically supports Unity Catalog
        access.

2.  **Using Dedicated Compute (If Serverless is not available)**: If you must
    specify a cluster (e.g. using `new_cluster` configuration):

    *   **Single Node Cluster**: Set `"num_workers": 0` and configure the Spark
        profile as single node to conserve VM quota:

        ```json
        "spark_conf": {
          "spark.databricks.cluster.profile": "singleNode"
        },
        "custom_tags": {
          "ResourceClass": "SingleNode"
        }
        ```
    *   **Avoid Quota Families**: Avoid using VM families that have low quotas
        (like the DSv4 family, e.g. `Standard_D4s_v4`). Instead, try newer
        families like v5 or v6 (e.g. `Standard_D4ds_v6` or `Standard_D4s_v5`).
    *   **Enable Unity Catalog**: If the notebook queries tables in Unity
        Catalog, you must enable security mode on the cluster by specifying:

        ```json
        "data_security_mode": "SINGLE_USER",
        "single_user_name": "<user-email-or-service-principal-application-id>"
        ```

3.  **Submitting and Monitoring Jobs**:

    *   Only after the checks and approval above, submit a one-time multi-task
        job using the `databricks jobs submit` CLI. Use `--no-wait` to release
        the terminal immediately:

        ```bash
        databricks jobs submit --json @/path/to/spec.json --profile <development-profile> --no-wait
        ```
    *   To trigger an existing job in the development workspace with
        `databricks jobs run-now` (only after the checks and approval above):

        *   **Without parameter overrides**, pass `<job_id>` as a positional
            argument:

            ```bash
            databricks jobs run-now <job_id> --profile <development-profile> --no-wait
            ```
        *   **With job or task parameter overrides (`--json`)**, `--json` and
            positional arguments are mutually exclusive in the Databricks CLI
            (`v0.200+`) (`Error: when --json flag is specified, no positional
            arguments are required. Provide 'job_id' in your JSON input`):

            *   Omit the positional `<job_id>` argument and include the numeric
                `"job_id"` as an unquoted integer inside the `--json` payload
                (or `@/path/to/payload.json` file); omitting it sends
                `"job_id": 0` and fails on the server.
            *   Choose the parameter key from the
                `databricks jobs get <job_id> --profile <development-profile>`
                output read in step 3: use `"job_parameters"` when the job
                defines job-level `settings.parameters` (default for Asset
                Bundle jobs), or use the matching task-level key
                (`"notebook_params"`, `"python_params"`,
                `"python_named_params"`, `"sql_params"`, `"jar_params"`, or
                `"spark_submit_params"`) when the job uses legacy task-level
                parameters. Do not mix `"job_parameters"` and task-level keys in
                one request:

            ```bash
            databricks jobs run-now --profile <development-profile> \
              --json '{"job_id": <job_id>, "job_parameters": {"catalog": "<dev_catalog>", "run_date": "<YYYY-MM-DD>"}}' \
              --no-wait
            ```
    *   After submitting or triggering a run with `--no-wait`, poll job run
        status using:

        ```bash
        databricks jobs get-run <run_id> --profile <development-profile> -o json
        ```

        Wait until `state.life_cycle_state` reaches `TERMINATED`, `SKIPPED`, or
        `INTERNAL_ERROR`, and verify that `state.result_state` is `SUCCESS`
        before running downstream validation (otherwise stop and surface
        `state.state_message`).

## Reading Complete Results from Databricks APIs

Several Databricks APIs return only part of a result per response and do **not**
raise an error when the rest is left unread. Reading just the first response
leads to silent data loss (for example missing jobs, missing lineage edges, or
tables that look smaller than they are and cause false mismatches in
validation).

### SQL Statement Execution API (`/api/2.0/sql/statements`)

Prefer reading table data over JDBC or the Databricks SQL connector. If you do
use the Statement Execution API (`databricks api post /api/2.0/sql/statements`
or `w.statement_execution.execute_statement(...)`), do not read only
`result.data_array` of the first response:

*   Results are split into chunks. Keep fetching
    `/api/2.0/sql/statements/<statement_id>/result/chunks/<next_chunk_index>`
    while `next_chunk_index` is set.
*   Compare the number of rows received with `manifest.total_row_count`.
*   Check `manifest.truncated`; results cut by `row_limit` or `byte_limit` are
    only flagged there, not reported as an error. Inline results over 25 MiB
    fail the statement, so narrow the query or read the table in slices.

Outside the development environment, send only read-only `SELECT` statements.
Any write statement (DDL or DML, such as `INSERT`, `UPDATE`, `MERGE`, `DELETE`,
`CREATE`, `DROP` or `TRUNCATE`) follows the development-only rule, the host
check, the catalog rule and the approval gate in "Before you start a job or
notebook run or send a write statement" above.

### Paginated REST list endpoints

List endpoints such as `/api/2.1/jobs/list` return one page per call (20 jobs by
default, at most 100) plus a `next_page_token`. When calling them directly, keep
requesting pages with `page_token=<next_page_token>` until the response no
longer contains a token (or reports `has_more: false`). The Python SDK list
methods (for example `w.jobs.list()`) paginate automatically; the generic
`w.api_client.do(...)` call and `databricks api get` do not. Scripts in the
`databricks_migration` skill use the shared `databricks_pagination` helper for
this.

## Gotchas

*   The host check does not make tables safe when development and production use
    separate workspaces that share a metastore: the workspace hosts differ, so
    the host check passes, and the catalog rule is the only guard. When
    development and production share a workspace, the same host serves both and
    appears in both account files, so the host check in step 2 stops: ask the
    user.
*   `--no-wait` returns at once and leaves no chance to stop the run, so the
    approval gate must come before the submit or run-now.
*   In the Databricks CLI (`v0.200+`), `databricks jobs run-now` rejects
    combining a positional `<job_id>` with `--json`; pass the numeric `"job_id"`
    inside the `--json` payload instead (leaving `"job_id"` out of `--json`
    sends `"job_id": 0`).
*   Environment variables such as `DATABRICKS_HOST`, `DATABRICKS_TOKEN`,
    `DATABRICKS_CLIENT_SECRET`, and `DATABRICKS_PASSWORD` can override a
    profile's settings, so a command may reach another workspace than the
    profile names. Check the host that `databricks auth describe` reports and
    where it comes from; if the host or credentials come from an environment
    variable rather than `<development-profile>`, stop and ask the user. To
    check that a variable is set, test it without printing it:
    `[ -n "$DATABRICKS_HOST" ]`. Never print or filter `~/.databrickscfg` or
    secret variables (see [Authentication](#authentication)).
*   A host may or may not end in `/`. Remove the trailing `/` from both sides
    before comparing, or identical hosts look different.
