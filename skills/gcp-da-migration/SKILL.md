---
name: gcp-da-migration
description: >-
  Orchestrates end-to-end data analytics migrations to GCP, including project
  directory and environment setup (environments.yaml), Databricks account and
  workspace discovery and metadata/code/job dumping (dbx-dump), lineage-based
  table and pipeline migration planning, execution tracking, and multi-level
  data validation. Use when setting up or verifying a migration project,
  configuring source/target environments, discovering Databricks accounts,
  workspaces, or metastores, dumping schemas/notebooks/jobs, or planning and
  migrating tables, relations, or pipelines to GCP. Don't use for read-only
  workstation/CLI prerequisite diagnostics (use gcp-da-migration-doctor),
  provisioning GCP Terraform resources (use gcp-da-infrastructure), translating
  individual SQL queries (use gcp-am-translate-sql), or translating single
  Python code units in isolation (use gcp-am-translate-python-code-unit-dbx).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# GCP Data Analytics Migration Orchestrator (`gcp-da-migration`)

Orchestrates the end-to-end lifecycle of migrating data analytics workloads to
GCP across 5 phases:

-   **Phase 0 — Project & Environment Setup**: `references/environments.md` and
    `assets/example-environments.yaml`
-   **Phase 1 — Source Discovery & Asset Dump**:
    `references/databricks_discovery.md` and
    `references/databricks_account_schema.md`
-   **Phase 2 — Lineage Graph & Migration Planning**:
    `references/migration_process.md`, `references/artifact_layout.md`, and
    `assets/migration-plan-example.md`
-   **Phase 3 — Artifact Translation & Execution Tracking**:
    `references/migration_process.md` and `assets/example-relations-status.json`
-   **Phase 4 — Multi-Level Validation & Reporting**: `references/validation.md`

Benchmark trigger queries and assertions are maintained in
`evals/trigger_evals.json`.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Migration Project Structure & Ground Rules

A migration project workspace contains 4 top-level directories:

-   **`source/`** (`source/<environment>/<technology>/<instance>/...`):
    Discovered source metadata, workspace code, job definitions, and
    `source/environments.yaml`.
-   **`gcp/`**: Target GCP environment definitions (`gcp/environments.yaml`),
    environment instructions (`gcp/[Environment-Name]/instructions.md`),
    translated workspace code (`gcp/code/<workspace>/`), Cloud Composer Airflow
    DAGs (`gcp/composer/dags/<dag_id>.py`), project-free DDL files
    (`gcp/ddl/<dataset>/<table>.sql`, applied in development and handed over for
    CI/CD), and infrastructure configs (`gcp/infrastructure/`).
-   **`migration/`**: Migration configuration (`migration/table-mappings/`,
    `migration/workspaces-migration.json`), per-pipeline migration plans and
    reports (`migration/docs/<scope>/<slug>.plan.md` and
    `migration/docs/<scope>/<slug>.report.md`), reusable migration patterns
    (`migration/patterns/<pattern-name>/documentation.md`), validation configs,
    and relation status tracking (`migration/relations-status.json`).
-   **`action_ledger/`**: Structured audit logs recording transformation
    actions, schema mapping decisions, and validation outcomes across migration
    artifacts.

Intermediate, regenerable files (such as DAG skeletons) go under the git-ignored
`.tmp/<scope>/<slug>/` directory. `references/artifact_layout.md` defines
`<scope>` and `<slug>` and all naming rules.

String values in `environments.yaml` may reference variables (`${NAME}` or
`${NAME:-default}`) resolved from the process environment, `.env.local`
(personal, never committed), and `.env` (shared defaults) in the project root.
See `references/environments.md`.

```text
<MIGRATION_PROJECT_ROOT_DIR>/
├── .env                  (optional, shared non-secret variable defaults)
├── .env.local            (optional, personal overrides, git-ignored)
├── .tmp/[scope]/[slug]/  (intermediate files, git-ignored)
├── source/
│   ├── environments.yaml
│   └── [Environment-Name]/
│       ├── instructions.md
│       └── [technology]/[instance-or-account]/...
├── gcp/
│   ├── environments.yaml
│   ├── [Environment-Name]/instructions.md
│   ├── code/[workspace]/
│   ├── composer/dags/[dag_id].py
│   ├── ddl/[dataset]/[table].sql  (project-free DDL, handed over for CI/CD)
│   └── infrastructure/
├── migration/
│   ├── docs/[scope]/
│   │   ├── [slug].plan.md
│   │   └── [slug].report.md
│   ├── relations-status.json
│   └── patterns/[pattern-name]/documentation.md
└── action_ledger/
```

### Ground Rules

1.  **Load Complementary Skills On Demand**: Complete Step 0 clarification
    before loading sibling skills or unrelated files. Load
    `databricks-migration` only for Databricks discovery, lineage, or migration
    (skip Phase 0, Snowflake-only, or warm-resume edits reusing lineage). Load
    `gcp-am-action-ledger` to log every state-changing action (including Phase 2
    warnings and plan path) and recall history only for in-scope artifacts with
    `action_ledger/` entries (never on clarification-only turns).
2.  **Use Skill Assets In Place**: Execute scripts and read reference or
    template files directly from their skill directories rather than copying
    them into the migration project.
3.  **No Placeholder Clutter**: Do not create placeholder files in project
    directories other than `.gitkeep` when required by Git, and remove
    `.gitkeep` as soon as real files are written.
4.  **Keep Production Off the Agent Workstation**: Live access—DDL/DML
    (`CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `bq mk`, `bq rm`), live discovery,
    and test runs—happens only in `development: true` (not `reference: true`).
    QA, staging, and production get no agent credentials: use a reviewed
    admin-run offline dump and hand over files (`gcp/ddl/`) for CI/CD
    (`references/environments.md` §2).
5.  **Never Print or Read Credential Files or Environment Secrets**:

    -   **Never read or filter**: Do not read, print, or partially filter
        credential files (`~/.databrickscfg`, `$DATABRICKS_CONFIG_FILE`,
        `~/.config/gcloud/application_default_credentials.json`,
        `$GOOGLE_APPLICATION_CREDENTIALS`) or environment secrets (`env`,
        `printenv`, `set`, `echo $DATABRICKS_TOKEN`,
        `echo $DATABRICKS_CLIENT_SECRET`, `echo $DATABRICKS_PASSWORD`), even
        with `grep -v token`, `sed`, `awk`, or `head`, because profiles also
        store `client_secret` (`azure_client_secret`) and `password` values and
        any output stays in the session transcript and logs.
    -   **Inspect the environment safely**: The shell environment holds
        credentials (for example `BQMS_VALIDATION_SOURCE_PASSWORD`), and
        `env | grep <pattern>` prints the value of every matching variable. List
        names only with `bash -c 'compgen -e'`, print a named non-secret
        variable with `echo "$JAVA_HOME"`, and check a secret with
        `[ -n "$VAR" ]`.
    -   **Pre-check `.env.local` before reading**: `.env.local` holds only
        non-secret personal overrides; before reading or editing an existing
        `.env.local`, run (prints line numbers only):

        ```bash
        grep -niE '^(export[[:space:]]+)?[A-Za-z0-9_]*(token|secret|password|pwd)[A-Za-z0-9_]*=|(dapi|dose)[0-9a-f]{16,}' .env.local | cut -d: -f1
        ```

        Do not open the file if any line number is returned.
    -   **Inspect Databricks profiles safely**: Check Databricks profiles and
        hosts only via `databricks auth profiles -o json` and
        `databricks auth describe --profile <name>` (never `--sensitive`,
        `databricks auth env`, or `databricks auth token`).
    -   **Redact diagnostics**: When quoting command output or writing
        diagnostics or handover notes, replace any value after a
        `client_secret`, `token`, or `password` key with `[REDACTED]` (this
        never makes it safe to run a command that prints secrets).
    -   **Rotate leaked secrets**: If a secret appears in output anyway, do not
        repeat it; tell the user to rotate it in Databricks or their identity
        provider (such as Microsoft Entra ID for `azure_client_secret`).
6.  **Pin Migration Artifact Locations and Names**: Follow
    `references/artifact_layout.md`. Every unit of migration is a pipeline with
    exactly one plan (`migration/docs/<scope>/<slug>.plan.md`) and one report
    (`migration/docs/<scope>/<slug>.report.md`); reuse the slug of an existing
    plan for the same root source artifacts. Write generated Cloud Composer
    Airflow DAGs to `gcp/composer/dags/<dag_id>.py` and intermediate files (such
    as DAG skeletons) only under `.tmp/<scope>/<slug>/`.
7.  **Fail Fast and Escalate on Tool or Environment Failures**: When a required
    migration CLI or deterministic tool cannot be installed, authenticated, or
    started, or fails with an unrecoverable runtime or service error, stop and
    report the error to the user so they can fix the environment instead of
    working around it (outside an explicitly documented fallback), writing a
    custom replacement script, or authoring its outputs by hand. Returning a
    clear error and escalating is always better than improvising a workaround
    that silently diverges from product rules. Recoverable input or config
    errors returned by a running tool (not safety or environment-guard refusals)
    are handled in the Output Validation Loop below.

## Operational Rules

Read `references/warning_propagation.md` once per context (again after
compaction or in a subagent; satisfies sibling skills): always before cold-start
Phase 2 preflight and in Phases 3–4, else only when a CLI prints `stderr`
warnings (`Warning:`, `WARNING:`, `WARN`, absl `W` lines, `N warning(s):`; even
on exit `0`) or `-- MANUAL REVIEW`, skipped objects, unsupported constructs,
auto-mitigated adaptations, or non-empty `--data.warnings` apply.

## Input Verification

Verify preconditions in order:

1.  **Step 0 — Scope & Target Code-Model Clarification Gate**:
    -   **Phases 0–1 only**: Stop after the last requested setup/verification
        (Phase 0) or discovery, dump, or `tablemap` step (Phase 1).
    -   **Phases 2–4 (Migration)**: Confirm which table(s), relation(s), or
        pipeline(s) are in scope—never assume full-account migration. When
        Databricks code (notebooks, Python scripts, or PySpark/ELT pipelines) is
        in scope without a target code model—unless it is an explicit Cloud
        Composer job migration (`databricks-migration`'s `jobs_migration.md`) or
        updates/resumes a `migration/docs/<scope>/<slug>.plan.md` whose
        `**Target code model**:` names one model (for legacy plans lacking that
        line, check `references/migration_process.md` §1; you may read that
        plan, or `source/environments.yaml` if unnamed)—**ask immediately and
        STOP** before loading sibling skills or other files: BigQuery SQL +
        `dbt-bigquery` (`gcp-am-transpile-dbx-to-bq`) vs. Dataproc Serverless
        PySpark (`gcp-am-migrate-dbx-notebooks`).
2.  **Verify Project Root Directories**: Check `source/`, `gcp/`, `migration/`,
    and `action_ledger/`. Confirm before scaffolding a new project, and ensure
    `.gitignore` contains `.env.local` in git repos.
3.  **Load Complementary Skills On Demand**: Follow Ground Rule 1.

## Plan-Validate-Execute Lifecycle Phases

Copy this checklist to track progress across the requested phase(s):

```markdown
- [ ] Phase 0: Configure & validate `source/environments.yaml` and `gcp/environments.yaml` (`references/environments.md`)
- [ ] Phase 1: Ingest admin-run dump (`reference: true`) or run `dbx-dump` (dev only), refresh local lineage, and build `mappings/` (`references/databricks_discovery.md`)
- [ ] Phase 2: Trace backward lineage, draft `migration/docs/<scope>/<slug>.plan.md` (including `## Warnings`), highlight `### ⚠️ Warnings` in conversation, and STOP for Staged User Approval (`references/migration_process.md`)
- [ ] Phase 3: Execute approved plan source-to-target, update `migration/relations-status.json`, and log to `gcp-am-action-ledger`
- [ ] Phase 4: Seed test data, run `gcp-bqms-validation`, and generate `migration/docs/<scope>/<slug>.report.md` (`references/validation.md`)
```

### Phase 0: Project & Environment Setup

Read `references/environments.md` and `assets/example-environments.yaml` to
configure or verify source and target environments:

1.  **Source Environments (`source/environments.yaml`)**: Ensure at least one
    writable development environment (`development: true`; when it includes a
    Databricks system, set a `validationCatalogSuffix` such as `_test` on that
    entry) and one read-only reference environment (`reference: true`). At most
    one environment may set `reference: true`, and every source environment
    needs a non-empty `systems` list of `{technology, accountId}` entries
    (`technology` is `databricks` or `snowflake`; quote `accountId`).
2.  **Destination Environments (`gcp/environments.yaml`)**: Ensure at least one
    writable development environment (`development: true`) and link validation
    pairs using matching `dataset` strings across `source/environments.yaml` and
    `gcp/environments.yaml`. An optional `bqms` block (`project`, `location`,
    `gcsBasePath`) may be set on one development environment.
3.  **Personal Values (`.env.local`)**: Put user-specific non-secret values
    (such as a personal `validationCatalogSuffix`, development account
    ID/profile, or `bqms` settings) in `.env.local` and reference them from
    `environments.yaml` via `${NAME}` or `${NAME:-default}` instead of
    hardcoding them. Never store secrets in `.env.local`, run the Ground Rule 5
    line-numbers-only pre-check before reading an existing `.env.local`, and
    ensure `.env.local` (and `.tmp/`) are listed in the project's `.gitignore`.
4.  **BigQuery Dataset Location Alignment**: Create target BigQuery datasets
    with `bq mk` only in the development environment (ground rule 4); for the
    other environments, record each dataset's location in the handover. Before
    creating a dataset, query the existing dataset location (`bq show
    --format=prettyjson "${PROJECT_ID}:${EXISTING_DATASET}" | jq -r
    '.location'`) and pass `--location="${LOCATION}"`.
5.  **GCP Infrastructure**: Document environment details in
    `gcp/[Environment-Name]/instructions.md` and delegate Terraform provisioning
    to `gcp-da-infrastructure`.

### Phase 1: Source Discovery & Asset Dump

For Databricks systems (`when systems[] includes databricks`), read
`references/databricks_discovery.md` and
`references/databricks_account_schema.md`:

1.  **Select Discovery Track**: For every environment except the development one
    (`development: true`, not `reference: true`), use **Track A**—never run
    `dbx-dump` or `gcp-dama-fetch-table-tags` against it; emit admin commands,
    **STOP until the user confirms the reviewed dump is on disk**, then validate
    `databricks-account.json` and check leftovers. Otherwise use **Track B**:
    build `databricks-account.json` via the workspace-only path, validate it and
    `dbx-dump init ... --check`, **confirm scope**, and run `dbx-dump dump`.
2.  **Build or Refresh Lineage (Offline)**: When the dump has `code/`, run
    `gcp-dama-code-lineage run --account-file` (Step 8) after the initial dump
    and every refresh; use `--resume` only to finish an interrupted run on an
    unchanged dump.
3.  **Compile Databricks Table Mappings**: Scaffold or update
    `migration/table-mappings/databricks/tables.config.yaml`, compile
    `mappings/databricks/[Namespace]/` from the `reference: true` dump (Step 6)
    via `gcp-am-map-tables` (`gcp-dama-tablemap build --technology databricks`),
    and log to `gcp-am-action-ledger` (re-run after metadata refreshes).
4.  **Compile Snowflake Table Mappings (When `systems[]` Includes
    `snowflake`)**:
    1.  Verify that `source/environments.yaml` lists the Snowflake system
        (`technology: snowflake`, `accountId: "<org>-<account>"`) and, when
        running BQMS metadata translation (`--dump` without `--bqms-output`),
        that `gcp/environments.yaml` configures `bqms` on the development
        environment (see Phase 0 and `references/environments.md`).
    2.  Place BQMS `object_rewriter` config files in
        `migration/table-mappings/snowflake/` and run
        `gcp-dama-tablemap build --technology snowflake`, either with
        `--bqms-output <dir_or_gs_uri>` (when mappings were produced externally)
        or with `--dump <zip_or_dir_or_gs_uri>` (see `gcp-am-map-tables`), and
        log the action to `gcp-am-action-ledger`. Keeping an extracted dump in
        `source/[Environment-Name]/snowflake/[Account-ID]/metadata/` (via
        `gcp-dama-tablemap import-snowflake <dumper.zip> --env
        [Environment-Name]`) is optional; downstream skills read only
        `mappings/`.

### Phase 2: Lineage Graph & Migration Planning (Staged Approval Gate)

Read `references/migration_process.md` (§2) and, unless Resume applies,
`references/artifact_layout.md` (plus `assets/migration-plan-example.md` unless
Warm-Resume or Resume applies):

-   **Phase 2 Planning Boundary**: Load only `databricks-migration` (Databricks
    lineage; skip for Snowflake-only or warm-resume reusing lineage),
    `gcp-am-map-tables` (on demand for `gcp-dama-tablemap`), and
    `gcp-am-action-ledger` (non-empty history or logging). Defer Phase 3/4
    skills and `references/validation.md` until approval; skip Phase 0/1
    references once Phase 1 outputs are complete (§2).
-   **Warm-Resume Fast Path**: For a targeted edit to an existing
    `migration/docs/<scope>/<slug>.plan.md` (e.g., marking a relation
    `REPLICATED`), follow §2 Warm-Resume (precheck, fallbacks, logging,
    `## Warnings` sync), render `### ⚠️ Warnings`, and **STOP for approval**.
-   **Resume**: To continue an already-approved plan (unchanged since; ask if
    unsure), skip Phase 2 and resume Phase 3 at the first unchecked `[ ]` step
    (§4, checking `migration/relations-status.json`); any Warm-Resume edit or
    conflicting status change needs approval again.

**Cold-Start Planning Overview** (canonical 7 steps in
`references/migration_process.md` §2 when Warm-Resume does not apply):

-   **Recall History & Trace Lineage (§2 Steps 1–2)**: Query
    `gcp-am-action-ledger` (`get_history`) only for artifacts with
    `action_ledger/` entries; for Databricks, run
    `gcp-dama-get-unity-table-lineage` and check `jobs_lineage.json`. If a
    table- or job-first request reveals Databricks code without a target code
    model (§1), stop and ask first.
-   **Bounded Warnings Preflight (§2 Step 5)**: Read
    `references/warning_propagation.md` (once per context), collect CLI `stderr`
    warnings (even on exit `0`) and `mappings/` warnings, fast-scan in-scope
    metadata/code against its criteria (§2), and classify and log findings under
    `--data.warnings`.
-   **Order, Draft Plan & Highlight Warnings (§2 Steps 3–4, 6–7; STOP for
    Approval)**: Order steps upstream-to-target, reuse any existing slug
    (`references/artifact_layout.md`), write
    `migration/docs/<scope>/<slug>.plan.md` following
    `assets/migration-plan-example.md` (render mandatory `## Warnings` after
    `## Summary` 1:1 from logged `--data.warnings`), log the plan path
    (`migration_plan`) on root source artifacts (compiled mapping path for
    tables) even with no warnings, **prominently highlight `### ⚠️ Warnings` in
    chat** (or confirm none), and **STOP for explicit user approval** before
    running compute jobs or DAGs or applying schema mutations.

### Phase 3: DAG Execution & Status Tracking

Read `references/migration_process.md` and
`assets/example-relations-status.json`:

1.  Execute the approved plan node by node from upstream sources to target in
    the development environment, delegating notebook, Python, SQL, and job
    translation to the atomic `gcp-am-*` skills (routing Databricks ELT
    pipelines targeting BigQuery + dbt to `gcp-am-transpile-dbx-to-bq`, and
    Dataproc PySpark notebook/script migrations to
    `gcp-am-migrate-dbx-notebooks`, `gcp-am-migrate-dbx-jupyter-notebook`, or
    `gcp-am-migrate-dbx-python-file`; saving translated workspace code under
    `gcp/code/<workspace>/`, intermediate DAG skeletons under
    `.tmp/<scope>/<slug>/`, and generated Cloud Composer Airflow DAGs at
    `gcp/composer/dags/<dag_id>.py`).
2.  After validating each relation, update `migration/relations-status.json`
    (`NOT_STARTED`, `MIGRATED`, or `REPLICATED`) and log the state change to
    `gcp-am-action-ledger` (`--command="log_action"`, `--category="metadata"`,
    `--artifact="mappings/databricks/[Namespace]/[catalog]/[schema]/[table].yaml"`:
    the relation's compiled table mapping file, as printed in the `path` field
    of `gcp-dama-tablemap find [Table-Name] --technology databricks`).

### Phase 4: Multi-Level Validation & Reporting

Read `references/validation.md`:

1.  Seed deterministic synthetic test data into source and GCP development
    environments using `gcp-am-prepare-test-data`.
2.  Verify `validation-config.yaml` satisfies the preflight rules in
    `references/validation.md` (required per-connection default scope fields,
    `googleCloudStorage.gcsPath`, `;EnableArrow=0` on Databricks `httpPath`,
    `results.location` for target datasets outside `US`, and no Databricks token
    in the file: env var or `passwordSecret:`), then run `gcp-bqms-validation`
    to verify input and output table equivalence.
3.  Generate the mandatory `migration/docs/<scope>/<slug>.report.md` artifact
    (one report per pipeline, with a section per job for multi-job pipelines,
    carrying forward still-relevant items from the previous report) as specified
    in `references/migration_process.md` and `references/artifact_layout.md`.

## Output Validation Loop

Do not report any phase or migration task as complete without deterministic tool
attestation. Run a bounded `validate -> fix -> retry` loop (up to 3 iterations):

1.  **Metadata Schema Validation**: After any edit to
    `source/environments.yaml`, `gcp/environments.yaml`,
    `databricks-account.json`, or `migration/workspaces-migration.json`, run the
    validator CLI and fix any schema errors before proceeding (for
    `migration/workspaces-migration.json`, run `gcp-dama-validate-metadata` as
    below with `--type workspaces-migration.json`):

    ```bash
    gcp-dama-validate-gcp-metadata --type environments.yaml --file <path-to-environments.yaml>
    ```

    ```bash
    gcp-dama-validate-metadata --type databricks-account.json --file <path-to-databricks-account.json>
    ```

    If `gcp-dama-*` or `dbx-dump` returns `command not found`, follow the
    `## Tool Bootstrap` instructions in `gcp-da-migration-doctor` to install the
    migration CLIs (or run `gcp-da-migration-doctor` to diagnose missing
    prerequisites).

2.  **Discovery & Mapping Verification**: On Track A, confirm
    `databricks-account.json` passes `gcp-dama-validate-metadata` and expected
    dump files exist without running `dbx-dump`; on Track B, confirm
    `dbx-dump init ... --check` exits `0`. Confirm
    `gcp-dama-code-lineage run --account-file` refreshes `lineage/` when `code/`
    was dumped, and `gcp-dama-tablemap build` populates `mappings/databricks/`
    from the reference dump (and `mappings/snowflake/` when configured).

3.  **Data Equivalence & Ledger Attestation**: Never mark a relation `MIGRATED`
    in `migration/relations-status.json` or report a pipeline migration complete
    until `gcp-bqms-validation` attests 0 mismatched rows/columns and the action
    is recorded in `gcp-am-action-ledger`. If validation still fails after 3
    fix-and-retry attempts, stop and report the remaining failures to the user.

## Gotchas

-   **Unfiltered `gcloud projects list` stalls for 5–10 minutes**: In enterprise
    GCP organizations, running `gcloud projects list` without `--filter`
    downloads hundreds of thousands of project records. Always resolve project
    IDs from configuration files that define them (such as
    `gcp/environments.yaml` or
    `migration/table-mappings/<technology>/[<namespace>/]*.config.yaml`) or
    `gcloud config get-value project`, or pass an explicit filter
    (`gcloud projects describe <PROJECT_ID>` or
    `gcloud projects list --filter="projectId:<PREFIX>*"`).
-   **Omitting `--location` in `bq mk` defaults to multi-region `US`**: Creating
    BigQuery datasets without `--location` defaults to `US`, causing regional
    Dataproc Spark jobs and BigQuery queries (such as `us-central1`) to fail
    with cross-region errors. Always inspect existing dataset locations via
    `bq show --format=prettyjson` and pass `--location` to `bq mk` when you
    create datasets in the development environment.
-   **Missing `--non_interactive` or `--log_dir` on `dbx-dump`**: Running
    `dbx-dump` without `--non_interactive` and `--log_dir=/tmp/dbx-dumper-logs`
    can stop responding while waiting for terminal input or pollute the
    migration project directory with log files.
-   **Workspace profiles carrying `account_id` vs. Account Console profiles**:
    Workspace profiles from
    `databricks auth login --host https://<workspace-host>` cannot call
    `https://accounts.*`; use Track B's workspace-only path in
    `references/databricks_discovery.md`.
-   **Stale lineage after refreshed dumps**: Preserve mtimes and exclude
    `lineage/` when syncing updates (Step 1A.3), then re-run
    `gcp-dama-code-lineage run --account-file` without `--resume` (which skips
    S0 yet stamps `.dump_digest`) and `gcp-dama-tablemap build`.
-   **Crawling `/` with `dbx-dump dump --code`**: Dumping workspace code from
    `/` without `--base_path` exports personal `/Users` scratchpads and
    `/Trash`. Scope code dumps with `--base_path=<Workspace-Path>`,
    `--workspace`, and `--region`.
-   **Missing connection scope, `gcsPath`, or `;EnableArrow=0` in
    `validation-config.yaml`**: Omitting default scope fields on any connection
    (`catalog` + `schema` on `databricks`, `database` + `schema` on `snowflake`,
    `projectId` + `dataset` on `bigquery`) aborts startup with
    `IllegalArgumentException`; omitting `googleCloudStorage.gcsPath` triggers a
    `NullPointerException` in stream-mode validation; and omitting
    `;EnableArrow=0` on Databricks `httpPath` under Java 17/21 causes JVM Arrow
    memory allocation errors.
-   **Reading or filtering `~/.databrickscfg` leaks service principal secrets**:
    `grep -v token ~/.databrickscfg` still prints `client_secret`
    (`azure_client_secret`) and `password` lines; follow Ground Rule 5
    (`databricks auth profiles -o json` and
    `databricks auth describe --profile <name>`).
-   **Inline credentials in `validation-config*.yaml`**: A `token`,
    `client_secret`, or `password` written into a validation config ends up in
    Git and in the agent transcript. Leave out `password:`, `client_secret:`,
    and `token:` keys and use `BQMS_VALIDATION_<CONNECTION>_PASSWORD` or
    `passwordSecret:` instead. If the line-numbers-only credential check in
    `gcp-bqms-validation` (Credentials) reports a line, don't open or read the
    file; ask the user to remove the line and, if it was a real secret, rotate
    it.
-   **Never execute test runs in production**: Running smoke tests or seeding
    synthetic data in production risks corrupting live tables. Run validation
    workflows only in the development environment (Ground Rule 4) and emit
    deployable configuration files for every other environment.
-   **Unquoted numeric `accountId` or committed `.env.local`**: YAML parses an
    unquoted numeric Databricks account ID as an integer, which the validator
    rejects; always quote `accountId`. Never commit `.env.local`, which holds
    personal variable values referenced from `environments.yaml`.
-   **Scattering migration plans, reports, Airflow DAGs, or intermediate files
    across ad-hoc paths**: Writing plans to the project root, `migration/`, or
    `migration/plans/`, splitting plans into separate
    high-level/implementation/testing files, inventing new names on each run,
    saving Airflow DAGs under `gcp/code/<workspace>/dags/`, or leaving DAG
    skeletons next to plans or code breaks documentation and CI lookup. Follow
    `references/artifact_layout.md`: reuse the existing slug, write
    `migration/docs/<scope>/<slug>.plan.md` and
    `migration/docs/<scope>/<slug>.report.md`, Cloud Composer Airflow DAGs at
    `gcp/composer/dags/<dag_id>.py`, and intermediate files under
    `.tmp/<scope>/<slug>/`.
