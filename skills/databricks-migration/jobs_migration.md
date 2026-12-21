# Databricks Jobs Migration to GCP (JSON / Composer)

Use this skill when you need to migrate a Databricks job to GCP. The migration
process involves identifying job dependencies, validating GCP infrastructure,
ensuring proper security/IAM setup, generating a structured JSON representation
of the migrated job (which maps to Dataproc Serverless and Cloud Composer), and
verifying data equality using BQMS validation.

## Step-by-Step Migration Workflow

### 0. Prerequisites & Setup

Before starting a job migration, ensure that the `gcp-da-migration` and
`gcp-da-infrastructure` skills have been fully executed. The following state is
expected:

1.  **Project Structure**: Environment directories (e.g., `dev`/test,
    `reference`/prod) exist, each with a valid `databricks-account.json`.
2.  **Infrastructure**: Terraform infrastructure has been generated and applied.
3.  **Source System Dumps**: All table schemas, notebooks, and job JSON
    configurations have been dumped locally into their respective environment
    folders.
4.  **Validation Config**: The validation configuration (which maps GCP projects
    and dictates testing data rules) has already been created.

### 1. Job Discovery & Dependency Resolution

Before translating any code, you must identify all dependencies of the
Databricks job, including both code and data (tables).

1.  Read the environment configuration from the `databricks-account.json`
    located inside the specific environment directory being migrated (e.g., your
    reference environment).

2.  **Live Dependency Resolution (Optional, Development Profiles Only)**: When a
    live Databricks CLI profile for the development environment
    (`gcp-da-migration/references/environments.md` §2) is available for a job
    the user explicitly asked to plan or migrate (or a new job added to an
    existing plan), run the dependency resolution CLI to find recursive `%run`
    notebooks, Python files, and local packages used by the job. For every other
    environment, offline/dump-only Phase 2 planning, and related jobs discovered
    via `jobs_lineage.json`, skip this live workspace call and rely on dumped
    `jobs/[job-id].json` task paths, local dumped `code/`, and Step 1.3
    (`gcp-dama-get-job-table-lineage`) below:

    ```bash
    gcp-dama-resolve-job-dependencies \
        --account_file <Path-To-databricks-account.json> \
        --profile <profile-name> \
        <job-id>
    ```

3.  Run the table lineage CLI to find all tables and storage paths used by the
    job. It reads the local lineage graph (see the "Unity Catalog table lineage
    discovery tool" section of `SKILL.md`), not the Databricks API:

    ```bash
    gcp-dama-get-job-table-lineage \
        --account-file <Path-To-databricks-account.json> \
        --workspace-name <workspace-name> \
        --job-id <job-id>
    ```

4.  The scripts will output a list of resolved workspace paths and required
    tables. All these files and tables must be handled in the following steps.

### 2. Migration Planning

After identifying dependencies and before touching code or infrastructure, you
MUST create (or, on a later run, update) a single unified migration plan file at
`migration/docs/<scope>/<slug>.plan.md` following
`../gcp-da-migration/assets/migration-plan-example.md`, where `<scope>` and
`<slug>` are determined per `../gcp-da-migration/references/artifact_layout.md`.
Before deriving a new slug from the job name, reuse the slug of an existing plan
for the same job (matching its `**Source artifacts**:` line or the Action Ledger
`migration_plan` entry of the job definition); when the job is part of a
pipeline migration, update that pipeline's plan. Start the plan with a
`**Source artifacts**:` line listing the job definition path. Do **not** split
the plan into separate high-level, implementation, and testing files, and do
**not** write plans anywhere else.

Include the following sections in the unified plan file:

1.  **Summary & Warnings (`## Summary` and `## Warnings`)**: Detail the overall
    approach, dependencies, execution order, and next steps for the job,
    followed immediately by a mandatory **`## Warnings`** section rendered
    directly from the logged `--data.warnings` entries per
    `../gcp-da-migration/references/warning_propagation.md` (or explicitly
    confirming none were found).
2.  **Implementation Details (`## Artifacts`)**: Specify which code files will
    be translated under `gcp/code/<workspace>/`, how they will be modified
    (e.g., path translations, replacing `dbutils` with `gcp_spark_utils`), which
    table DDLs will be written under `gcp/ddl/<dataset>/<table>.sql`, and what
    features/operators will be generated in the Cloud Composer Airflow DAG at
    `gcp/composer/dags/<dag_id>.py`.
3.  **Testing & Validation Strategy (`## Validation plan`)**: Define the test
    strategy (smoke-testing the DAG, running `gcp-bqms-validation`) and describe
    how synthetic test data will be generated using the `python_datagen` engine
    (via the `gcp-am-prepare-test-data` skill), specifying target schemas,
    tables, foreign key relationships, and row counts. Do NOT plan to use
    pre-existing static tables.
4.  **Checkable Execution Steps (`## Execution steps`)**: Include a checkable
    task list using Markdown checkboxes: `[ ]` (not done) and `[x]` (done).
5.  **User Approval**: After generating or updating
    `migration/docs/<scope>/<slug>.plan.md`, you MUST STOP and explicitly ask
    the user for acceptance. Allow the user to make changes to the produced
    plan. In your chat message requesting approval, you MUST **prominently
    highlight a `### ⚠️ Warnings (Unsupported Features & Limitations)` section**
    rendered directly from the same logged `--data.warnings` entries per
    `../gcp-da-migration/references/warning_propagation.md`, and explicitly
    state that you will generate synthetic test data using `python_datagen`
    (`gcp-am-prepare-test-data`) instead of using pre-populated/sample database
    tables.
6.  **Plan Execution**: Once approved, follow the plan strictly during the
    migration. After completing each step of the plan, update the unified plan
    file (`migration/docs/<scope>/<slug>.plan.md`) to mark the corresponding
    item as done (`[x]`). If the migration is stopped and restarted, always
    resume from the first unmarked `[ ]` item in the plan.

### 3. Table Schema Migration & Data Provisioning

We do **not** migrate raw production data directly.

1.  **Resolve Target Table Mappings (`gcp-am-map-tables`)**:

    *   Load and follow the table mapping skill (`gcp-am-map-tables`) to resolve
        table mappings for every input (Bronze) and output (Silver/Gold) table
        discovered in Step 1.
    *   Write one DDL file per table to `gcp/ddl/<dataset>/<table>.sql` with
        `CREATE TABLE IF NOT EXISTS`, the mapped column definitions
        (`columns[].targetName`, `columns[].targetType`, `notNull`), and the
        `PARTITION BY` and `CLUSTER BY` clauses derived from
        `targetPartitioningColumns` and `targetClusteringColumns` per
        `../gcp-da-migration/references/migration_process.md` §4 (so `gcp/ddl/`
        and Spark BigQuery connector writes in Step 3 of
        `gcp-am-translate-python-code-unit-dbx` share identical partitioning,
        range bounds or clustering fallback, and clustering order). Qualify the
        table as `<dataset>.<table>` only, without a project, so that the same
        file works in every environment.
    *   Apply that file in the development environment with `apply-ddl`, run
        from the migration project root:

        ```bash
        gcp-dama-tablemap apply-ddl --ddl-file gcp/ddl/<dataset>/<table>.sql
        ```

        Never run these files with `bq query` or another tool. Follow **Applying
        DDL files** in `../gcp-da-migration/references/migration_process.md` §4
        for what `apply-ddl` accepts, how to handle its errors, and how to drop
        and re-create a development table when its schema changes. If you drop a
        seeded Bronze table, seed it again (item 2) before baseline validation
        (item 3).

        The other environments get these DDL files through CI/CD (item 4 and
        `gcp-da-migration/references/environments.md` §2). The mapped
        `targetName` carries the reference project, because the mappings are
        compiled from the reference environment, so use only its dataset and
        table parts. Later development runs and checks do the same: the table
        mappings in Step 6, the DAG run in Step 8.B.4, the validation config in
        Step 9.B.2 and `bq show` in Step 9.B.5 use the development project in
        place of the `targetName` project.
2.  **Test Environments Provisioning (Synthetic Seeding)**:

    *   Do not use pre-existing database tables or standard sample datasets
        (such as `samples.tpch.*`) directly, as they cause inconsistent or
        non-reproducible validation results.
    *   Generate synthetic test data by loading and following the test data
        preparation skill (`gcp-am-prepare-test-data`):
        *   Identify the root Bronze tables (input tables).
        *   Draft `datagen.yaml` specifying the full column schemas from source
            DDLs / `gcp-dama-tablemap get` payloads and reasonable row counts
            (e.g., 200 customers, 1000 orders).
        *   Generate the synthetic datasets and load them into the Databricks
            and BigQuery development environments (`development: true`) as the
            skill describes: first with `--dry-run`, then show the user the
            printed targets and stop for their explicit approval, then load with
            `--yes`.
3.  **Baseline Validation**: After seeding the synthetic datasets, run BQMS
    validation to verify that the raw Bronze tables are identical in both
    Databricks and GCP test environments. Load the BQMS validation skill
    (`gcp-bqms-validation`), configure `validation-config-bronze.yaml` for the
    Bronze tables following the `tablemap`-to-validation mapping rules in Step
    9.B.2 below, and execute it to verify the baseline data (Test Databricks vs.
    GCP).
4.  **Non-Development Environments (QA, Staging, Reference, Production)**: Never
    create, alter, or drop tables there, and never connect to them: they get no
    live agent access and change only through the customer's CI/CD
    (`gcp-da-migration/references/environments.md` §2). Instead:

    *   Hand over the item 1 DDL files under `gcp/ddl/` for every migrated
        table, without checking which tables already exist there. CI/CD applies
        them idempotently, with each environment's project chosen at apply time.
    *   List the target datasets with their location, as part of the CI/CD files
        or as a dependency on Terraform, so that datasets that do not exist yet
        are created first.

### 4. Compute, Network, and IAM Verification

Since the infrastructure and IAM roles are managed and provisioned via Terraform
during the `gcp-da-infrastructure` setup phase, manual discovery or creation is
prohibited.

Instead, you MUST **verify** the target infrastructure against the Terraform
configuration:

1.  **Verify Network Details**: Ensure the network configuration in the job
    matches the subnets and VPCs defined in the generated Terraform outputs for
    the target environment.
2.  **Verify Service Accounts**: Locate the Service Accounts created by
    Terraform. Confirm that:
    *   The job Service Account possesses `roles/dataproc.worker`,
        `roles/bigquery.dataEditor`, `roles/bigquery.jobUser`, and
        `roles/storage.objectAdmin` on the temporary bucket.
    *   The necessary impersonation rules (`roles/iam.serviceAccountUser`) exist
        between the Cloud Composer worker and the job Service Account.

### 6. Code Translation & SQL Sanitization

When translating Spark/SQL code within the job:

1.  **Manual Notebook Translation**: Translating notebooks and changing table
    names automatically can be highly complicated. You MUST ask the user to
    manually translate the notebooks, providing them with the table mappings you
    gathered. For development runs, the mappings use the development project in
    place of the `targetName` project (Step 3, item 1).

2.  **BigQuery Writing**: Prefer using the explicit BigQuery connector
    `.write.format("bigquery")` with an unquoted `<project>.<dataset>.<table>`
    (never wrapped in backticks) and `temporaryGcsBucket` instead of
    `saveAsTable`, and derive `writeMethod`, `partitionField`, `partitionType`
    (or `partitionRange*`), and `clusteredFields` from the target table's
    `gcp-dama-tablemap get` payload consistently with
    `gcp/ddl/<dataset>/<table>.sql` (see Step 3 of
    `gcp-am-translate-python-code-unit-dbx`), because BigQuery load jobs reject
    writes whose partitioning or clustering options do not match the target
    table.

3.  **SQL Sanitization**: GCP project IDs often contain dashes. Spark SQL
    requires these to be escaped in raw SQL strings, whereas the BigQuery
    connector API rejects backticks:

    *   **MANDATORY**: ALWAYS wrap project-qualified table names in backticks
        (e.g., `` `project-id`.dataset.table``) in raw Spark SQL queries (such
        as `spark.sql("SELECT ...")`), and NEVER use backticks in
        `.option("table", ...)` or `.save(...)` on the Spark BigQuery connector
        (which raises `Invalid resource name`).

4.  **Avoid Manual JARs**: For Dataproc Serverless (Runtime 2.x+), do NOT
    manually include `spark-bigquery` JARs. Rely on the cluster's default
    version.

### 7. Packaging Dependencies

If the job depends on local Python packages (folders with `__init__.py`):

1.  **Zip the package**: The zip archive MUST contain the package folder itself
    at the root, NOT just its contents.
    *   **Correct**: `zip -r my_package.zip my_package/`
    *   **Incorrect**: `cd my_package && zip -r ../my_package.zip .`
2.  Upload the `.zip` to a GCS bucket.
3.  Reference the GCS URI in the `python_file_uris` of the job configuration.

### 8. Translate Job Structure & Generate Airflow DAG

We utilize a hybrid translation workflow to migrate Databricks Lakeflow
Orchestration jobs to Cloud Composer Airflow DAGs.

#### Step A: Generate DAG Skeleton JSON (Deterministic)

Run the deterministic `gcp-dama-generate-dag-skeleton` CLI tool to parse the raw
Databricks job JSON, validate dependencies, detect circular loops, and output a
clean topological skeleton. The skeleton is an intermediate, regenerable file:
write it only to the git-ignored `.tmp/<scope>/<slug>/` directory (see
`../gcp-da-migration/references/artifact_layout.md`), never next to plans or
code:

```bash
mkdir -p .tmp/<scope>/<slug>
gcp-dama-generate-dag-skeleton <PATH_TO_DATABRICKS_JOB_JSON> \
    --output-file .tmp/<scope>/<slug>/dag_skeleton_<job_id>.json
```

This tool guarantees correct, topologically sorted bitshifts (`>>`) and fully
sanitized task/DAG identifiers conforming to Airflow standards. Pass the dumped
`jobs/[job-id].json` path. Given a numeric job ID and `--profile` for a job that
is not in the local dump, the tool fetches it from the live Jobs API, so pass
`--profile` only for the development workspace
(`gcp-da-migration/references/environments.md` §2).

#### Step B: Cognitive Translation (AI Skill)

Load the specialized cognitive Databricks jobs translation skill
(`gcp-am-translate-dbx-jobs`) to complete the translation, passing the skeleton
path from Step A as `SKELETON_JSON_PATH` and the same
`<PATH_TO_DATABRICKS_JOB_JSON>` (project-relative) as `JOB_DEFINITION_PATH`:

1.  **Load Skeleton**: Parse the generated skeleton JSON
    (`.tmp/<scope>/<slug>/dag_skeleton_<job_id>.json`) from Step A, regenerating
    it if it was deleted.
2.  **Analyze Task Code & Select Strategy**: Inspect the actual Python code or
    notebook files for each task (saving translated task code under
    `gcp/code/<workspace>/`) to determine the optimal Airflow Operator
    (`DataprocCreateBatchOperator` for Spark, `BigQueryInsertJobOperator` for
    pure SQL, `PythonOperator` / `@task` for general tasks, or `@task.branch`
    for `condition_task`). Determine task state-passing strategy (Strategy A
    native XCom for worker tasks vs. Strategy B `gcp_spark_utils` emulation +
    sync task for remote compute).
3.  **Assemble DAG (`gcp/composer/dags/<dag_id>.py`)**: Instantiate the
    operators, define per-environment constants defaulting to the
    `development: true` environment (including `validationCatalogSuffix` catalog
    defaults and the handover substitution table per
    `gcp-am-translate-dbx-jobs`), set `default_args={"retries": 0}`, add
    taskValues sync/cleanup tasks if required, append the topological bitshift
    statements (`>>`) at the bottom, and write the generated Airflow DAG file to
    `gcp/composer/dags/<dag_id>.py` (never under `gcp/code/<workspace>/dags/`).
4.  **Deploy & Iterate**: Upload the translated Airflow DAG
    (`gcp/composer/dags/<dag_id>.py`) and translated notebooks/scripts
    (`gcp/code/<workspace>/...`) to the GCP development environment
    (`development: true`, not `reference: true`) following `gcp-da-composer`
    (wait for GCS sync, run `dags reserialize` after DAG edits, and verify
    `dags list-import-errors`). Keep the DAG paused and execute it via
    `dags test` until it passes without triggering catch-up scheduled runs (if a
    `dags test` run times out or is interrupted, cancel any still-running
    Dataproc Serverless batch from that aborted run before retrying). If there
    is an execution error, debug, fix, and iterate.

### 9. Monitoring & Verifying Execution

#### Step A: Monitor Execution

When verifying the execution of the migrated Airflow DAG and Dataproc Serverless
batches:

*   **Airflow DAG Import Errors**: Check if the DAG is loaded successfully in
    Composer without syntax/import errors:

    ```bash
    gcloud composer environments run <ENVIRONMENT_NAME> \
      --project <PROJECT_ID> \
      --location <LOCATION> \
      dags list-import-errors
    ```

    *Note: If errors are found, the output lists the file path and python
    traceback. If clear, it outputs "No data found".*

*   **Airflow One-Off Test Execution and Task States**: Follow the
    `Deploying, Updating, and Testing DAGs` section in `gcp-da-composer` to keep
    the migrated DAG paused and execute a synchronous one-off run via
    `dags test`. To inspect individual task states for a recorded DAG run when
    needed:

    ```bash
    gcloud composer environments run <ENVIRONMENT_NAME> \
      --project <PROJECT_ID> \
      --location <LOCATION> \
      tasks states-for-dag-run -- <DAG_ID> <DAG_RUN_ID>
    ```

*   **Airflow Task Logs (Cloud Composer 3)**:

    *   `dags test` streams task execution logs directly to stdout (including on
        Cloud Composer 3).
    *   When tasks are executed on distributed workers via `dags trigger`
        instead of `dags test`, task execution logs are streamed to Cloud
        Logging (`airflow tasks logs` is **not supported** on Cloud Composer 3).
        To view `airflow-worker` execution logs for a triggered run:

        ```bash
        gcloud logging read "resource.type=cloud_composer_environment AND logName=\"projects/<PROJECT_ID>/logs/airflow-worker\" AND jsonPayload.dag_id=\"<DAG_ID>\"" \
          --project <PROJECT_ID> \
          --limit=50
        ```

*   **Dataproc Serverless Batches**:

    *   **DO NOT** attempt to use ID-level filters (e.g.,
        `--filter="batchId:..."` or `--filter="id:..."`) with `gcloud dataproc
        batches list`, as these filter keys are unsupported by the Dataproc API
        and will result in `INVALID_ARGUMENT` errors.
    *   **Best Practice**: List, format, and sort recently launched batches
        using:

        ```bash
        gcloud dataproc batches list \
          --project <PROJECT_ID> \
          --region <REGION> \
          --limit=30 \
          --format="table(name,state,createTime)"
        ```

#### Step B: Data Equality & Target Schema Verification (BQMS Validation)

To verify if a migrated job executed correctly, we employ a dual-execution
strategy combined with mapping-driven validation and target schema assertions.

1.  Ensure both the testing Databricks environment and the testing GCP
    environment have been seeded with input data according to the validation
    configuration (as done in Step 3).
2.  **Configure `validation-config-downstream.yaml` from `mappings/`**:

    *   Populate table and column mappings (including renamed tables, renamed
        columns, and primary keys) directly from the compiled `tablemap` bundle
        (`mappings/databricks/{namespace}/tables.yaml`) using
        `run discover --tables-yaml ... --update` (see `gcp-bqms-validation` for
        full discovery options):

        ```bash
        run discover --tables-yaml mappings/databricks/{namespace}/tables.yaml \
          --source {source_connection} --target {target_connection} \
          --schemas {source_schema} --target-dataset {bq_dataset} \
          --combine --update -f validation-config-downstream.yaml
        ```

    *   Then work through the post-discovery checklist in `gcp-bqms-validation`
        (Automated Discovery & Run) before running validation.

3.  Deploy the translated DAG to the **GCP development environment** by
    following the standard Managed Airflow deployment instructions in the
    `gcp-da-composer` skill.

4.  Execute the `gcp-dama-cross-env-runner` CLI tool to automate Databricks
    deployment, run both pipelines side-by-side (executing the Composer DAG via
    `dags test` while keeping it paused so no catch-up scheduled run fires), and
    automatically run downstream validation. The runner removes the job's
    schedule, triggers, notifications and `run_as`, deploys the bundle in
    development mode and destroys it after the run. If teardown fails (exit 1),
    do not re-run the pipeline; ask the user before cleaning up the remaining
    bundle. If an older runner version previously deployed the job before
    stricter bundle-name sanitization, ask the user before deleting that legacy
    bundle manually.

    Run this only in the development environment
    (`gcp-da-migration/references/environments.md` §2). The runner deploys the
    job to Databricks, runs the customer's notebooks there and executes the DAG
    in Composer via `dags test`, so it refuses any target outside the
    development environment. It checks these prerequisites and exits with an
    error when one is missing:

    *   The development Databricks system in `source/environments.yaml` sets
        `validationCatalogSuffix`, and the job has at least one parameter whose
        name contains `catalog`. For a job without one, the runner refuses
        unless you pass `--allow_no_catalog_parameters`; ask the user before
        passing it.
    *   `source/{development_env}/databricks/{account_id}/databricks-account.json`
        lists the development workspace, and the Databricks CLI profile it uses
        (the development system's `profile` in `source/environments.yaml`, or
        `{development_env}` if `profile` is unset) points at that workspace.
        Every non-development environment's Databricks systems also need their
        `databricks-account.json`; a workspace that a non-development
        environment also lists is refused.
    *   The development environment in `gcp/environments.yaml` sets `project`
        (or `bqms.project`), `--composer_project` is that project, every
        non-development environment in `gcp/environments.yaml` also sets
        `project`, and no non-development environment uses the same project. If
        `gcp/environments.yaml` has several development environments, pass
        `--gcp_env` to choose one.

    If the runner refuses, stop and show its error to the user. Do not edit
    `source/environments.yaml`, `gcp/environments.yaml`, `.env`, `.env.local`,
    the `databricks-account.json` files or the Databricks CLI profile, or set
    the environment variables they reference, to make a check pass (for example
    by removing an environment, changing `development` or `reference`, adding
    `validationCatalogSuffix` or changing `project`): these checks are what keep
    the run in the development environment, so ask the user to correct the
    configuration.

    From the migration project root, first run the command with `--dry_run`. It
    writes the bundle locally, scans `--notebooks_dir` for known unsuffixed
    catalog names from the `databricks-account.json` files, prints the run plan
    (bundle target, profile host, job name, catalog parameters after suffixing,
    known catalog references in notebooks and Composer target) and ends with
    `Dry run: nothing was deployed or run.`

    ```bash
    gcp-dama-cross-env-runner \
        --environments_file source/environments.yaml \
        --job_json {path_to_job_json} \
        --notebooks_dir {path_to_dumped_notebooks_dir} \
        --dbx_env {development_env} \
        --composer_env {composer_env_name} \
        --composer_location {composer_location} \
        --composer_project {composer_project} \
        --dag_id {migrated_dag_id} \
        --validation_config validation-config-downstream.yaml \
        --dry_run
    ```

    Show the run plan to the user and stop until they explicitly approve it: the
    job runs the customer's notebooks in Databricks and the DAG in Composer, and
    both can write data. Catalog names hard-coded in notebook code are not
    rewritten with the suffix; if the run plan lists any matches under
    `Known catalog references in notebooks:`, highlight those files and catalog
    names to the user before asking for approval. After the user approves, rerun
    the same command with `--yes` in place of `--dry_run`.

    If `gcp-dama-cross-env-runner` refuses or fails a precheck, do not fall back
    to `databricks jobs run-now`; stop and show the runner error to the user as
    described above. Only when the user explicitly asks to re-trigger a job that
    is already deployed in the development Databricks workspace without running
    the full cross-environment runner, load the `databricks-tools` skill and
    follow its "Before you start a job or notebook run or send a write
    statement" and "Submitting and Monitoring Jobs" sections.

5.  **Assert Target Schema Overrides & Physical Optimizations**:

    *   Because BQMS `SCHEMA` validation checks general source-to-target type
        compatibility rather than enforcing custom `migration/table-mappings/`
        overrides or physical table layouts, inspect the live BigQuery table
        metadata for each target table:

        ```bash
        bq show --format=prettyjson {development_project}:{dataset}.{target_table}
        ```

    *   Verify against the `gcp-dama-tablemap get` payload that:

        *   **Target Schema Transformations**: Every entry in `schema.fields`
            matches the mapped `targetName`, `targetType` (e.g., `BIGNUMERIC`,
            `DATETIME`), and `notNull` (`mode: REQUIRED` vs `NULLABLE`) from
            `columns[]`.
        *   **Physical Layout (Partitioning & Clustering)**: When
            `targetPartitioningColumns` or `targetClusteringColumns` are
            specified, `timePartitioning.field` (or `rangePartitioning.field`)
            and `clustering.fields` on the BigQuery table match those exact
            columns.

6.  If the tool completes successfully and validation passes, it will output the
    absolute paths to the validation artifact files (`results.json`,
    `validation_summary.txt`, `column_details.txt`). You will use these
    artifacts in the final step to generate the report.

### 10. Generate Migration Report

After a successful migration and validation, you MUST generate a markdown report
detailing the migrated job.

*   **MANDATORY**: Whenever you migrate a job, you MUST always generate a final
    job migration report in the user's workspace at
    `migration/docs/<scope>/<slug>.report.md` (same `<scope>` and `<slug>` as
    the plan). When the job is the pipeline's only root source artifact, follow
    the template defined in `job_migration_report_template.md` directly. When
    the job is part of a larger pipeline (several jobs, or a table pipeline),
    write it as a `## Job: <job_name>` section of that pipeline's single report
    instead of a separate file, using only template sections 1-4 and 6 demoted
    to `###` (the pipeline report keeps one top-level `## Warnings` and one
    `## Run history`). Never write the report anywhere else (see
    `../gcp-da-migration/references/artifact_layout.md`, Migration Reports).
*   **Carry Forward Previous Results**: If the report already exists from an
    earlier run, carry forward still-relevant items before overwriting it, as
    specified in `../gcp-da-migration/references/artifact_layout.md` (Migration
    Reports).

1.  Use the [job migration report template][job-migration-report-template].
2.  Fill in the template with:
    *   **Overview**:
        *   Extract the top-level key (the environment name) from
            `source/environments.yaml` where `reference: true`, as well as its
            relevant properties.
        *   Provide both the **Source Environment** (the top-level key) and the
            **Source Workspace** (the Databricks workspace name) explicitly as
            separate fields, even if they match.
        *   Also include the Job Name, Job Schedule, Source Properties, and
            Target GCP Environment.
    *   **DAG information**: Total tasks, local DAG path
        (`gcp/composer/dags/<dag_id>.py`), a valid Mermaid `flowchart LR`
        diagram representing the DAG structure (use `-->` for edges, not
        Airflow's `>>` bitshifts, define all nodes explicitly, and leave no
        arrows disconnected), and the **Per-Environment Handover Substitution
        Table** mapping each per-environment constant in the DAG from its active
        `development: true` value to its `reference: true` (production) value
        for CI/CD promotion (see `gcp-am-translate-dbx-jobs`), plus one row per
        translated script for each development project or bucket named in its
        handover warning (`gcp-am-translate-python-code-unit-dbx` Step 3).
    *   **Migrated dependencies**:
        *   Use **Local Paths** (local workspace directory paths) for all
            migrated assets instead of GCP/GCS paths.
        *   For the **Migrated Code** table, carefully review the translated
            notebooks and populate the `Key Changes / Highlights` column for
            each file. You MUST focus strictly on **actual code changes**.
            Explicitly state what was translated (e.g., replacing `dbutils` with
            `gcp_spark_utils`, translating GCS/DBFS paths, SQL dialect changes,
            or business logic alterations). Do NOT include trivial or obvious
            information like "Preserved original `.py` source structure" or
            "Migrated file". Do NOT include file sizes.
        *   For **Migrated Tables** and **Other Files/Resources**, only list the
            entity name, source path, and local path. Do NOT include file sizes.
            For a migrated table, the local path is its DDL file,
            `gcp/ddl/<dataset>/<table>.sql`.
    *   **Validation results**: Include the Airflow DAG run execution status, a
        link to the DAG run in Cloud Composer, BQMS data validation results, and
        target schema / physical layout (partitioning & clustering) assertion
        results against the compiled `tablemap` mappings. To get the validation
        results without blowing up your context window, read the contents of the
        `validation_summary.txt` file (whose path was printed by
        `gcp-dama-cross-env-runner`) using `cat` or `head`, and summarize the
        key metrics (like Total Rows Compared, Mismatched Rows) into the report.
        Do not read the entire `column_details.txt` unless you specifically need
        to debug a failure.
    *   **Warnings (Unsupported Features & Limitations)**: Render the
        `## 5. Warnings (Unsupported Features & Limitations)` table directly 1:1
        from the `--data.warnings` entries collected across all in-scope job and
        task artifacts in the Action Ledger and deduplicated by
        `(artifact, category, limitation)` (latest-entry-wins) per
        `../gcp-da-migration/references/warning_propagation.md` (including each
        warning's latest `status`: `OPEN` vs. `MITIGATED`, or explicitly state
        that no unsupported features or limitations were detected).
    *   **Summary of Changes and Challenges**: Provide a high-level summary of
        the translation process, notable challenges encountered, and areas
        requiring developer review.
    *   **Run History**: The `## 7. Run history` table, including the rows
        carried forward from the previous report.
3.  Save the final report in the user's workspace at
    `migration/docs/<scope>/<slug>.report.md` and point the user to the file.
    Note that a separate report file is required, independent of any summary
    that the agent harness produces automatically.

[job-migration-report-template]: templates/job_migration_report_template.md
