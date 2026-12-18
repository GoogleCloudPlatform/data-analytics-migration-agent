---
name: gcp-da-composer
description: >-
  Configures, deploys, updates, and smoke-tests Apache Airflow DAGs and
  notebook workloads on Google Cloud Composer. Use when scheduling DAGs with
  cron expressions, uploading or reserializing DAG files in GCS, or running
  one-off development DAG smoke tests without triggering catch-up scheduled
  runs. Don't use for translating multi-task Databricks job topologies from
  skeleton JSON (use gcp-am-translate-dbx-jobs) or provisioning Cloud Composer
  infrastructure with Terraform (use gcp-da-infrastructure).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# Introduction

This skill provides guidelines and patterns for scheduling and executing
notebooks (e.g., Jupyter notebooks, Databricks notebooks migrated to GCP) on a
Google Cloud Composer (Apache Airflow) cluster.

Cloud Composer is a managed Apache Airflow service. There are multiple ways to
execute notebooks via Airflow, depending on the execution environment required:

1. **Papermill** (Local to Composer/Airflow worker environment) 2. **Dataproc
Serverless / Dataproc Jobs** (Spark/Hadoop big data workloads) 3. **Vertex AI**
(Machine Learning workloads)

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Ground Rules

-   Choose the right execution engine based on the workload size and
    dependencies.
-   Avoid running heavy compute or memory-intensive notebooks directly on
    Composer workers (via Papermill or BashOperator). Instead, offload them to
    Dataproc or Vertex AI.
-   Store notebooks in a reliable storage location accessible by the execution
    engine, such as a GCS bucket (`gs://...`).
-   Whenever possible, use native Airflow operators for Google Cloud.
-   **BigQuery Writing**: For Dataproc Serverless jobs, prefer using the
    explicit BigQuery connector (`.write.format("bigquery")`) instead of
    `saveAsTable`. This ensures reliable writes without requiring complex Hive
    Metastore or catalog configurations.

## Directory Structure Expectations

Keep all the generated files in `gcp/composer` directory.

When configuring the Composer environment with DAGs, structure the project
logically, e.g.:

```
composer/
├── dags/                       # Airflow DAGs
│   ├── data_pipeline_dag.py
│   └── ml_training_dag.py
├── notebooks/                  # Notebooks stored in GCS, accessible by DAGs
│   ├── local_execution.ipynb
├── requirements.txt            # Python dependencies (require `papermill` if used)
└── scripts/                    # Scripts converted from notebooks for Dataproc
```

## Creating a DAG for a single Databricks notebook

For migrated Databricks notebooks or any notebook requiring distributed Spark
processing, use Dataproc Serverless.

-   **Operator**:
    `airflow.providers.google.cloud.operators.dataproc.DataprocCreateBatchOperator`
-   **Example Usage**:

    ```python
    from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator

    run_spark_batch = DataprocCreateBatchOperator(
        task_id="a-name-based-on-notebook-name",
        project_id="my-gcp-project",
        region="us-central1",
        batch={
            "pyspark_batch": {
                "main_python_file_uri":
                "gs://my-bucket/scripts/converted_notebook.py",
                "args": ["--execution-date", "{{ ds }}"],
                # If using dbutils via DataprocUtils, provide the dependency:
                "python_file_uris":
                ["gs://my-bucket/scripts/dataproc_utils.py"],
            },
            # NOTE: service_account and subnetwork_uri MUST be in
            # environment_config.execution_config
            # DO NOT place them in runtime_config.
            "environment_config": {
                "execution_config": {
                    "subnetwork_uri":"projects/my-project/regions/us-central1/subnetworks/my-subnetwork",
                    "service_account": "migrated-job-sa@my-project.iam.gserviceaccount.com",
                }
            },
            "runtime_config": {
                "version": "2.3",
                "properties": {
                    # Add Spark properties here if needed
                    # IMPORTANT: Avoid manual spark-bigquery JARs on Serverless 2.x
                    # Delta Lake support (e.g., Dataproc Serverless 2.1: delta-spark_2.12:2.4.0, 2.2: delta-spark_2.13:3.2.0, 2.3: delta-spark_2.13:3.2.1)
                    # Default Delta JAR source; when pre-staged Delta JAR URIs, a custom container image, or spark.jars.ivySettings are provided, use them instead and omit this (see gcp-da-hosted-spark).
                    "spark.jars.packages": "io.delta:delta-spark_2.13:3.2.1",
                    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
                    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
                    # Lakehouse Runtime Catalog (Iceberg): set dataproc.lakehouse.catalog.<catalog_name>; with Delta, append
                    # ",org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions" to spark.sql.extensions (see gcp-da-hosted-spark).
                }
            }
        },
        batch_id="spark-job-{{ ts_nodash | lower }}",
    )
    ```

> [!IMPORTANT] **Python Package Dependencies**: If your job depends on a local
> package (a folder with `__init__.py`), you MUST zip the folder itself to
> preserve the namespace.
> - **Correct**: `zip -r my_package.zip my_package/`
(Contents: `my_package/__init__.py`)
>
> - **Incorrect**: `cd my_package && zip -r ../my_package.zip .`
(Contents: `__init__.py` at root)
> Failure to do this will result in `ModuleNotFoundError`.

> [!WARNING] **Networking**: You must specify a `subnetwork_uri` with Private
> Google Access enabled. **Identity**: Always use a dedicated `service_account`
> for the batch execution to ensure proper IAM isolation.
>
> -   **MANDATORY IAM**: The chosen `service_account` MUST have the
>     `roles/iam,serviceAccountUser` role on **itself** (self-impersonation) for
>     Dataproc Serverless to function.
> -   **MANDATORY**: The Cloud Composer worker service account MUST have the
>     `roles/iam.serviceAccountUser` role on the `service_account` used in the
>     `execution_config`.

> [!TIP] **BigQuery Connector**: For Dataproc Serverless, do NOT provide the
BigQuery JAR version in the DAG. Dataproc includes a compatible version by
default. Manual inclusion often leads to `ServiceConfigurationError`. Always
specify `temporaryGcsBucket` in the script write options.

## Scheduling a DAG with Cron Expressions

Cloud Composer (Airflow) DAGs can be scheduled using standard cron expressions
in the `schedule_interval` (or `schedule` in Airflow 2.4+) parameter of the DAG
definition.

-   **Syntax**: `* * * * *` (Minute, Hour, Day of Month, Month, Day of Week)
-   **Examples**:
    -   `schedule="0 12 * * *"`: Run daily at 12:00 PM UTC.
    -   `schedule="30 * * * *"`: Run at minute 30 past every hour.
    -   `schedule="0 0 * * 1-5"`: Run at midnight, Monday through Friday.
-   **Airflow Presets**: You can also use Airflow presets like `@daily`,
    `@hourly`, or `@weekly`.

```python
from airflow import DAG
from datetime import datetime

with DAG(
    dag_id="my_scheduled_notebook_dag",
    default_args={"retries": 0},
    schedule="0 12 * * *",  # Cron expression for daily at 12 PM UTC
    start_date=datetime(2023, 1, 1),
    catchup=False,
    is_paused_upon_creation=True,
) as dag:
    # Operators go here
    pass
```

-   **`default_args={"retries": 0}`**: Set `{"retries": 0}` (or at most
    `{"retries": 1, "retry_delay": timedelta(seconds=30)}` with `timedelta`
    imported from `datetime` when testing retry logic) in development DAGs, and
    never override `retries` on individual operators, so `dags test` fails fast
    on deterministic errors instead of waiting 5+ minutes for Cloud Composer's
    default `retries=2, retry_delay=300s` (see [Gotchas](#gotchas)).
-   **`is_paused_upon_creation=True`**: Always keep newly uploaded scheduled
    DAGs paused upon creation so uploading to GCS never starts automatic
    scheduled runs in development.
-   **`catchup=False`**: Skips historical intervals older than the latest
    completed cron window when the DAG is eventually unpaused in production; it
    does **not** prevent the single catch-up run on unpause (see
    [Gotchas](#gotchas)).

## Deploying, Updating, and Testing DAGs

### 1. Initial Upload and Discovery (1–3 Minutes)

1.  Wait 60 seconds after the initial GCS upload, then poll every 30 seconds (up
    to 5 minutes): check `dags list-import-errors` first (if it reports your
    file, stop polling, fix the error, and re-upload), and check `dags list`
    until `{dag_id}` appears in the output:

    ```bash
    gcloud composer environments run {environment_name} \
      --project {project_id} \
      --location {location} \
      dags list-import-errors

    gcloud composer environments run {environment_name} \
      --project {project_id} \
      --location {location} \
      dags list
    ```

2.  Once `{dag_id}` appears in `dags list` and `dags list-import-errors` reports
    no import errors for the uploaded DAG file, proceed to testing. If
    `{dag_id}` still has not appeared after 5 minutes, verify that the `.py`
    file was uploaded to the environment's GCS `/dags` prefix.

### 2. Updating an Existing DAG (Reserialize)

Airflow caches parsed DAG structures in its `serialized_dag` metadata table.
When re-uploading an edited `.py` DAG file to GCS:

1.  **Wait 30–60 seconds** after `gcloud storage cp` for GCS bucket
    synchronization to reach the Composer pods (see [Gotchas](#gotchas)).
2.  Force Airflow to refresh its serialized DAG metadata and verify that
    `dags list-import-errors` reports no import errors for the uploaded DAG
    file:

    ```bash
    gcloud composer environments run {environment_name} \
      --project {project_id} \
      --location {location} \
      dags reserialize

    gcloud composer environments run {environment_name} \
      --project {project_id} \
      --location {location} \
      dags list-import-errors
    ```

### 3. Testing a Scheduled DAG Without Catch-Up Runs

Keep migrated DAGs **paused** in development (`is_paused_upon_creation=True`,
`default_args={"retries": 0}`). Before running `dags test`, confirm that the
DAG's per-environment constants and `params` defaults target the
`development: true` environment (for Databricks job DAGs, see
`gcp-am-translate-dbx-jobs` for `validationCatalogSuffix` catalog defaults).
**Never** run `dags unpause` to smoke-test a scheduled DAG (see
[Gotchas](#gotchas)).

Execute a single synchronous test run directly with `dags test` while the DAG
remains paused:

```bash
gcloud composer environments run {environment_name} \
  --project {project_id} \
  --location {location} \
  dags test -- {dag_id} {logical_date}
```

-   Omit `{logical_date}` to default to the current UTC timestamp, or supply an
    ISO-8601 date (for example, `2026-01-15`) when testing date-templated
    partitions (`{{ ds }}`). When overriding runtime `params` / `dag_run.conf`,
    pass `-c '{json_conf}'` **after** `--`
    (`dags test -- {dag_id} {logical_date} -c '{json_conf}'`) as a single-quoted
    JSON literal containing no single quotes (`'`) or shell variable expansion
    (omit `-c '{json_conf}'` when using the DAG's `DEFAULT_PARAMS`).
-   `dags test` parses the synced DAG file directly on the runner pod, executes
    one isolated `manual__...` `DagRun` without invoking the scheduler (creating
    zero `scheduled__...` runs and never stalling behind `max_active_runs=1`),
    streams task logs directly to stdout (including on Cloud Composer 3), and
    exits with a non-zero code if the `DagRun` fails (`DagRun failed`; when
    tasks use lenient trigger rules like `all_done` or `one_success`, also
    inspect the streamed task states or `tasks states-for-dag-run` for
    individual `failed` tasks).
-   **Distributed worker escape hatch (`dags trigger`)**: Because `dags test`
    orchestrates tasks inside the CLI runner pod (ideal when compute is
    offloaded to `DataprocCreateBatchOperator` or `BigQueryInsertJobOperator`),
    if a workload specifically requires distributed `airflow-worker` execution
    via `dags trigger` in development, set `SCHEDULE = None` as a top-level
    per-environment constant in the development DAG (recording the production
    `"{cron_expression}"` in the handover substitution table) or gate `schedule`
    on the actual Cloud Composer `{environment_name}` (from
    `gcp/<env>/instructions.md` or `gcp/infrastructure/`):

    ```python
    import os

    _DEV_COMPOSER_ENV = "{environment_name}"
    schedule = (
        None
        if os.environ.get("COMPOSER_ENVIRONMENT") == _DEV_COMPOSER_ENV
        else "{cron_expression}"
    )
    ```

    Then upload, wait 30–60 seconds, and run `dags reserialize` **before**
    running `dags unpause` and `dags trigger`. With `schedule=None`, unpausing
    creates zero `scheduled__...` runs.

## Verifying Jobs with BigQuery

For Iceberg REST Catalog tables, you can verify the job execution by querying
the BigQuery similar to:

```sql
SELECT * FROM `<project>.<big lake catalog>.<namespace>.<table>`;
```

## Gotchas

-   **Unpausing a scheduled DAG triggers an extra catch-up run even with
    `catchup=False`**: `catchup=False` only skips historical intervals *older*
    than the latest completed cron interval. Running `dags unpause` on a DAG
    with a past `start_date` and a non-`None` `schedule` immediately spawns a
    `scheduled__...` run that writes duplicate or unexpected rows to development
    BigQuery tables and blocks manual runs behind `max_active_runs=1`. Keep the
    DAG paused and use `dags test`.
-   **`dags trigger` on a paused DAG stays `queued` indefinitely**: Airflow's
    scheduler filters out paused DAGs (`is_paused=True`) for all scheduled and
    `manual__...` runs, so `dags trigger` never starts tasks while the DAG is
    paused. Run `dags test` instead of unpausing.
-   **Running `dags reserialize` immediately after upload re-parses the stale
    file**: `dags reserialize` reads the pod-local `gcs/dags` directory, which
    lags GCS uploads by 30–60 seconds. Wait 30–60 seconds after uploading before
    calling `dags reserialize`.
-   **Running `dags test` immediately after initial upload fails with
    `DagNotFound`**: Newly uploaded DAG files take 1–3 minutes to synchronize
    from GCS to Composer pods. Poll `dags list` until `{dag_id}` appears first.
-   **Default Composer retries (`retries=2`, `retry_delay=300s`) stall
    `dags test` and leave orphaned retry batches**: When a task fails during
    `dags test` without `default_args={"retries": 0}`, Airflow sleeps 5 minutes
    before each retry until the `gcloud` CLI command times out, and killing the
    local CLI leaves the remote `dags test` process or its already-submitted
    Dataproc Serverless batches running on GCP. Always set
    `default_args={"retries": 0}` (or
    `{"retries": 1, "retry_delay": timedelta(seconds=30)}`) in development DAGs,
    and if a `dags test` invocation is interrupted or times out mid-run, check
    `gcloud dataproc batches list --project {project_id} --region
    {dataproc_region} --filter="state=RUNNING OR state=PENDING"` (where
    `{dataproc_region}` is the DAG's Dataproc `REGION` /
    `DataprocCreateBatchOperator.region`) and cancel (`gcloud dataproc batches
    cancel <batch_id> --project {project_id} --region {dataproc_region}`) any
    still-running batch from the aborted run before starting the next
    `dags test` iteration.
