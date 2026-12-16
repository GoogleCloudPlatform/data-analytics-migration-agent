# Workspaces migration

## Summary

For the purpose of migration to GCP, code from each Databricks workspace is
migrated to a designated Git repository or a specific subfolder within a Git
repository. This code is prepared to be deployable to a Google Cloud Storage
(GCS) bucket (or its subfolder) for use in Dataproc. Exact mapping between
Workspaces and destination system structure is specified in
`migration/workspaces-migration.json` file. The format of this file is specified
in `references/workspaces-migration-json-file-format.md`.

## Reasonable defaults and best practices

1.  In essence, there are two options for migrating Workspaces into Git
    repository a. One workspace -> one Git repo. b. Multiple workspaces -> one
    Git repo, but each workspace has its own subfolder.
2.  Reasonable default is using one Git repository per workspace to achieve
    similar level of isolation as Databricks workspaces. This naturally maps to
    multiple folders under `migration-project/gcp/code` that should be named the
    same as workspaces.

## Handling Python Dependencies

When migrating Databricks jobs that depend on other Python files or
local packages in the workspace:

1.  **Identify dependencies**: Inspect the main Python file for `import` statements pointing to other workspace locations (e.g., `sys.path.insert(0, "/Workspace/...")`).
2.  **Package local libraries**: For local packages
(folders with `__init__.py`), ALWAYS zip them for Dataproc execution.
Dataproc cannot resolve package structures from individual
`.py` files uploaded to GCS.

3.  **CRITICAL: Zip structure**: The zip archive MUST contain the package folder
itself at the root, NOT just its contents.
    *   **Correct**: `zip -r my_lib.zip my_lib/` (Archive contains `my_lib/__init__.py`)
    *   **Incorrect**: `cd my_lib && zip -r ../my_lib.zip .` (Archive contains `__init__.py` at root)
4.  **Upload to GCS**: Place the `.zip` file in a GCS bucket accessible by Dataproc.
5.  **Reference in DAG**: Add the GCS URI of the zip file to the `python_file_uris` list in the Airflow operator.

## Orchestration Safety (Airflow to Dataproc)

1.  **Template Variables**: Avoid using custom or undocumented Jinja variables in DAGs (e.g., `pb_id`). Stick to standard Airflow macros like `run_id`, `ds_nodash`, or `ts_nodash`.
2.  **ID Normalization**: Dataproc Batch IDs have strict regex requirements (`[a-z0-9][a-z0-9\-]{2,61}[a-z0-9]`).
    *   Always use `| lower` on variables like `ts_nodash`.
    *   Use `| replace(':', '-')` and `| replace('+', '-')` on `run_id`.
3.  **Operator Configuration**: When using `DataprocCreateBatchOperator`, ensure fields are placed correctly in the `batch` dictionary to match the Dataproc API:
    *   **CRITICAL**: `service_account` and `subnetwork_uri` MUST be inside `environment_config.execution_config`.
    *   **INCORRECT**: Placing `service_account` inside `runtime_config` will result in a `ValueError: Unknown field for RuntimeConfig: service_account`.
    *   **Correct Structure**:

        ```python
        batch={
            "pyspark_batch": { ... },
            "environment_config": {
                "execution_config": {
                    "service_account": "your-sa@project.iam.gserviceaccount.com",
                    "subnetwork_uri": "projects/...",
                },
            },
            "runtime_config": {
                "version": "2.3",
            },
        }
        ```

## Translating Spark Code

Hardcoded references to Databricks catalogs, schemas, and paths must be
translated to GCP equivalents:

1.  **Catalog References**: Databricks uses 3-level names (e.g.,
    `catalog.schema.table`). In BigQuery, this maps to
    `<project>.<dataset>.<table>`.

    *   When writing to BigQuery via the Spark BigQuery connector, pass the
        unquoted `<project>.<dataset>.<table>` together with
        `temporaryGcsBucket` and the physical-layout options (`partitionField`,
        `partitionType` or `partitionRange*`, `clusteredFields`) derived from
        `gcp-dama-tablemap get` per `gcp-am-translate-python-code-unit-dbx` so
        load jobs match `gcp/ddl/`.
    *   Example (when `tablemap get` returns
        `targetPartitioningColumns: [order_date]` (`DATE`) and
        `targetClusteringColumns: [customer_id]`):

        ```python
        (
            df.write.format("bigquery")
            .option("table", "my-gcp-dev.dataset.table")
            .option("writeMethod", "indirect")
            .option("temporaryGcsBucket", "my-staging-bucket")
            .option("enableListInference", "true")
            .option("partitionField", "order_date")
            .option("partitionType", "DAY")
            .option("clusteredFields", "customer_id")
            .mode("overwrite")
            .save()
        )
        ```
2.  **Schema Names**: Try to keep schema names consistent by creating BigQuery datasets with the same name as Databricks schemas.
3.  **Storage Paths**: Replace `dbfs:/` or `abfss://...` paths with `gs://...` paths.
4.  **Metastore**: If using a Lakehouse Runtime Catalog (formerly BigLake
    Iceberg REST Catalog), configure `dataproc.lakehouse.catalog.<catalog_name>`
    in the Dataproc / Composer batch properties (see `gcp-da-hosted-spark`
    skill).

## User workflow
