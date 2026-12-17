---
name: gcp-am-deploy-dependencies-dataproc
description: >-
  How to package and provide the gcp-spark-utils emulation layer and other Python
  dependencies to Dataproc Serverless PySpark batch jobs.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Deploying Python Dependencies to Dataproc Serverless

When migrating Databricks workloads to Dataproc Serverless (PySpark), the
migrated scripts often depend on the `gcp-spark-utils` emulation layer or other
custom Python packages that are not part of the default Dataproc runtime.

This skill describes the workaround to package and distribute these
dependencies.

### 1. The Packaging Workaround (Zip Archive)

Dataproc Serverless allows passing additional Python files/archives via the
`python_file_uris` (Airflow) or `--py-files` (gcloud CLI) arguments.

To provide a custom package (like `gcp_spark_utils`):

1.  **Build the `.zip` archive**: Do NOT pass a wheel (`.whl`) via `--py-files`
    if you encounter import issues. Instead, pass a `.zip` archive containing
    the package directory and root `sitecustomize.py` startup hook (without
    `sitecustomize.py`, migrated scripts fail with
    `NameError: name 'dbutils' is not defined`).

    *   For `gcp_spark_utils`, generate a deterministic `gcp_spark_utils.zip`
        archive directly from the installed `gcp-spark-utils` package:

        ```bash
        gcp-spark-utils bundle-zip --output gcp_spark_utils.zip
        ```

        If `gcp-spark-utils` returns `command not found`, follow the
        `## Tool Bootstrap` instructions in `gcp-da-migration-doctor` to install
        the migration CLIs (or run `gcp-da-migration-doctor` to diagnose missing
        prerequisites).

    *   The generated archive structure looks like:

        ```
        sitecustomize.py
        gcp_spark_utils/__init__.py
        gcp_spark_utils/api.py
        gcp_spark_utils/dbutils.py
        gcp_spark_utils/fs.py
        gcp_spark_utils/secrets.py
        gcp_spark_utils/mapper.py
        ...
        ```

    *   For other custom local Python packages (outside `gcp_spark_utils`), zip
        the package directory itself (ensuring every package directory contains
        an `__init__.py` file). On systems with zeroed or pre-1980 timestamps,
        pass `strict_timestamps=False` to `zipfile.ZipFile` when packaging from
        Python.

2.  **Upload the Zip to GCS**:

    ```bash
    gcloud storage cp gcp_spark_utils.zip gs://<your-bucket>/migration/gcp_spark_utils.zip
    ```

3.  **Reference the Zip and Child Scripts in the Job Configuration**, and set
    `GCP_SPARK_UTILS_AUTO_INIT=1` for the driver and the executors. Without it,
    the `sitecustomize.py` in the zip doesn't define `dbutils`:

    *   **gcloud CLI**:

        ```bash
        gcloud dataproc batches submit pyspark gs://<bucket>/code/controller.py \
            --version=2.3 \
            --py-files gs://<bucket>/migration/gcp_spark_utils.zip,gs://<bucket>/code/helper.py \
            --files gs://<bucket>/fs-mappings.json \
            --properties=spark.dataproc.driverEnv.GCP_SPARK_UTILS_AUTO_INIT=1,spark.executorEnv.GCP_SPARK_UTILS_AUTO_INIT=1 \
            ...
        ```

    *   **Cloud Composer (Airflow)**: Use `DataprocCreateBatchOperator` and
        specify the package zip and all child scripts (invoked via
        `dbutils.notebook.run()`) in `python_file_uris`, and configure
        `fs-mappings.json` via
        `runtime_config.properties["spark.dataproc.driverEnv.GCP_SPARK_UTILS_FS_MAPPINGS_URI"]`
        (or stage it into the working directory via `file_uris`):

        ```python
        run_job = DataprocCreateBatchOperator(
            task_id="run_job",
            batch={
                "pyspark_batch": {
                    "main_python_file_uri": "gs://<bucket>/path/to/main.py",
                    "python_file_uris": [
                        "gs://<bucket>/migration/gcp_spark_utils.zip",
                        "gs://<bucket>/code/helper.py",
                    ],
                    # Alternative to GCP_SPARK_UTILS_FS_MAPPINGS_URI below: stage
                    # fs-mappings.json into the working directory via file_uris:
                    # "file_uris": [
                    #     "gs://<bucket>/fs-mappings.json",
                    # ],
                },
                "runtime_config": {
                    "version": "2.3",
                    "properties": {
                        "spark.dataproc.driverEnv.GCP_SPARK_UTILS_AUTO_INIT": "1",
                        "spark.executorEnv.GCP_SPARK_UTILS_AUTO_INIT": "1",
                        "spark.dataproc.driverEnv.GCP_SPARK_UTILS_FS_MAPPINGS_URI": (
                            "gs://<bucket>/fs-mappings.json"
                        ),
                    },
                },
            },
            ...
        )
        ```

### 2. Handling Third-Party Dependencies

If your custom library depends on external libraries (e.g., `fsspec`, `gcsfs`,
`pydantic`) that are not present in the Dataproc Serverless default image:

1.  **Check Default Image**: Check if the dependencies are already pre-installed
    in the Dataproc Serverless runtime version you are using (e.g., Dataproc
    Serverless 2.3 includes standard data libraries such as `fsspec=2025.3` and
    `gcsfs=2025.3`).
2.  **Package dependencies in the Zip**: If you need to include third-party
    dependencies, you can install them into a temporary folder and zip them
    together with your package, or package them as separate zip files and list
    them all in `python_file_uris`.

    *   Example of installing dependencies to a folder and zipping:

        ```bash
        pip install -t deps_folder -r requirements.txt
        # Copy gcp_spark_utils into the deps_folder if needed, or zip them separately
        cd deps_folder && zip -r ../gcp_deps.zip .
        ```

3.  **Alternative (Custom Container Image)**: For complex dependency chains or
    large packages, consider building a custom container image for Dataproc
    Serverless. This is more robust but requires container registry setup.
