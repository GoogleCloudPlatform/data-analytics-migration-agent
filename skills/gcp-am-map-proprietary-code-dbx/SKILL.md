---
name: gcp-am-map-proprietary-code-dbx
description: >-
  Skill for translating proprietary Databricks runtime APIs (dbutils.notebook.run,
  dbutils.notebook.exit, dbutils.widgets), magic commands (%run, %md, %sql, %fs,
  %sh), and session catalog statements (spark.sql("USE CATALOG")).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# gcp-am-map-proprietary-code-dbx

This skill guides the translation of proprietary Databricks orchestration,
parameterization, control-flow primitives, and magic commands to GCP-compatible
constructs using the **`gcp_spark_utils` In-Process Dynamic Scope Runner** and
modular refactoring. All Databricks ETL notebooks are converted to standalone
Python scripts (`.py`) during migration. Apply minimal necessary modifications
to make the code functional on GCP, preserving source structure while leveraging
the `gcp_spark_utils` shim for `dbutils` API parity.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Operational Rules

Read `../gcp-da-migration/references/warning_propagation.md`.

--------------------------------------------------------------------------------

## 1. Overview of Proprietary Databricks APIs & GCP Equivalents

Below is the mapping of Databricks API primitives and magic commands to their
GCP / Python equivalents and in-memory shim mechanisms in `gcp_spark_utils`:

*   **`dbutils.widgets.text / dropdown / ...`**

    *   **Role**: UI parameter declaration.
    *   **Target Architecture**: Declares widget default values.
    *   **Shim Mechanism**: Stored in `dbutils.widgets._defaults`.

*   **`dbutils.widgets.get("param")`**

    *   **Role**: Runtime parameter retrieval.
    *   **Target Architecture**: Evaluates CLI batch argument, pushed child
        parameter, or default value.
    *   **Shim Mechanism**: Evaluated from `WidgetContext` (see Section 3.3).

*   **`dbutils.widgets.getArgument("param", "default")`**

    *   **Role**: Parameter lookup with fallback.
    *   **Target Architecture**: Fallback value resolution.
    *   **Shim Mechanism**: Handled via `dbutils.widgets.getArgument(name,
        default)`.

*   **`dbutils.notebook.run(path, timeout, args)`**

    *   **Role**: Sub-job execution.
    *   **Target Architecture**: In-process dynamic scope execution.
    *   **Shim Mechanism**: Handled via
        `gcp_spark_utils.notebook.run(path, timeout, args)`.

*   **`dbutils.notebook.exit(value)`**

    *   **Role**: Control-flow exit & return payload.
    *   **Target Architecture**: Exception-based control flow.
    *   **Shim Mechanism**: Raises `NotebookExitException(value)`.

*   **`%run /path/to/helper`**

    *   **Role**: Inline notebook inclusion.
    *   **Target Architecture**: Modular Python module import.
    *   **Shim Mechanism**: Refactored standalone module via `--py-files`.

*   **`spark.sql("USE CATALOG <name>")`**

    *   **Role**: Sets the current catalog for two-part table names.
    *   **Target Architecture**: Native PySpark catalog API (OSS Spark 3.5 on
        Dataproc Serverless 2.3 has no `USE CATALOG` syntax and raises
        `ParseException`).
    *   **Shim Mechanism**: When the batch `--properties` register the catalog
        (`spark.sql.catalog.<name>=...`), replace with
        `spark.catalog.setCurrentCatalog("<name>")` and keep two-part table
        names unchanged; otherwise remove the statement and qualify the two-part
        names with their mapped targets.

--------------------------------------------------------------------------------

## 2. `dbutils` at Runtime

Migrated scripts call `dbutils` as they did on Databricks. When
`GCP_SPARK_UTILS_AUTO_INIT=1` is set, `gcp-spark-utils` defines `dbutils` when
Python starts, through `gcp_spark_utils_autoload.pth` when its wheel is
installed, or through the `sitecustomize.py` at the root of
`gcp_spark_utils.zip` (built with
`gcp-spark-utils bundle-zip --output gcp_spark_utils.zip`) in `--py-files`.
Without the variable, the startup hooks do nothing. Don't add initialization
code or `gcp_spark_utils` imports for scripts that run with it.

*   On first use, `dbutils` loads filesystem and secret mappings from the
    `GCP_SPARK_UTILS_FS_MAPPINGS_URI` environment variable (on Dataproc
    Serverless, `spark.dataproc.driverEnv.GCP_SPARK_UTILS_FS_MAPPINGS_URI`) or
    the `spark.gcp_spark_utils.fs_mappings_uri` property, else from a staged
    `fs-mappings.json` (`./`, `config/`, or `--files`). `GCP_SPARK_UTILS_REGION`
    and `GCP_SPARK_UTILS_WORKSPACE` limit them to one region and workspace. Do
    **not** hardcode environment-specific `gs://` bucket URIs in translated
    `.py` scripts.
*   When translated code still references `dbutils`, add
    `from gcp_spark_utils import dbutils` only where startup hooks don't run: a
    process without `GCP_SPARK_UTILS_AUTO_INIT=1`, a notebook kernel that gets
    `gcp_spark_utils` after it starts (for example through
    `spark.submit.pyFiles`), or `python -S` or `-I`.

--------------------------------------------------------------------------------

## 3. Translation Instructions for Runtime APIs

### 3.1 `dbutils.notebook.run(path, timeout_seconds, arguments)`

*   **Usage**: Invokes a child Python script (`.py`) dynamically in-process
    within the same Spark driver JVM (all Databricks ETL notebooks are converted
    to standalone `.py` scripts during migration).
*   **Without Parameters**:

    ```python
    return_value = dbutils.notebook.run("05b_no_params_maint_helper", timeout_seconds=3600)
    ```
*   **With Parameters**:

    ```python
    return_value = dbutils.notebook.run(
        "05c_with_params_split_helper",
        timeout_seconds=1800,
        arguments={"action_date": "2026-03-01", "corporate_action_type": "STOCK_SPLIT"}
    )
    ```
*   **Path Resolution**: The runner automatically resolves paths relative to the
    current directory, `gcp/` workspace path, or with/without `.py` extensions.

### 3.2 `dbutils.notebook.exit(value)`

*   **Usage**: Halts child execution immediately and returns the string or JSON
    payload to the parent caller.

    ```python
    import json
    dbutils.notebook.exit(json.dumps({"status": "SUCCESS", "records_processed": 450}))
    ```
*   **Mechanics**: Raises `NotebookExitException(value)` (inheriting directly
    from `BaseException`).
*   **IMPORTANT Safety Rule**: Child scripts MUST NOT call `sys.exit()` or
    `spark.stop()`, as doing so destroys the shared Py4J JVM gateway. Use
    `dbutils.notebook.exit(payload)` or standard Python `return` statements
    instead.
*   **Broad Exception Traps**: Because `NotebookExitException` inherits from
    `BaseException`, standard `try ... except Exception:` blocks in user code
    will not swallow or block the exit signal.

### 3.3 `dbutils.widgets` (Parameter Passing & Resolution)

*   **In Root Batch Scripts (CLI Batch Arguments)**:

    *   `dbutils` automatically parses `--key value` and `--key=value` arguments
        from `sys.argv[1:]` into the baseline `WidgetContext` frame.
    *   Job and task parameters passed via `pyspark_batch.args` (e.g.
        `["--catalog", "retail_prod", "--run_date", "2026-03-01"]`)
        automatically override defaults registered via
        `dbutils.widgets.text(...)` / `dropdown(...)` / `combobox(...)` /
        `multiselect(...)` without requiring manual `sys.argv` parsing code in
        the script.

*   **In Child Scripts**:

    ```python
    # Retrieve parameters passed by parent notebook.run(..., arguments={...})
    action_date = dbutils.widgets.get("action_date")
    action_type = dbutils.widgets.getArgument("corporate_action_type", defaultValue="DIVIDEND")
    ```
*   **ContextVar Frame Stack**: Arguments passed to `notebook.run()` are pushed
    onto an isolated `ContextVar` stack frame (`WidgetContext`) and popped upon
    return, ensuring child scripts do not inherit un-passed parent or CLI
    parameters and parameters never leak across calls.

### 3.4 Namespace Clean-Room & Variable Bleed Prevention

*   **Variable Isolation**: `gcp_spark_utils.notebook.run()` compiles and
    executes child scripts in a fresh, isolated dictionary namespace
    (`child_namespace`).
*   **Clean-Room Guarantee**: Global variables, helper functions, and imports
    defined inside a child script do NOT bleed into the parent scope or
    cross-contaminate subsequent child runs.

### 3.5 SQL Temp View & Catalog Isolation

*   **Session Isolation**: `gcp_spark_utils.notebook.run()` initializes an
    isolated Spark catalog session for the child via
    `child_spark = parent_spark.newSession()`.
*   **Temp View Protection**: Temporary views created inside the child (e.g.
    `df.createOrReplaceTempView("temp_data")`) reside exclusively in the child
    session's catalog and do NOT pollute or overwrite the parent session's
    temporary views.

### 3.6 Concurrency & Multi-Threaded Invocations

*   **Parallel Invocations**: Parent controllers can launch multiple
    `dbutils.notebook.run()` sub-jobs concurrently using
    `concurrent.futures.ThreadPoolExecutor`:

    ```python
    import concurrent.futures

    def run_subjob(item_id):
      return dbutils.notebook.run(
          "05e_concurrent_helper",
          arguments={"item_id": str(item_id)}
      )

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
      futures = [executor.submit(run_subjob, i) for i in range(10)]
      results = [f.result() for f in futures]
    ```
*   **Thread Safety**: Because `WidgetContext` is backed by a `ContextVar` frame
    stack (and each worker thread maintains an isolated context), each
    concurrent thread maintains its own independent widget arguments without
    race conditions or parameter collisions.

### 3.7 Hard SLA Timeout & Sub-Job Cancellation

*   **Timeout Enforcement & Executor Stage Termination**: The `timeout_seconds`
    parameter is strictly enforced using an in-process `ThreadPoolExecutor`.
    When a child script exceeds the deadline, `gcp_spark_utils.notebook.run()`
    calls `sparkContext.cancelJobGroup(job_group_id)` to terminate running
    stages and tasks on executors, preventing orphaned compute leaks and cluster
    resource exhaustion, and raises `TimeoutError`.
*   **Clean Recovery**: The parent script can catch `TimeoutError`, log the
    incident, and resume execution without freezing the Spark driver:

    ```python
    try:
      dbutils.notebook.run("05f_timeout_helper", timeout_seconds=5)
    except TimeoutError as exc:
      print(f"Child execution timed out as expected: {exc}")
      # Record timeout audit entry and continue
    ```

### 3.8 Dataproc Serverless Staging & Dependency Packaging

When executing migrated parent-child workloads on Dataproc Serverless:

*   **Child Script Staging**: In containerized Dataproc environments, child
    scripts invoked via `dbutils.notebook.run()` must be resolvable on the
    driver filesystem. Include all referenced child `.py` scripts in
    `--py-files`.
*   **`gcp_spark_utils` Archive Staging**: Build a deterministic
    `gcp_spark_utils.zip` archive with
    `gcp-spark-utils bundle-zip --output gcp_spark_utils.zip` and supply it in
    `--py-files` (see `gcp-am-deploy-dependencies-dataproc` for GCS upload and
    Dataproc Serverless staging details). If `gcp-spark-utils` returns
    `command not found`, follow the `## Tool Bootstrap` instructions in
    `gcp-da-migration-doctor` to install the migration CLIs (or run
    `gcp-da-migration-doctor` to diagnose missing prerequisites).
*   **Mapping Files Staging**: Configure the `fs-mappings.json` URI externally
    via
    `runtime_config.properties["spark.dataproc.driverEnv.GCP_SPARK_UTILS_FS_MAPPINGS_URI"]`
    (which injects `GCP_SPARK_UTILS_FS_MAPPINGS_URI` into the driver
    environment), the `spark.gcp_spark_utils.fs_mappings_uri` Spark property, or
    `--files=gs://<staging-bucket>/fs-mappings.json` (`file_uris` in Airflow),
    so `dbutils` loads it on first use without hardcoding environment-specific
    bucket URIs in Python source files.
*   **Implicit `dbutils` Opt-In**: Set
    `spark.dataproc.driverEnv.GCP_SPARK_UTILS_AUTO_INIT=1` and
    `spark.executorEnv.GCP_SPARK_UTILS_AUTO_INIT=1` in the batch properties.
    Without them, the startup hooks of `gcp-spark-utils`, including the
    `sitecustomize.py` in `gcp_spark_utils.zip`, don't define `dbutils`.
*   **Standard Dataproc Serverless Batch Submission Template**:

    ```bash
    gcloud dataproc batches submit pyspark \
        gs://<staging-bucket>/code/controller.py \
        --version=2.3 \
        --project=<project-id> \
        --region=us-central1 \
        --service-account=<dataproc-sa> \
        --subnet=<dataproc-subnet> \
        --py-files=gs://<staging-bucket>/dependencies/gcp_spark_utils.zip,gs://<staging-bucket>/code/helper.py \
        --files=gs://<staging-bucket>/fs-mappings.json \
        --properties="spark.dataproc.driverEnv.GCP_SPARK_UTILS_AUTO_INIT=1,spark.executorEnv.GCP_SPARK_UTILS_AUTO_INIT=1,spark.jars.packages=io.delta:delta-spark_2.13:3.2.1,spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"
    ```

--------------------------------------------------------------------------------

## 4. Handling `%run <path>` Magic Commands (Modular Python Refactoring)

In Databricks, `%run <path>` executes a target notebook synchronously inside the
caller's global namespace. On GCP Dataproc Serverless PySpark batch jobs,
encountering `%run` causes syntax errors.

When encountering `%run <path>`, perform **Modular Python Refactoring via
`--py-files`** using the following workflow:

1.  **Resolve Target Path**:

    *   Resolve relative paths (e.g. `%run ./01_setup_udfs`, `%run
        ../common/validation_rules`) and workspace-rooted paths (e.g. `%run
        /Workspace/Shared/utils/math_helpers`) to the corresponding notebook in
        the source tree.
    *   Map the target path to its mirrored Python module location under the
        `gcp/` tree (e.g. converting `path/to/helper_notebook.ipynb` to
        `path/to/helper_notebook.py`).

2.  **Convert Databricks Notebooks to Standalone Python Modules (.py)**:

    *   Extract and convert the referenced helper notebook's code cells directly
        into a clean standalone Python module (`.py`). All Databricks ETL
        notebooks are translated into raw Python scripts; do NOT output or
        deploy `.ipynb` files in GCP for ETL workloads.
    *   **Minimal Modifications Principle**: Perform only the minimal
        modifications necessary to make the code functional on GCP. Preserve the
        original source structure, variable names, and logic, while leveraging
        the `gcp_spark_utils` shim for `dbutils` API parity instead of rewriting
        working logic.
    *   **Module Identifier Sanitization**: Sanitize module filenames to form
        valid PEP 8 Python identifiers (`^[a-zA-Z_][a-zA-Z0-9_]*$`):
        *   **Spaces & Hyphens**: Replace spaces, hyphens (`-`), dots, and
            special characters (e.g., `&`, `/`, `@`) with underscores (`_`).
        *   **Leading Digits**: Strip leading digits and initial underscores
            (e.g., `00_common_validation_rules.ipynb` ->
            `common_validation_rules.py`, `01 Setup Helper.ipynb` ->
            `setup_helper.py`), or prefix with `mod_` if the name consists
            solely of numbers.
        *   **Normalization**: Lowercase module names and collapse consecutive
            underscores.
    *   **Package Structure**: When extracting helper modules into nested
        subdirectories (e.g., `fx_lib/inline_fx_helper.py`), ensure the
        directory contains an `__init__.py` file to form an importable Python
        package. Flat modules placed directly alongside the main script or at
        the root of `--py-files` do not require an `__init__.py`.

3.  **Refactor Global Variable Mutations (Variable Bleed)**:

    *   Databricks `%run` allows helpers to mutate caller global variables
        directly. Since standard Python modules do not mutate caller globals
        upon import, inspect the helper for imperative global variable
        mutations.
    *   Refactor functions in the extracted module to accept required inputs as
        explicit arguments and return modified objects/DataFrames:

        ```python
        # Original helper mutating caller global:
        # df_clean = df_raw.filter(df_raw["status"] == "ACTIVE")

        # Refactored module function (my_lib/cleaner.py):
        def clean_records(df):
          return df.filter(df["status"] == "ACTIVE")
        ```

4.  **Replace `%run` with Explicit Python Imports**:

    *   Replace the `%run <path>` statement in the caller script with explicit
        named Python import statements referencing the sanitized module name:

        ```python
        from my_lib.cleaner import clean_records
        from my_lib.udfs import FX_RATES, convert_amount_to_usd
        # Or with sanitized module name:
        from common_validation_rules import validate_account_record
        ```
    *   If specific imported symbols cannot be statically inferred from the
        caller's usage, use wildcard import as a fallback:

        ```python
        from my_lib.cleaner import *
        ```
    *   The caller also saw library imports made by the helper and its nested
        `%run` notebooks, so the source can use a name before its own import of
        it (for example a cell using `F.expr` above the cell with
        `from pyspark.sql import functions as F`). Move all caller imports to
        the top of the script, and add an import for every name the caller uses
        but does not define or import (for example `F`, `Window`, `T`), or the
        job fails with `NameError`. Each extracted module imports what it uses
        in the same way.
    *   If functions were refactored to be pure/parameterized, update caller
        invocations accordingly (e.g. `df_clean = clean_records(df_raw)`).

5.  **Package and Stage Dependencies for Dataproc**:

    *   Package the refactored module directories or `.zip` archives to Cloud
        Storage.
    *   Pass the module URIs via `--py-files` in `gcloud dataproc batches
        submit` or `python_file_uris` in Cloud Composer
        `DataprocCreateBatchOperator`.
    *   **PySpark Worker UDF Attachment**: If refactored helper functions or
        classes are referenced inside PySpark User Defined Functions (`F.udf`)
        or RDD transformations (`rdd.map`), attach the module to Spark worker
        nodes at runtime via `spark.sparkContext.addPyFile(...)` (or ensure it
        is included in `--py-files`) to prevent worker-side
        `ModuleNotFoundError` or `PicklingError`.

--------------------------------------------------------------------------------

## 5. Handling Other Magic Commands

1.  **`%md` (Markdown)**:

    *   Convert markdown text into regular Python comments by prefixing each
        line with `# `.

2.  **`%sql` (Spark SQL)**:

    *   Translate embedded SQL queries using `gcp-am-translate-sql` (passing
        `ansi_enabled` based on source compute inspection via
        `databricks-tools`) and resolve table references using the
        `gcp-am-map-tables` skill
        (`gcp-dama-tablemap get {source_fqn} --technology databricks`). Wrap in
        a PySpark SQL invocation:

        ```python
        df = spark.sql("""<translated_sql_query>""")
        ```

3.  **`%fs` (Databricks Filesystem)**:

    *   Translate `%fs` commands into operations on the `dbutils.fs` emulation
        layer:
        *   `%fs ls <path>` -> `dbutils.fs.ls("<path>")`
        *   `%fs cp <src> <dst>` -> `dbutils.fs.cp("<src>", "<dst>")`
        *   `%fs rm -r <path>` -> `dbutils.fs.rm("<path>", recurse=True)`
        *   `%fs head <path>` -> `dbutils.fs.head("<path>")`
        *   `%fs mkdirs <path>` -> `dbutils.fs.mkdirs("<path>")`

4.  **`%sh` (Shell Execution)**:

    *   Translate shell commands to standard Python `subprocess.run`:

        ```python
        import subprocess

        subprocess.run(["<command>", "<arg1>"], check=True, text=True)
        ```

5.  **`%pip` / `%conda` (Package Management)**:

    *   Remove in-script package installation magics (%pip, %conda).
    *   Add the required packages to the job's dependency list
        (`requirements.txt`, `--py-files`, or custom Dataproc container image).

6.  **`%scala` / `%r` (Multi-Language Cells)**:

    *   While Dataproc natively supports Scala via dedicated Spark JAR batches,
        mixing `%scala` or `%r` cells inside a PySpark batch script is not
        supported in a single runtime session.
    *   Flag multi-language cells for user review to either translate the logic
        to PySpark or separate them into dedicated Scala Dataproc batches /
        Cloud Composer DAG tasks.

7.  **`dbutils.jobs.taskValues` (Runtime Inter-Task State Sharing)**:

    *   **Strategy A (Native Airflow / PythonOperator / @task)**:
        *   `dbutils.jobs.taskValues.set(key, value)` $\rightarrow$
            `ti.xcom_push(key=key, value=value)`
        *   `dbutils.jobs.taskValues.get(taskKey, key, ...)` $\rightarrow$
            `ti.xcom_pull(task_ids=taskKey, key=key)`
    *   **Strategy B (Dataproc Serverless / Remote Spark)**:
        *   Retain `dbutils.jobs.taskValues.set(key, value)` and
            `dbutils.jobs.taskValues.get(taskKey, key, ...)` calls, which are
            emulated via `gcp_spark_utils.jobs.taskValues` using GCS state
            storage under: `gs://{TASK_VALUES_BUCKET}/{DAG_ID}/{RUN_ID}/`
            `task_values/{TASK_ID}/{key}.json`.

--------------------------------------------------------------------------------

## Outcomes

*   A string containing the migrated and refactored Python code replacing the
    magic command or proprietary runtime API call.
*   In-process dynamic execution configured with `dbutils.notebook.run(...)` and
    `dbutils.widgets` in-memory parameter passing.
*   Extracted `.py` standalone modules placed in the appropriate `gcp/` package
    directory (with sanitized valid Python identifier module names).
*   Clear guidance on staging `--py-files` and
    `spark.sparkContext.addPyFile(...)` for Dataproc Serverless execution.
*   A `warnings` list of canonical warning objects (per
    `../gcp-da-migration/references/warning_propagation.md`) for any unsupported
    runtime features, environment dependencies, or limitations encountered (such
    as, as illustrative examples, stripped `%pip`/`%conda` magics, non-Python
    `%scala`/`%r` cells, unimplemented `dbutils.fs` mount/cache APIs, or `%run`
    global variable mutations), returned to the caller for Action Ledger
    persistence.
