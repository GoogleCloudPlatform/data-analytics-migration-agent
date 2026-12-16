# `gcp_utils` Python library

Provides the Databricks Emulation Layer for GCP:

-   Drop-in replacement for Databricks `dbutils` (`fs`, `widgets`, `notebook`,
    `jobs.taskValues`, `secrets`).
-   URI mapping functions (`GcpUtilsMapper`).
-   Secrets management and scope mapping (`GcpUtilsSecrets`,
    `GcpUtilsSecretsMappings`).

## Implicit Initialization

When `gcp-spark-utils` is installed in `site-packages` (via
`gcp_utils_autoload.pth`) or supplied to Dataproc via `--py-files gcp_utils.zip`
(via root `sitecustomize.py`), a lazy proxy is automatically registered at
`builtins.dbutils` on Python startup:

-   No boilerplate imports or initialization blocks are needed in migrated
    scripts or notebooks.
-   Startup imports only `gcp_utils.dbutils`, which needs nothing beyond the
    Python standard library. The other submodules, `SparkSession` discovery, and
    mapping loads wait until `dbutils.<attr>` is first accessed.
-   Pre-existing `builtins.dbutils` objects are never overwritten.
-   Set `GCP_UTILS_AUTO_INIT=0` (or `false`, `no`, `off`) to disable automatic
    `builtins.dbutils` registration. On Dataproc, set it for the driver with
    `spark.dataproc.driverEnv.GCP_UTILS_AUTO_INIT` and for the executors with
    `spark.executorEnv.GCP_UTILS_AUTO_INIT`.
-   Startup binds the `gcp_utils` package that is on `sys.path` at that moment.
    Copies added later are ignored, for example ones added with
    `SparkContext.addPyFile`, with `spark.submit.pyFiles` in a running kernel,
    with `sys.path.insert`, or placed next to the script. Set
    `GCP_UTILS_AUTO_INIT=0` to have `gcp_utils` imported only when your code
    imports it.
-   For explicit imports (for example in unit tests, static linters, or
    notebooks without startup hooks), use `from gcp_utils import dbutils` or
    `gcp_utils.api.GcpUtils()`.
-   `builtins.dbutils` and `from gcp_utils import dbutils` share one `GcpUtils`
    object per process, created on first use. Its mappings load once, so to make
    the next `dbutils.<attr>` access read the configuration again without a
    restart, for example in a long-running notebook kernel or between tests,
    call `gcp_utils.dbutils.reset_dbutils()`. Objects obtained before the reset,
    such as `m = dbutils.mapper`, keep the old configuration.

## Runtime Configuration

Filesystem and secret mappings load once, on the first filesystem or secret
lookup, from these settings:

Setting   | Environment variable        | Spark property
:-------- | :-------------------------- | :--------------------------------
File URI  | `GCP_UTILS_FS_MAPPINGS_URI` | `spark.gcp_utils.fs_mappings_uri`
Region    | `GCP_UTILS_REGION`          | `spark.gcp_utils.region`
Workspace | `GCP_UTILS_WORKSPACE`       | `spark.gcp_utils.workspace`

For each setting, the environment variable takes precedence over the Spark
property. Besides the `spark.gcp_utils.*` property, `gcp_utils` also reads the
environment variable's name under `spark.dataproc.driverEnv.`,
`spark.kubernetes.driverEnv.`, `spark.executorEnv.`, and
`spark.yarn.appMasterEnv.`.

If no file URI is configured, `gcp_utils` falls back to a staged
`fs-mappings.json` in `./`, `config/`, or PySpark `SparkFiles` (and loads
nothing when unconfigured). The region and workspace select entries of a mapping
file that covers several workspaces.

### How mappings load

-   Spark properties come from the `spark` passed to `GcpUtils`, else from the
    active session. A thread that didn't create the session, such as a thread
    pool that runs `dbutils.notebook.run`, uses the first session created in the
    process. With Spark Connect, only the thread that created the session finds
    it.
-   The configuration is read at the first lookup. If your code looks up a path
    before it creates its `SparkSession`, set the file URI as an environment
    variable (on Dataproc,
    `spark.dataproc.driverEnv.GCP_UTILS_FS_MAPPINGS_URI`), or call
    `reset_dbutils()` after creating the session.
-   An explicit `load_mappings_from_file()` or `load_mappings_from_directory()`
    on a `GcpUtilsMapper`, or `load_mappings_from_file()` on a
    `GcpUtilsSecretsMappings`, before the first lookup turns off automatic
    loading for that registry. Explicit loads use only their own `region` and
    `workspace` arguments, not the settings above.
-   Mappings added with `add_mapping` (or `add_scope_mapping`) before the first
    lookup keep precedence over automatically loaded ones. `remove_mapping` also
    removes automatically loaded mappings, even before the first lookup.
-   When several mappings match a path with the same prefix length, the later
    one wins, both in lookups and in the Spark configuration from
    `gcp_utils.mapper_spark`. Version 0.1.10 used the first match in lookups.

This package is licensed under the Apache License, Version 2.0 (see `LICENSE`);
see the [Support Policy](https://github.com/GoogleCloudPlatform/data-analytics-migration-agent/blob/main/SUPPORT.md) for support channels and eligibility.

See
[BigQuery Migration Service documentation](https://cloud.google.com/bigquery/docs/migration-intro)
for more details.
