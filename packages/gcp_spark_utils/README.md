# `gcp_spark_utils` Python library

Provides the Databricks Emulation Layer for GCP:

-   Drop-in replacement for Databricks `dbutils` (`fs`, `widgets`, `notebook`,
    `jobs.taskValues`, `secrets`).
-   URI mapping functions (`GcpUtilsMapper`).
-   Secrets management and scope mapping (`GcpUtilsSecrets`,
    `GcpUtilsSecretsMappings`).

## Implicit Initialization

When `GCP_SPARK_UTILS_AUTO_INIT` is set to `1` (or `true`, `yes`, `on`),
`gcp-spark-utils` registers a lazy proxy at `builtins.dbutils` on Python
startup: through `gcp_spark_utils_autoload.pth` when the package is installed in
`site-packages`, or through the root `sitecustomize.py` when Dataproc gets
`--py-files gcp_spark_utils.zip`. Without the variable, both startup hooks do
nothing, so other Python processes in the same environment aren't affected.

-   With the variable set, no boilerplate imports or initialization blocks are
    needed in migrated scripts or notebooks. On Dataproc, set it for the driver
    with `spark.dataproc.driverEnv.GCP_SPARK_UTILS_AUTO_INIT=1` and for the
    executors with `spark.executorEnv.GCP_SPARK_UTILS_AUTO_INIT=1`.
-   Startup imports only `gcp_spark_utils.dbutils`, which needs nothing beyond
    the Python standard library. The other submodules, `SparkSession` discovery,
    and mapping loads wait until `dbutils.<attr>` is first accessed.
-   Pre-existing `builtins.dbutils` objects are never overwritten.
-   The root `sitecustomize.py` of `gcp_spark_utils.zip` always runs the
    `sitecustomize` module that the runtime image provides.
-   Startup binds the `gcp_spark_utils` package that is on `sys.path` at that
    moment. Copies added later are ignored, for example ones added with
    `SparkContext.addPyFile`, with `spark.submit.pyFiles` in a running kernel,
    with `sys.path.insert`, or placed next to the script.
-   Without the variable (for example in unit tests, static linters, or
    notebooks without startup hooks), use `from gcp_spark_utils import dbutils`
    or `gcp_spark_utils.api.GcpUtils()`.
-   `builtins.dbutils` and `from gcp_spark_utils import dbutils` share one
    `GcpUtils` object per process, created on first use. Its mappings load once,
    so to make the next `dbutils.<attr>` access read the configuration again
    without a restart, for example in a long-running notebook kernel or between
    tests, call `gcp_spark_utils.dbutils.reset_dbutils()`. Objects obtained
    before the reset, such as `m = dbutils.mapper`, keep the old configuration.

## Runtime Configuration

Filesystem and secret mappings load once, on the first filesystem or secret
lookup, from these settings:

Setting   | Environment variable              | Spark property
:-------- | :-------------------------------- | :-------------
File URI  | `GCP_SPARK_UTILS_FS_MAPPINGS_URI` | `spark.gcp_spark_utils.fs_mappings_uri`
Region    | `GCP_SPARK_UTILS_REGION`          | `spark.gcp_spark_utils.region`
Workspace | `GCP_SPARK_UTILS_WORKSPACE`       | `spark.gcp_spark_utils.workspace`

For each setting, the environment variable takes precedence over the Spark
property. Besides the `spark.gcp_spark_utils.*` property, `gcp_spark_utils` also
reads the environment variable's name under `spark.dataproc.driverEnv.`,
`spark.kubernetes.driverEnv.`, `spark.executorEnv.`, and
`spark.yarn.appMasterEnv.`.

If no file URI is configured, `gcp_spark_utils` falls back to a staged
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
    `spark.dataproc.driverEnv.GCP_SPARK_UTILS_FS_MAPPINGS_URI`), or call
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
    `gcp_spark_utils.mapper_spark`. Version 0.1.10 used the first match in
    lookups.

### Path rules

`GcpUtilsMapper.gcp_from_dbx_path`, and with it every `dbutils.fs` call, rejects
a path that has a `..` segment or `::` (chained fsspec URIs) with a `ValueError`
that names the path. The check also covers `gs://` paths, which are otherwise
returned unchanged, and runs before any filesystem access. Names that only
contain dots, such as `..x` or `a..b`, are allowed. Paths aren't
percent-decoded.

## Spark Filesystem Configuration

`gcp_spark_utils.mapper_spark` and `gcp-spark-utils-mapper-cli` turn the
filesystem mappings into Spark properties for Hadoop ViewFS (`source_mount`) and
RouterFileSystem (`source_uri`).

-   Paths that no mapping covers fail. `enable_fallback_mappings=True` (or
    `--enable_fallbacks`) adds catch-all rules that send them to the local
    filesystem (`file:///`) of the driver and executors instead, where reads can
    return unrelated local files and writes are lost with the node.
-   The generated properties don't set
    `spark.hadoop.routerfs.default.fs.<scheme>` yet. RouterFileSystem fails to
    initialize without it
    (`No default filesystem configurations were specified`), so `source_uri`
    mappings need it added for each routed scheme.
-   Mappings are checked before they become Spark properties: a `source_mount`
    must be `/mnt/<name>` with segments of letters, digits, `.`, `_` and `-`
    that don't start with `.`; RouterFileSystem routes only the `abfs`, `abfss`,
    `adl`, `dbfs`, `s3`, `wasb` and `wasbs` schemes; and no field may contain a
    control character, a backslash or `${`. Other mappings raise a `ValueError`.

## Task Values

`dbutils.jobs.taskValues` stores each value as JSON at
`<base>/<dag_id>/<run_id>/task_values/<task_key>/<key>.json`. The base comes
from `TASK_VALUES_BUCKET` (or `MIGRATION_STATE_BUCKET`): a bucket name or a
`gs://` URI, or `memory://` to keep values in the process, for example in tests.
Other URI schemes, `::` (fsspec URI chaining) in the base or a segment, and path
segments that start with `.` raise a `ValueError`. Reads stop at the 48 KiB
limit that writes enforce.

## Secrets

`dbutils.secrets.get(scope, key)` reads one of these secrets and never falls
back to the secrets of another scope or project:

1.  If a mapping covers the scope or the key (`add_mapping`,
    `add_scope_mapping`, or `secret_mappings` in the mapping file), only the
    secret it names.
2.  Otherwise `<scope>_<key>`, then `<scope>-<key>`, in the default project
    (`GOOGLE_CLOUD_PROJECT` or `GCP_PROJECT`), or `<key>` when the scope is
    empty.

A secret that doesn't exist, or that the caller may not read, moves the lookup
to the next name; other Secret Manager errors are raised. To read unprefixed
secrets or secrets in another project, map the scope, for example with
`add_scope_mapping('my-scope', target_project='my-project')`.

As on Databricks, secret values that `get` and `getBytes` return are replaced
with `[REDACTED]` in later standard output, standard error and log records.
Values shorter than 4 characters aren't masked. This guards against printing a
secret by accident and isn't a security boundary: transformed values, values
split across writes, and output that bypasses Python streams and logging (such
as JVM logs or subprocesses) aren't masked.

## Notebooks

`dbutils.notebook.run` runs a child notebook or script in the same process.

-   Module search includes the child's folder only while it runs and only in the
    context that runs it; `sys.path` doesn't change, and new threads or nested
    children don't search its folder. Modules the child imports enter
    process-global `sys.modules` for the duration of the run and are removed
    when the child finishes.
-   A child found in a zip archive is extracted together with the `.py` files
    beside it, up to 256 files and 64 MiB uncompressed, in chunks that keep
    memory use small. Archives exceeding those limits, unsafe member paths, and
    members compressed with a method other than stored or deflated raise a
    `ValueError` before anything is written.

## Changes in 0.1.12

-   The startup hooks run only when `GCP_SPARK_UTILS_AUTO_INIT` opts in
    (previously, unless it opted out).
-   Spark properties from `mapper_spark` no longer send unmapped paths to the
    local filesystem unless fallbacks are enabled, and unsafe mappings raise a
    `ValueError`.
-   `gcp_from_dbx_path` rejects `..` segments, also between backslashes, and
    `::`.
-   Task values accept only `gs://` and `memory://` bases, reject `::`, and stop
    reading at 48 KiB.
-   Secret lookups no longer fall back to unprefixed secrets, to a project named
    like the scope, or past an explicit mapping, and they raise Secret Manager
    errors other than not found and permission denied. Secret values are masked
    in output.
-   `dbutils.notebook.run` limits archive extraction and no longer changes
    `sys.path`.

This package is licensed under the Apache License, Version 2.0 (see `LICENSE`);
see the
[Support Policy](https://github.com/GoogleCloudPlatform/data-analytics-migration-agent/blob/main/SUPPORT.md)
for support channels and eligibility.

See
[BigQuery Migration Service documentation](https://cloud.google.com/bigquery/docs/migration-intro)
for more details.
