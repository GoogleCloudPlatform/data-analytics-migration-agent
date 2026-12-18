# Table Mapping Framework: Offline Compilation (build)

## Contents

-   [How It Works](#how-it-works)
-   [CLI Compilation Command](#cli-compilation-command)
-   [Namespace Equivalency Matrix](#namespace-equivalency-matrix)
-   [Configuration Templates & Examples (`*.config.yaml`)](#configuration-templates-examples-configyaml)
-   [Automatic Type Mapping Rules](#automatic-type-mapping-rules)
-   [Automatic Partitioning & Clustering Rules](#automatic-partitioning-clustering-rules)
-   [Generated Columns](#generated-columns)
-   [Diagnostics and Error States](#diagnostics-and-error-states)

This reference guide documents how to compile mapping configurations against
Databricks metadata dumps to generate 1:1 translation payloads.

--------------------------------------------------------------------------------

## How It Works

The `gcp-dama-tablemap build` command acts as the offline compiler. It
recursively crawls the source system's dump for Databricks `tables-raw.jsonl`
metadata bundles (covering both Unity Catalog metastores under
`metastores/{metastore_id}/metadata/tables-raw.jsonl` and workspace-local Hive
metastores under `workspaces/{workspace}/metadata/tables-raw.jsonl`), evaluates
each table record against the matching/casing rules defined in
`migration/table-mappings/{technology}/[{namespace}/]*.config.yaml` (or the
fallback `tables.config.yaml`), and writes one `{table}.yaml` mapping file per
table plus a combined `{namespace}/tables.yaml` bundle (`tables:` list for BQMS
Validation discovery) to:

```
{output_dir}/{technology}/{namespace}/{db}/{schema}/{table}.yaml
{output_dir}/{technology}/{namespace}/tables.yaml
```

-   **Namespace**: derived automatically for a dump in the `dbx-dumper` layout,
    so one default build covers a whole Databricks account, including dumps that
    mix Unity Catalog and Hive Metastore tables:
    -   Unity Catalog records carry a `metastore_id` and go to
        `uc-{metastore_id}`.
    -   Hive Metastore records (catalog `hive_metastore`) read from
        `.../workspaces/{workspace}/metadata/tables-raw.jsonl` go to
        `hms-ws-{workspace}` (`{workspace}` is the directory name).
    -   Other records without a `metastore_id` make the build fail and ask for
        `--namespace`. Pass `--namespace uc-{metastore_id}` together with a
        `--source-dir` limited to that metastore's dump (for example
        `{region}/metastores/{metastore_id}/`).
    -   `--namespace` overrides the namespace of **all** records of the build,
        Unity Catalog ones included. Use it only for records without a
        `metastore_id`, as above.
-   **Supported dumps**: the build expects the `dbx-dumper` layout. Other
    layouts (Hive Metastore records outside
    `.../workspaces/{workspace}/metadata/`, flat or hand-made dumps) are not
    supported in this version; the build fails on Hive Metastore records outside
    that directory.
-   **File names**: `{db}`, `{schema}` and `{table}` are cleaned with the
    BigQuery Migration Service (BQMS) file name rules: lowercase; characters
    outside `[a-z0-9._+-,@]` become `_`; runs of `_` collapse and are trimmed;
    empty names become `file`; a leading `.` becomes `_` (`.tmp` ->
    `_tmp.yaml`). Never derive a table name from a path: the `sourceName` field
    inside the file is the table's identity. Take a mapping's file path (for
    example as an Action Ledger artifact key) from the `path` field of `find`
    instead of deriving it.
-   **Rebuilds**: each namespace found in the dump is replaced as a whole
    (mappings of that namespace missing from the dump are removed); other
    namespaces and technologies are left untouched. `mappings/` describes one
    environment, normally the reference one, which the translate skills read.
    Environments can share a Unity Catalog metastore, so building another
    environment (`--env`) replaces the shared `uc-{metastore_id}` namespaces
    with that environment's tables only; to compile another environment without
    touching `mappings/`, pass a different `--output-dir`. For the same reason,
    a `--source-dir` must cover complete namespaces.
-   **Collisions**: if two tables of a namespace clean to the same file (e.g.
    `My Table` and `MY$TABLE`), the build fails and lists both tables.

## CLI Compilation Command

To compile the Databricks mappings of the reference environment (every Unity
Catalog metastore and workspace Hive Metastore in its dump), run from the
migration project root:

```bash
gcp-dama-tablemap build --technology databricks
```

For Snowflake (`--technology snowflake`), either import pre-generated BQMS
output (`--bqms-output`) or run BQMS metadata translation against a Snowflake
dumper archive/directory:

```bash
# Option A: Import pre-generated BQMS output (no dump required)
gcp-dama-tablemap build --technology snowflake --namespace {org}-{account} --bqms-output {dir_or_gcs_uri}

# Option B: Run BQMS translate-metadata from source/{env}/snowflake/{account}/metadata/ or --dump
gcp-dama-tablemap build --technology snowflake [--dump {zip_or_dir_or_gcs_uri}]
```

If the build fails because records have no `metastore_id`, add
`--namespace uc-{metastore_id}` and a `--source-dir` holding only that
metastore's tables (e.g. `{region}/metastores/{metastore_id}/`) to the same
command.

### Arguments Documentation

-   **`--technology`** (required): The source technology (`databricks` or
    `snowflake`).
-   **`--bqms-output`**: Local directory or `gs://` URI containing BQMS
    `translate-metadata` output (`metadata/config/...`), used with
    `--technology snowflake` when mappings were produced externally.
-   **`--dump`**: Path or `gs://` URI of a Snowflake dumper `.zip` or extracted
    `metadata/` directory, used with `--technology snowflake`. When `--dump` is
    omitted, `build --technology snowflake` looks for a dump (an extracted
    directory or a single `.zip`) under
    `source/{env}/snowflake/{accountId}/metadata/` of the Snowflake system
    selected by `--namespace` (or `--account-id`, or the environment's only
    Snowflake system). With `--bqms-output`, the dump is optional and is used to
    check that every dump table has a mapping; a dump found under `source/` that
    belongs to another account is skipped with a warning, while an explicit
    `--dump` of another account fails the build.
-   **`--project`**, **`--location`**, **`--gcs-base-path`**: Optional BQMS
    overrides for `--technology snowflake` (defaulting to the `bqms` block on
    the development environment in `gcp/environments.yaml`). `--project` must be
    the development environment's `project` or `bqms.project`, `--gcs-base-path`
    must be its `gcsBasePath` or a path below it, and `gcp/environments.yaml`
    with that `bqms` block is required. If `build` refuses an override or
    missing block, stop and ask the user; do not edit `gcp/environments.yaml` to
    get past the check. Each run uploads the staged dump and configs to
    `{gcsBasePath}/tablemap/snowflake/{namespace}/{UTC timestamp}/in/` and BQMS
    writes to `.../out/`; tablemap keeps these objects as the record of the run,
    so give the bucket an Object Lifecycle Management delete rule (for example
    after 30 days) to expire them.
-   **`--env`**: Source environment in `source/environments.yaml` whose dump is
    compiled (default: the reference environment). **Warning**: `mappings/`
    describes one environment; building another one replaces the
    `uc-{metastore_id}` namespaces it shares with the reference environment (see
    Rebuilds above). Combine it with a different `--output-dir`.
-   **`--account-id`**: The account of the `--technology` system in that
    environment; needed only when the environment lists several.
-   **`--source-dir`**: A dump directory to compile instead of
    `source/{env}/{technology}/{account_id}/` (for example in CI). A
    `dbx-dumper` dump contains
    `{region}/metastores/{metastore_id}/metadata/tables-raw.jsonl` and
    `{region}/workspaces/{workspace}/metadata/tables-raw.jsonl`. It must cover
    complete namespaces: every namespace it contains is replaced by the tables
    found under it. Cannot be combined with `--env` / `--account-id`.
-   **`--namespace`**: Namespace for all tables of the build (e.g.
    `uc-{metastore_id}`); overrides the derived namespaces. Needed only for
    records without a `metastore_id`. For Snowflake it is normalized like the
    dump's account (lowercase, `_` as `-`, first host label, e.g. `MYORG_MYACCT`
    becomes `myorg-myacct`) and selects the Snowflake system whose normalized
    `accountId` matches.
-   **`--config-dir`**: Directory containing per-technology and per-namespace
    mapping configuration files: `{config_dir}/{technology}/*.config.yaml`
    (shared across all namespaces of the technology, ordered lexicographically)
    followed by `{config_dir}/{technology}/{namespace}/*.config.yaml` (overrides
    for that namespace). Defaults to `migration/table-mappings/` in the project
    root when any `*.config.yaml` exists under
    `migration/table-mappings/{technology}/`.
-   **`--config`**: Path to a single `tables.config.yaml` file used instead of
    `migration/table-mappings/`. When no `*.config.yaml` files exist under
    `migration/table-mappings/{technology}/`, the build falls back to
    `<project_root>/tables.config.yaml`, or, if that file does not exist, to the
    legacy `migration/tables-migration.yaml`. If a directory path is passed to
    `--config`, it is treated like `--config-dir` (expecting
    `{dir}/{technology}/[{namespace}/]*.config.yaml`). Cannot be combined with
    `--config-dir`.
-   **`--output-dir`**: The root mappings directory (default: `mappings/` in the
    project root). Relative paths are resolved against the current directory.

The project root is `$AGENTIC_MIGRATIONS_ROOT` when set, otherwise the current
directory.

--------------------------------------------------------------------------------

## Namespace Equivalency Matrix

| Hierarchy Level | Databricks / Hive Terminology | BigQuery / GCP Terminology | Config Attribute Name (`*.config.yaml`) |
| :--- | :--- | :--- | :--- |
| **Tier 1 (Top)** | Unity Catalog (`catalog` / Metastore) | GCP Project ID (`project`) | `database` |
| **Tier 2 (Mid)** | Schema / Database (`schema`) | BigQuery Dataset (`dataset`) | `schema` |
| **Tier 3 (Leaf)** | Table / View (`table`) | BigQuery Table / View (`table`) | `relation` |
| **Column** | Column / Field (`column`) | Table Column (`field`) | `attribute` |

> [!WARNING] **BigQuery Dataset Naming and Location Constraints** - **No Hyphens
> Allowed**: Unlike Hive metastore databases or Databricks schemas, BigQuery
> dataset IDs **cannot contain hyphens (`-`)**. You must sanitize hyphenated
> source schema names using underscores (e.g., `sales-raw` -> `sales_raw`) in
> your `outputName` mapping rules or with `global.outputName.schema.replace`
> (`regex: '-'`, `replaceWith: '_'`). - **Case Sensitivity**: BigQuery dataset
> names are case-sensitive in IAM policies and cloud administrative APIs. Using
> `global.outputName.schema.case: LOWERCASE` is strongly recommended to maintain
> consistency across automated pipelines. - **Location Immutability**: BigQuery
> datasets are bound to a specific GCP data residency location (e.g., `US` or
> `us-central1`) at creation time. Ensure all source schemas mapped to the same
> target dataset share identical location requirements.

--------------------------------------------------------------------------------

## Configuration Templates & Examples (`*.config.yaml`)

> [!NOTE] **BQMS Evaluation & Matching Rules** (`gcp-dama-tablemap` follows the
> BQMS output name mapper)
>
> -   **File Order**: shared files under
>     `migration/table-mappings/{technology}/*.config.yaml` (lexicographic
>     order) come first, then namespace files under
>     `migration/table-mappings/{technology}/{namespace}/*.config.yaml`. Rules
>     of all files are merged **per section** in that order.
> -   **Target Name Evaluation Order**:
>     1.  Global name changes apply first to every name: `replace` regexes of
>         `global.outputName.{all,database,schema,relation,attribute}`, then
>         casing (`global.outputName.<object>.case` or `global.case`; `all`
>         first, then the object-specific setting; for the same object a later
>         file wins).
>     2.  Exactly **one** rule then names a table: the last matching `relation`
>         rule; if no `relation` rule matches, the last matching `schema` rule;
>         if none matches either, the last matching `database` rule. Rules of
>         other sections (and earlier rules of the same section) do not combine
>         with it: a `relation` rule that sets only `relation` keeps the
>         database and schema names from step 1, even if a `database` or
>         `schema` rule also matches. Only rules with `outputName`,
>         `biglakeIceberg`, `biglakeHive`, `biglakeDelta`, or the tablemap-only
>         rule-level `case` count (and at most one destination
>         block—`outputName`, `biglakeIceberg`, `biglakeHive`, `biglakeDelta`,
>         or `location`—may be set on a single rule).
>     3.  Name parts that the chosen rule does not set keep their step-1 names.
>         Explicit `outputName` values are not re-cased, and `${database}`,
>         `${schema}`, `${relation}`, `${attribute}` resolve to the step-1
>         names.
>     4.  Columns: the last matching `attribute` rule with `outputName` names
>         the column, on top of the global `attribute` changes.
> -   **Practical Consequence**: for each table, put its whole target name in
>     one section. To override a shared rule for one namespace, add a rule to
>     the **same** section in the namespace file (it comes later, so it wins);
>     to set a project for all tables, use a `relation` rule that sets
>     `database` (a `database:` rule does not apply to tables that a `schema` or
>     `relation` rule names).
> -   **Other Properties**: `type`, `partition`, `clustering`, `external` and
>     the tablemap-only `target_*` fields of **all** matching rules apply, in
>     order (`database`, `schema`, then `relation` rules; later rules win).
> -   **Short-Syntax Match Strings**: `match` (or its BQMS alias `key`) accepts
>     either a dictionary (`database`, `db`, `schema`, `relation`, `attribute`,
>     `uri`, `databaseRegex`/`dbRegex`, `schemaRegex`, `relationRegex`,
>     `attributeRegex`, `uriRegex`, `all: true`) or a dot-separated string whose
>     part count matches the section (`database`: 1 part, `schema`: 2 parts,
>     `relation`: 3 parts, `attribute`: 4 parts; `uri` matches the source
>     table's `storage_location`/`location` URI exactly and `uriRegex` matches
>     it with case-insensitive RE2 `fullmatch`, failing when a table has no
>     storage URI). In any section, `outputName` accepts either a
>     `{database, schema, relation, attribute}` dictionary or a single string
>     that sets only that section's target leaf identifier (e.g.,
>     `match: src_db.raw_schema` with `outputName: clean_schema` in `schema:`).
> -   **Case Sensitivity & Full-String Matching**: All regex match fields
>     (`*Regex`) are unconditionally evaluated case-insensitively using RE2
>     `fullmatch` (do not add `(?i)`, and include leading/trailing wildcards
>     such as `.*_timestamp_.*` to match a substring). Exact match fields and
>     short-syntax match strings are case-sensitive and must match the source
>     identifier casing in the dump.
> -   **External / Iceberg Tables (`external`)**: A `relation` rule may include
>     a BQMS `external:` block with `locations: ["gs://..."]` and
>     `table_format: ICEBERG` (or `format: <FORMAT>`), which populates
>     `targetLocations` and defaults `targetArchitecture: lakehouse_external`
>     and `targetFormat: iceberg` (or the lowercased `format`). A later matching
>     rule can set `external: false` (optionally with
>     `target_architecture: bq_native`) to override an earlier `external:` rule
>     back to a native table.
> -   **Databricks BigLake & Location Extensions (`biglake*`, `location`)**: In
>     Databricks configs, a `relation` rule may alternatively use one of the
>     tablemap-only destination blocks (`biglake*` fields interpolate
>     `${database}`, `${schema}`, `${relation}` from the globally transformed
>     source names, whereas `location.uri` interpolates the original source
>     names; all four are mutually exclusive with `outputName` on the same
>     rule):
>     -   `biglakeIceberg: {catalog, namespace, table}` (`project` is optional,
>         accepted for compatibility, and not written to the compiled mapping):
>         sets `targetName: <catalog>.<namespace>.<table>`,
>         `targetArchitecture: lakehouse_external`, and `targetFormat: iceberg`.
>     -   `biglakeHive: {catalog, database, table}` (`project` is optional,
>         accepted for compatibility, and not written to the compiled mapping):
>         sets `targetName: <catalog>.<database>.<table>`,
>         `targetArchitecture: lakehouse_external`, and `targetFormat: hive`.
>     -   `biglakeDelta: {project, dataset, table}`: sets
>         `targetName: <project>.<dataset>.<table>`,
>         `targetArchitecture: lakehouse_external`, and `targetFormat: delta`.
>     -   `location: {uri}`: sets `targetLocations: [<uri>]` (combine with a
>         separate naming rule when both a target table name and GCS location
>         are needed). A later matching rule with `outputName` or `case`
>         (without `external`) clears the lakehouse `targetArchitecture` /
>         `targetFormat` defaulted by a `biglake*` rule; setting
>         `external: false` clears both defaulted lakehouse properties and
>         `targetLocations` from `location`.
> -   **Snowflake `*.config.yaml` Constraints**: Snowflake config files under
>     `migration/table-mappings/snowflake/[{namespace}/]*.config.yaml` are
>     passed unchanged to BQMS `translate-metadata` (shared files staged as
>     `00-{name}.config.yaml`, namespace files as `10-{name}.config.yaml`; a
>     single `--config` file is staged as `00-{stem}.config.yaml` because BQMS
>     ignores input YAML files without the `.config.yaml` suffix). BQMS
>     validates them, and the build fails if BQMS reports a `ConfigurationError`
>     in `translation_report.csv`. Do **not** include the Databricks-only rule
>     fields `target_architecture`, `target_format`, or `gcs_data_path` (shown
>     in Examples 1 and 3 below) in Snowflake config files; for Iceberg/external
>     tables in Snowflake, use the native BQMS `external:` block
>     (`locations: ["gs://..."]` and `table_format: ICEBERG`). Because BQMS
>     applies these files, follow
>     [Choosing the configuration `type`](#choosing-the-configuration-type):
>     renames (`outputName`) only take effect in
>     `type: experimental_object_rewriter` files.

### Choosing the configuration `type`

BQMS validates each file against the schema named in its `type:` header, so pick
the type by the transformation you need:

-   **`type: object_rewriter`** (GA): table structural properties (`partition`,
    `clustering`, `external`, `temporary`, ...), column data type overrides
    (`attribute` rules with `type`), and `global.case` name casing (BQMS warns
    that it moved to `experimental_object_rewriter`
    `global.outputName.<object>.case`).
-   **`type: experimental_object_rewriter`** (Preview): object renaming and
    redirection (`outputName`), global casing and regex character replacement
    (`global.outputName.{all,database,schema,relation,attribute}` with
    `case: UPPERCASE|LOWERCASE` and `replace: [{regex, replaceWith}]`), and
    global data type conversion (`global.typeConvert`).
-   **Both**: put each category in its own `*.config.yaml` file (for example
    `00-structure.config.yaml` and `10-names.config.yaml`). Putting `outputName`
    in an `object_rewriter` file, or `partition` / `temporary` in an
    `experimental_object_rewriter` file, fails BQMS schema validation (or is
    silently ignored), even though `gcp-dama-tablemap` accepts both.

> [!WARNING] **tablemap-only fields (not BQMS syntax)**: `target_architecture`,
> `target_format`, `gcs_data_path`, `biglakeIceberg`, `biglakeHive`,
> `biglakeDelta`, `location`, `match.uri`, `match.uriRegex`, a rule-level
> `case`, and a list of rules under `global.outputName.<section>` are read only
> by `gcp-dama-tablemap build`. BQMS does not accept them, so keep them out of
> any `*.config.yaml` that BQMS also reads (for example Snowflake configs or SQL
> translation configs); use `external:` and `global.outputName.<object>.case`
> instead.

### Example 1: Standard BigQuery Native Mapping Template

`10-names.config.yaml` (one `relation` rule names the whole table, so the result
is the same in BQMS):

```yaml
type: experimental_object_rewriter
global:
  outputName:
    database:
      case: LOWERCASE
    schema:
      case: LOWERCASE
    relation:
      case: LOWERCASE
  typeConvert:
    timestamp: DATETIME
    char:
      target: string
      precisionAction: DROP
relation:
  - match:
      schema: bronze
    outputName:
      database: <dev-gcp-project>
      schema: bronze
      relation: "${relation}"
```

A namespace that needs another dataset overrides the shared rule with a later
rule of the same section, for example
`migration/table-mappings/databricks/{namespace}/20-names.config.yaml`:

```yaml
type: experimental_object_rewriter
relation:
  - match: src_catalog.bronze.orders
    outputName:
      database: <dev-gcp-project>
      schema: bronze_orders
```

### Example 2: Regex Attribute Matching & Decimal Pre-Widening
This example demonstrates matching all currency amount or price columns
(`.*_amt` or `.*_price`) using clean regular expressions and mapping them to
BigQuery `BIGNUMERIC(38, 9)` while dropping original precision parameters:

`00-types.config.yaml`:

```yaml
type: object_rewriter
attribute:
  - match:
      attributeRegex: ".*(?:_amt|_price)$"
    type: "BIGNUMERIC(38, 9)"
```

`10-type-convert.config.yaml`:

```yaml
type: experimental_object_rewriter
global:
  typeConvert:
    decimal:
      target: BIGNUMERIC
      precisionAction: DROP_PRECISION
```

### Example 3: Legacy 2-Tier Hive Metastore (HMS) Migration & Table Prefixing

When migrating from a legacy 2-tier Hive Metastore (where Unity Catalog catalogs
are not used), source tables default to the `hive_metastore` database. In this
scenario, you must explicitly inject your target GCP Project ID in
`outputName.database` and map 2-tier schemas to 3-tier BigQuery datasets (keep
the `global.outputName` casing of Example 1). `target_architecture` and
`target_format` are tablemap-only; drop them from configs that BQMS also reads:

```yaml
type: experimental_object_rewriter
relation:
  - match:
      database: "hive_metastore"
      schemaRegex: "sales_.*"
    outputName:
      database: "<dev-gcp-project>"
      schema: "dataset_${schema}"
      relation: "stg_${relation}"
    target_architecture: bq_native  # tablemap-only
    target_format: bigquery  # tablemap-only
```

--------------------------------------------------------------------------------

## Automatic Type Mapping Rules

`gcp-dama-tablemap build` automatically translates Spark/Hive source types to
canonical BigQuery types without requiring manual column-level definitions:

| Databricks / Spark Source Type | BigQuery Target Type | Notes / Exceptions |
| :--- | :--- | :--- |
| `bigint`, `int`, `integer`, `smallint`, `tinyint` | `INT64` | All integer primitives |
| `double`, `float` | `FLOAT64` | Floating point types |
| `string`, `char`, `varchar`, `void` | `STRING` | Text string primitives |
| `binary` | `BYTES` | Binary data |
| `boolean` | `BOOL` | Boolean flag |
| `date` | `DATE` | Date without time |
| `timestamp`, `timestamp_ltz` | `TIMESTAMP` | Timestamp with timezone |
| `timestamp_ntz` | `DATETIME` | Timestamp without timezone |
| `decimal(p,s)`, `dec`, `numeric` | `NUMERIC(p,s)` or `BIGNUMERIC(p,s)` | Pre-widened to `BIGNUMERIC` if $p > 38$ or $s > 9$ |
| `variant` | `JSON` | Semi-structured data type |
| `ARRAY<T>` | `ARRAY<T'>` | Recursively mapped element type |
| `MAP<K,V>` | `ARRAY<STRUCT<key K', value V'>>` | Key-value pairs as array of struct |
| `STRUCT<f1:T1, ...>` | `STRUCT<f1 T1', ...>` | Recursively mapped field types |
| `UNIONTYPE<T1, T2>` | `STRUCT<...>` | BQMS-compatible suffixes (`int4_value`, `varchar_value`, `datetime_value`, `json_value`, `struct_value_X`) |

--------------------------------------------------------------------------------

## Automatic Partitioning & Clustering Rules

`gcp-dama-tablemap build` automatically rewrites source `partition_columns` and
`clustering_columns` to comply with BigQuery table constraints:

1.  **Single Partition Column & Type Restriction**: BigQuery supports at most
    **1** partition column, and its mapped target type must be `INT64`, `DATE`,
    `TIMESTAMP`, or `DATETIME`:
    -   If the first partition candidate maps to a supported type, it is kept as
        the sole entry in `targetPartitioningColumns`, and any remaining
        partition columns overflow into clustering.
    -   If the first partition candidate maps to an unsupported type (e.g.,
        `STRING`), `targetPartitioningColumns` is omitted and **all** partition
        candidates overflow into clustering.
2.  **Clustering Overflow, Type Filtering, Deduplication & 4-Column Cap**:
    `targetClusteringColumns` is built in order:
    -   Prepend overflow partition columns ahead of clustering candidates.
    -   Keep only BigQuery-supported clustering types (`INT64`, `BOOL`,
        `NUMERIC`, `BIGNUMERIC`, `STRING`, `DATE`, `TIMESTAMP`, `DATETIME`,
        `GEOGRAPHY`), dropping unsupported types (such as `JSON`, `FLOAT64`, or
        `BYTES`) with a stderr warning.
    -   Remove duplicates (and any column already in
        `targetPartitioningColumns`) and cap the list at **4** columns.
    -   Emit an explicit stderr warning when dropping or demoting source
        partition columns leaves a partitioned source table with no
        `targetPartitioningColumns` (add a supported column via
        `partition.simple.add` if needed).
3.  **Column Rename Remapping**: If any column in `targetPartitioningColumns` or
    `targetClusteringColumns` is renamed by an `attribute` rule, the target
    lists emit the renamed `targetName` (`sourcePartitioningColumns` retains the
    original source names).

### Overriding Partitioning and Clustering in `*.config.yaml`

You can override source partitioning and clustering inside a `relation` rule
block using `partition.simple` and `clustering`:

-   **`add`**: Replaces the source column list with the specified list of source
    column names, which are then evaluated against the BigQuery partitioning and
    clustering type and count constraints above.
-   **`remove`**: Filters out the specified source column names while preserving
    the order of remaining candidates.

```yaml
relation:
  - match:
      schema: bronze
      relation: orders
    partition:
      simple:
        add: ["order_date"]
        remove: ["legacy_part_col"]
    clustering:
      add: ["customer_id", "store_id"]
      remove: ["obsolete_col"]
```

--------------------------------------------------------------------------------

## Generated Columns

Delta generated columns (`col TYPE GENERATED ALWAYS AS (<expr>)`) are stored
physically on Databricks and recomputed on every write; Unity Catalog exposes
the expression as `type_json.metadata["delta.generationExpression"]`. BigQuery
has no equivalent clause, so `gcp-dama-tablemap build` carries the definition in
the mapping and keeps the column physical:

1.  **`columns[].generated`** is emitted with `sourceExpression` (the Spark SQL
    expression verbatim) and `dependsOn` (referenced non-generated source
    columns, in table order). Translating `sourceExpression` to GoogleSQL (using
    BigQuery `targetName` identifiers and session time-zone / whitespace /
    decimal rules) is handled by the `gcp-am-translate-sql` skill.
2.  **Layout is unchanged**: a generated column that is a partition or
    clustering candidate is kept (it is a physical column of a supported type),
    and a stderr `Warning:` names it, because every translated writer must
    compute the column or rows land in BigQuery's `__NULL__` partition.
3.  **No configuration is needed**: there is no `*.config.yaml` option for
    generated columns; tables without them produce byte-identical output.

The DDL, writer-rewrite, and verification rules live in the
`gcp-am-translate-sql` skill's generated column pattern card and in the mapping
payload schema reference.

## Diagnostics and Error States

-   **Missing Source Directory:** The command aborts immediately with exit code
    1 if the `--source-dir` cannot be located.
-   **Conflicting or Empty Config Flags:** Passing both `--config` and
    `--config-dir` exits with code 1
    (`--config cannot be combined with --config-dir`). Passing `--config-dir`
    (or `--config <dir>`) when no `*.config.yaml` files exist under
    `{config_dir}/{technology}/` exits with code 1
    (`No *.config.yaml files found under '...'`).
-   **Legacy Config Ignored:** `Warning: Ignoring '.../tables.config.yaml'
    because *.config.yaml files exist under '...'`. The project has both layouts
    and the build uses only `migration/table-mappings/`. Move the rules of
    `tables.config.yaml` into that directory (or delete it), then rebuild.
-   **Legacy Configuration Path:** `Warning:
    '.../migration/tables-migration.yaml' is a legacy configuration path; move
    its rules into '.../migration/table-mappings/<technology>/'
    (*.config.yaml).` The build used `migration/tables-migration.yaml` as a
    legacy fallback because neither `migration/table-mappings/<technology>/` nor
    root `tables.config.yaml` existed. Migrate the rules into
    `migration/table-mappings/<technology>/tables.config.yaml`.
-   **Schemeless URI Match Pattern:** ``Warning: '...' contains a `match.uri`
    (or `match.uriRegex`) pattern '...' without a URI scheme (e.g. 'dbfs:/').``
    Storage locations include a URI scheme (`dbfs:`, `abfss:`, `s3:`, `gs:`), so
    a schemeless path never matches. Prepend the scheme to `match.uri` (for a
    single table) or use `match.uriRegex` with a scheme and wildcard (for a
    mount or directory prefix).
-   **Namespace Without Config:**
    `Warning: No *.config.yaml files apply to namespace '...'`. In directory
    mode, no shared or namespace file exists for that namespace, so its tables
    keep their source names. Tell the user; add a shared file or
    `{technology}/{namespace}/*.config.yaml` if the tables need mapping.
-   **Invalid YAML/Regex Syntax:** If any `*.config.yaml` (or
    `tables.config.yaml`) file contains syntax errors or a regular expression
    fails RE2 parsing validations, the validator catches it, writes a semantic
    error summary (including the offending file path) to `stderr`, and exits
    with code 1.
-   **Missing `metastore_id`:** `Table '...' (...) has no metastore_id to derive
    a namespace from; pass --namespace.` A non-Hive record has no
    `metastore_id`. Rerun with `--namespace uc-{metastore_id}` and a
    `--source-dir` limited to that metastore (see Namespace above). Nothing is
    written; exit code 1.
-   **Hive Metastore Table Outside the `dbx-dumper` Layout:** `Table '...' (...)
    is a Hive Metastore table outside a <dump>/workspaces/<workspace>/metadata/
    directory. Only dumps in the dbx-dumper layout are supported.` Such dumps
    are not supported in this version; re-dump the workspace with `dbx-dumper`.
    Nothing is written; exit code 1.
-   **File Name Collision:**
    `Tables '...' and '...' both map to '...' after BQMS file name cleaning`.
    Two tables of a namespace clean to the same file; show both to the user and
    resolve it with them (e.g. rename one table in the source). Nothing is
    written; exit code 1.
-   **Snowflake Tables Missing From BQMS Output:** `Snowflake dump tables
    missing from '...' (possible BQMS file name collision): ...`. A dump table
    has no mapping with its `sourceName` (matched case-insensitively, or exactly
    when two dump tables differ only by case). BQMS names each mapping file
    after the cleaned source names, so tables such as `"Orders"` and `"orders"`
    overwrite each other's file (the message lists such groups); `outputName`
    rules do not change the file name. Show the tables to the user and resolve
    it with them (e.g. rename one table in the source). Nothing is written; exit
    code 1. `gcp-dama-tablemap check-snowflake` reports the same collisions
    before a build.
-   **No Tables Found:** `Warning: No tables found in tables-raw.jsonl files
    under '...'; no mappings were changed.` Only files named `tables-raw.jsonl`
    are read; check `--source-dir` or the environment's dump.
