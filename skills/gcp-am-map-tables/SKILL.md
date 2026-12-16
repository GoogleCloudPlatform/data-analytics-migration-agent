---
name: gcp-am-map-tables
description: >-
  Compiles source-to-GCP table mappings (tables.yaml) per source system and
  resolves source tables to their mappings at runtime via the Table Mapping
  CLI. Use when resolving partial table names (find), fetching the tables.yaml
  mapping of a source table (get), compiling Databricks or Snowflake mapping
  rules (build), extracting a Snowflake dumper zip into the project's source
  tree (import-snowflake), or checking Snowflake mappings and dumps
  (check-snowflake). Don't use for executing live SQL queries.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# tablemap

This skill encapsulates the offline compilation and runtime resolution logic for
the Table Mapping Framework.

During code translation, the CLI provides immediate matching and payload
retrieval, allowing you to safely map table schemas without hitting expensive,
slow LLM generation cycles.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Operational Rules

-   Read `../gcp-da-migration/references/warning_propagation.md`.
-   **Fail fast instead of emulating the CLI**: All table mapping operations
    rely on `gcp-dama-tablemap` for deterministic naming, type, and layout
    rules. If the CLI cannot be installed, authenticated, or started, or fails
    with an unrecoverable runtime or service error, stop and report the error to
    the user rather than working around it, emulating it, or authoring compiled
    mapping files by hand. When reporting authentication failures, do not read
    credential files or dump `env`, and redact any token or secret values before
    quoting errors. Escalating a clear error is always better than producing
    improvised mappings that silently diverge from product behavior. If `build`
    runs and exits with a config or argument error, fix the input and rerun per
    `references/build_guide.md`.

## Mappings Layout

`mappings/` in the migration project describes **one** source environment,
normally the reference one (the translate skills read it):

```
mappings/{technology}/{namespace}/{db}/{schema}/{table}.yaml
mappings/{technology}/{namespace}/tables.yaml
```

There is no environment or account level: environments can share a Unity Catalog
metastore, so building another environment replaces the shared
`uc-{metastore_id}` namespaces (see `references/build_guide.md`).

-   **`{technology}`**: `databricks` or `snowflake`.
-   **`{namespace}`**: the metadata namespace the table belongs to:
    `uc-{metastore_id}` for Unity Catalog, `hms-ws-{workspace}` for a
    workspace's Hive Metastore, or the lowercase `{org}-{account}` for
    Snowflake.
-   **`{db}/{schema}/{table}.yaml`**: lowercase names cleaned like BigQuery
    Migration Service output files (full rules in `references/build_guide.md`).
    Never derive a table name from a path: the `sourceName` field inside the
    file is the table's identity.
-   **`tables.yaml`**: combined `tables:` list of all compiled mappings in that
    namespace, consumed by BQMS Validation `run discover --tables-yaml` (`find`
    and `get` ignore it).

## Core CLI Commands

Run `gcp-dama-tablemap` directly from the migration project root (or with
`AGENTIC_MIGRATIONS_ROOT` pointing to it); `mappings/`,
`migration/table-mappings/` (or `tables.config.yaml`), and
`source/environments.yaml` are found relative to that root. If
`gcp-dama-tablemap` returns `command not found`, follow the `## Tool Bootstrap`
instructions in `gcp-da-migration-doctor` to install the migration CLIs (or run
`gcp-da-migration-doctor` to diagnose missing prerequisites).

```bash
# 1. Find mappings whose sourceName ends with a name (prints JSON objects)
gcp-dama-tablemap find {pattern} [--technology {technology}] [--namespace {namespace}]

# 2. Print the tables.yaml mapping of a source table
gcp-dama-tablemap get {fqn} --technology {technology} [--namespace {namespace}]

# 3. Compile the Databricks or Snowflake mappings of the reference environment
gcp-dama-tablemap build --technology {technology}

# 4. Extract a Snowflake dumper zip into source/{env}/snowflake/{account}/metadata/
gcp-dama-tablemap import-snowflake {dumper_zip} [--env {env}]

# 5. Check the reference environment's Snowflake mappings and dumps (exit 1 on FAIL)
gcp-dama-tablemap check-snowflake [--json]
```

## Finding Mappings (find)

`find` compares the pattern with the `sourceName` of every mapping as a
case-insensitive suffix of whole name components (searching `bronze.raw_orders`
matches `agentic_migration_1.bronze.raw_orders`, but substring `raw` returns
`[]`). It prints a JSON array of objects:

```json
[{"technology": "databricks", "namespace": "uc-<metastore-id>",
  "sourceName": "agentic_migration_1.bronze.raw_orders",
  "targetName": "my-project.bronze.raw_orders",
  "path": "mappings/databricks/uc-<metastore-id>/agentic_migration_1/bronze/raw_orders.yaml"}]
```

Use `--technology` and `--namespace` to narrow the search. Quote name parts that
contain dots (`"My.Table"`).

`path` is the mapping file relative to the project root. Use it as the table's
Action Ledger artifact key; never derive the key from the table name.

Shared config files under `migration/table-mappings/{technology}/*.config.yaml`
apply to all namespaces of that technology, while per-namespace overrides can be
placed under `migration/table-mappings/{technology}/{namespace}/*.config.yaml`
(for example to map `hive_metastore.default.*` in two workspaces to distinct
`targetName`s). Check `find` output for repeated `targetName`s and resolve them
with the user before translating.

## Getting a Mapping (get)

`get` requires `--technology` and prints the mapping file unmodified. It matches
the FQN case-insensitively against `sourceName` (if several mappings of a
namespace match, the one with the exact case wins). `--namespace` is optional:
when the FQN exists in several namespaces of the technology, `get` fails and
lists them. A wrong namespace returns another workspace's or metastore's mapping
without an error, so pick it from the code being translated:

-   **Hive Metastore tables** (`hive_metastore.*`): `hms-ws-{workspace}` of the
    workspace that owns the code.
-   **Unity Catalog tables**: `uc-{metastore_id}` of the metastore that
    workspace is attached to (see `databricks-account.json` in the dump).
-   **Snowflake tables**: lowercase `{org}-{account}` (e.g. `myorg-myaccount`)
    of the Snowflake system in `source/environments.yaml`.

## Building Mappings (build)

Run `build --technology databricks` or `build --technology snowflake` (command 3
above) from the project root to compile the reference environment's mappings
(see `source/environments.yaml`) against the mapping configuration in
`migration/table-mappings/{technology}/[{namespace}/]*.config.yaml` (falling
back to `tables.config.yaml` when no directory configs exist):

-   **Databricks (`--technology databricks`)**: compiles `tables-raw.jsonl`
    offline into `uc-{metastore_id}` and `hms-ws-{workspace}` namespaces.
-   **Snowflake (`--technology snowflake`)**: either imports pre-generated BQMS
    mappings or runs BQMS `translate-metadata` against the Snowflake dump in
    `source/{env}/snowflake/{account}/metadata/` using the `bqms` block in
    `gcp/environments.yaml`, and verifies that no dump tables were lost to file
    name collisions (see `references/build_guide.md` for `--bqms-output`,
    `--dump`, and Snowflake `*.config.yaml` constraints). To extract a Snowflake
    dumper zip into `source/{env}/snowflake/{account}/metadata/`, run
    `import-snowflake` (command 4 above); the dump's account must be a Snowflake
    system of `{env}` in `source/environments.yaml`. `check-snowflake`
    (command 5) reports, per Snowflake system, whether
    `mappings/snowflake/{namespace}/` exists, whether a dump of that account is
    present, and which dump tables collide or have no mapping.

Surface any compiler warnings emitted to `stderr` or recorded in compiled
`mappings/` payloads to the calling orchestrator so they are logged under
`--data.warnings` in `gcp-am-action-ledger` (keyed by
`(artifact, category, limitation)` per
`../gcp-da-migration/references/warning_propagation.md`).

Read **`references/build_guide.md`** before a build that uses another
environment or account, `--source-dir`, `--dump`, `--bqms-output`,
`--namespace`, `--config-dir` or non-default paths; when a build fails (for
example on records without `metastore_id`, on Hive Metastore tables outside
`workspaces/{workspace}/metadata/`, or on a file name collision); and when
authoring `*.config.yaml` rules (including type mapping and
partitioning/clustering overflow rules). Read **`references/payload_schema.md`**
when inspecting the fields, column types, or partitioning/clustering of a
compiled `tables.yaml` payload.

## Upgrading Projects with `mappings/config/`

Projects built by older versions of the CLI have `mappings/config/...`, which
`find` and `get` ignore (`find` prints `[]`). If `mappings/config/` exists,
rebuild with `build --technology databricks` (command 3 above). Action Ledger
history recorded before the upgrade is keyed on the old artifact
`mappings/config/[Catalog-Name]/[Schema-Name]/[Table-Name].yaml`; when you query
a table's history, query that key as well as the new `path` from `find`.
