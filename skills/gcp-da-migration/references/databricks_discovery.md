# Databricks Discovery and Metadata Dump

This reference guides Phase 1 of a Databricks-to-GCP migration: discovering a
Databricks account and dumping its metadata, workspace code, and job definitions
to local files under `source/`.

## Contents

-   [1. `dbx-dump` CLI Setup and Invocation](#1-dbx-dump-cli-setup-and-invocation)
-   [2. Discovered Directory Structure](#2-discovered-directory-structure)
-   [3. Step-by-Step Discovery Workflow](#3-step-by-step-discovery-workflow)

## 1. `dbx-dump` CLI Setup and Invocation

Account discovery, access verification, and workspace code, jobs, and metadata
dumping use the bare `dbx-dump` CLI (`dbx-dumper` package) and `gcp-dama-*` CLIs
(`gcp-dama-tools` package).

If `dbx-dump` or a `gcp-dama-*` command returns `command not found`, follow the
`## Tool Bootstrap` instructions in `gcp-da-migration-doctor` to install the
migration CLIs (or run `gcp-da-migration-doctor` to diagnose missing
prerequisites).

Invoke `dbx-dump` directly from the migration project root directory. Always
pass `--non_interactive` and `--log_dir=/tmp/dbx-dumper-logs` so agent runs
never block on interactive prompts or write log files into the migration project
tree:

```bash
dbx-dump [Subcommand] [Options...]
```

> [!TIP] **Combined Dump Execution**: You can pass `--code`, `--metadata`, and
> `--jobs` individually to `dbx-dump dump` or combine them in a single command
> (omitting all three scope flags runs `--code --jobs --metadata` together).

## 2. Discovered Directory Structure

All discovered Databricks artifacts are stored under
`source/[Environment-Name]/databricks/[Account-ID]/` (for example,
`source/production/databricks/7405604966170554`). Note that `dbx-dump` takes
`source/[Environment-Name]/databricks` as its positional output directory
argument and automatically creates the `[Account-ID]` subdirectory inside it:

```text
migration-project/
`-- source
    |-- environments.yaml
    `-- [Environment-Name] (e.g. production)
        |-- instructions.md
        `-- databricks
            `-- [Account-ID]
                |-- databricks-account.json
                |-- dumper-metadata.json
                `-- [Region]
                    |-- metastores
                    |   `-- [Metastore-ID]
                    |       `-- metadata
                    |           |-- catalogs.jsonl
                    |           |-- databases.jsonl
                    |           `-- tables-raw.jsonl
                    `-- workspaces
                        `-- [Workspace-Name]
                            |-- dumper-metadata.json
                            |-- workspace-objects.json
                            |-- jobs_lineage.json
                            |-- metadata
                            |   |-- catalogs.jsonl
                            |   |-- databases.jsonl
                            |   `-- tables-raw.jsonl
                            |-- jobs
                            |   `-- [job-id].json
                            `-- code
                                `-- [Folder-Name]
                                    |-- [Notebook-Name].ipynb
                                    `-- [Code-File].py
```

## 3. Step-by-Step Discovery Workflow

### Step 1: Identify Discovery Environment

Confirm which Databricks environment defined in `source/environments.yaml` the
user wants to discover—typically the reference (`reference: true`) production
environment or its pre-production copy. Its Databricks account ID is the
`accountId` of the target `technology: databricks` entry in the environment's
`systems` list (ask the user which one if the environment lists several).

### Step 2: Validate CLI Profiles and Access

Before starting discovery (and again after `databricks-account.json` is created
or edited), inspect configured profiles using `databricks auth profiles -o json`
and `databricks auth describe --profile <name>` (without `--sensitive`), and
verify that the configured profiles can authenticate and access the target
environment (follow Ground Rule 5 in `SKILL.md`—never read or filter
`~/.databrickscfg` or environment secrets):

> [!IMPORTANT] **Account Console (`accounts.*`) vs. Workspace Profiles in
> `~/.databrickscfg`**: When a user logs into a workspace via
> `databricks auth login --host https://<workspace-host>`, the Databricks CLI
> automatically writes both `workspace_id` and `account_id = <Account-ID>` into
> that workspace profile alongside the workspace `host` (for example,
> `https://adb-<id>.<region>.azuredatabricks.net`). That profile is a
> **workspace** profile, not an Account Console profile (`https://accounts.*`).
>
> -   **If an `accounts.*` profile with Account Admin permissions is
>     configured**: Run `dbx-dump init ... --check` before discovery to verify
>     account-admin access, then run `dbx-dump init` in Step 3.
> -   **If only workspace profiles exist (or Account Admin permissions are
>     unavailable)**: `dbx-dump init` cannot query the Account Console API
>     (`/api/2.0/accounts/...`) before `databricks-account.json` exists. Create
>     or reuse
>     `source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json`
>     first in Step 3, then run `dbx-dump init ... --check` to validate
>     workspace access against that file. `dbx-dump` matches workspace profiles
>     automatically by `host`; there is no `--profile` flag.

```bash
dbx-dump init source/[Environment-Name]/databricks \
    --account=[Account-ID] \
    --check \
    --non_interactive \
    --log_dir=/tmp/dbx-dumper-logs
```

-   **Before account discovery** (when `databricks-account.json` does not exist
    yet): verifies that an account-level (`accounts.*`) profile matching
    `[Account-ID]` exists in `~/.databrickscfg` and has account-admin access to
    list workspaces and metastores.
-   **After account discovery** (when `databricks-account.json` is on disk):
    validates every workspace in scope, checking workspace authentication, admin
    visibility, Unity Catalog visibility against `databricks-account.json`, and
    SQL warehouse availability for `hive_metastore`.

### Step 3: Discover Account Structure (`databricks-account.json`)

Discover the account hierarchy and produce
`source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json`. If
this file already exists, ask the user whether to reuse it or re-run discovery.

1.  Run `dbx-dump init` to discover regions, workspaces, metastores, and linked
    catalogs (when an `accounts.*` account-admin profile is available):

    ```bash
    dbx-dump init source/[Environment-Name]/databricks \
        --account=[Account-ID] \
        --non_interactive \
        --log_dir=/tmp/dbx-dumper-logs
    ```

2.  If `dbx-dump init` fails (for example, due to missing account-admin
    permissions or because `~/.databrickscfg` only contains workspace-host
    profiles), inspect the error message, query the workspace host, metastore
    ID/region, and accessible catalogs via the workspace profile
    (`databricks auth profiles -o json` for `host`,
    `databricks metastores summary --profile <profile> -o json` for
    `metastore_id` and `region`, and
    `databricks catalogs list --profile <profile> -o json` for catalogs—or ask
    the user for any values that cannot be queried), and create
    `source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json`
    using the `databricks-account.json` schema template linked from `SKILL.md`
    (omitting the `hiveMetastore` block if legacy `hive_metastore` is not used).

3.  **Staged Scope Confirmation**: Present the discovered account hierarchy to
    the user in a readable tree format and ask them to confirm or narrow the
    migration scope (for example, removing out-of-scope regions, workspaces, or
    catalogs, or removing `hiveMetastore` if legacy `hive_metastore` tables are
    not needed):

    ```text
    Databricks Account Structure
    ├── **[region-name-1]**
    │   ├── Workspaces: [workspace-1], [workspace-2], [workspace-N]
    │   └── Metastore:  [metastore-id]
    │       └── Catalogs: [catalog-1], [catalog-2], [catalog-M]
    └── **[region-name-2]**
        └── ...
    ```

4.  After creating or editing `databricks-account.json`, validate its schema and
    re-verify workspace access:

    ```bash
    gcp-dama-validate-metadata \
        --type databricks-account.json \
        --file source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json
    dbx-dump init source/[Environment-Name]/databricks \
        --account=[Account-ID] \
        --check \
        --non_interactive \
        --log_dir=/tmp/dbx-dumper-logs
    ```

### Step 4: Dump Workspace Code (`--code`)

Ask the user if they want to dump workspace code. If confirmed, run `dbx-dump
dump --code`:

> [!TIP] **Workspace Path Scoping**: Pass `--base_path=[Workspace-Path]` (for
> example, `--base_path=/Shared/Production/ETL`) to scope the dump to pipeline
> folders instead of crawling `/` (which includes `/Users` scratchpads and
> `/Trash`). You can also filter by `--workspace=[Workspace-1,Workspace-2]` and
> `--region=[Region-1,Region-2]`.

```bash
dbx-dump dump source/[Environment-Name]/databricks \
    --account=[Account-ID] \
    --code \
    --non_interactive \
    --log_dir=/tmp/dbx-dumper-logs
```

Optional flags for `dbx-dump dump --code`:

-   `--base_path=[Workspace-Path]`: Workspace root path to start crawling from
    (default: `/`).
-   `--workspace=[Workspace-1,Workspace-2]`: Comma-separated workspace names to
    dump.
-   `--region=[Region-1,Region-2]`: Comma-separated regions to dump.
-   `--force`: Re-download all code objects, ignoring incremental state in
    `workspace-objects.json`.
-   `--allow_partial`: Continue past preflight access warnings if a subset of
    workspaces cannot be reached.

**Output**:

-   `NOTEBOOK` objects are exported as `.ipynb` under
    `.../workspaces/[Workspace-Name]/code/` and indexed in
    `workspace-objects.json`.
-   `FILE` objects with code extensions (`.py`, `.sql`, `.ipynb`, `.scala`,
    `.r`, `.sh`) are downloaded directly.

### Step 5: Dump Table Schemata (`--metadata`)

Ask the user if they want to dump table schemata. If confirmed, run `dbx-dump
dump --metadata`:

```bash
dbx-dump dump source/[Environment-Name]/databricks \
    --account=[Account-ID] \
    --metadata \
    --non_interactive \
    --log_dir=/tmp/dbx-dumper-logs
```

Optional flags for `dbx-dump dump --metadata`:

-   `--nohive_metastore`: Skip dumping the legacy `hive_metastore` catalog.
-   `--auto_create_warehouse`: **Ask for explicit user confirmation first**
    (billable; requires permission to create SQL warehouses). For workspaces
    whose `hiveMetastore.dumpWarehouseId` is `"auto"` and that have no `RUNNING`
    warehouse, temporarily creates a `2X-Small` SQL warehouse (serverless by
    default, falling back to a VM-backed `PRO` warehouse unless
    `--auto_warehouse_type=serverless` is also passed), reads `hive_metastore`,
    and deletes it. Prefer `--nohive_metastore` (or removing `hiveMetastore`
    from `databricks-account.json`) when legacy `hive_metastore` tables are not
    in scope.
-   `--workspace=[Workspace-1,Workspace-2]`: Comma-separated workspace names to
    dump.
-   `--region=[Region-1,Region-2]`: Comma-separated regions to dump.
-   `--allow_partial`: Continue past preflight access warnings if a subset of
    workspaces or SQL warehouses cannot be reached.

**Output**:

-   **Unity Catalog metadata** is deduplicated per metastore under
    `.../[Region]/metastores/[Metastore-ID]/metadata/` (`catalogs.jsonl`,
    `databases.jsonl`, `tables-raw.jsonl`).
-   **Legacy `hive_metastore` metadata** is written per workspace under
    `.../[Region]/workspaces/[Workspace-Name]/metadata/`.
-   If re-dumping over an older pre-JSONL dump directory that contained nested
    per-table `metadata/<catalog>/<schema>/<table>.{sql,json}` subdirectories,
    list the leftover subdirectories (`find .../metadata -mindepth 1 -type d`),
    show them to the user, and delete them only after the user confirms. Note
    that `gcp-dama-tablemap build` reads only `tables-raw.jsonl` bundles, but
    leftover per-table files can mislead manual or agent inspection.
-   If regions, workspaces, or metastores were removed from
    `databricks-account.json` since an earlier dump, list any leftover
    `.../[Region]/workspaces/*` or `.../[Region]/metastores/*` directories not
    present in `databricks-account.json`, show them to the user, and delete them
    only after the user confirms (otherwise `gcp-dama-tablemap build` will still
    include their `tables-raw.jsonl` bundles).

**Enrich Unity Catalog `tables-raw.jsonl` with Table Tags**:

Because the standard Databricks tables listing API does not return Unity Catalog
table tags, run `gcp-dama-fetch-table-tags` (`table_tags_fetcher.py`) after
dumping table metadata to query `system.information_schema.table_tags` on a SQL
warehouse and attach each table's `"tags"` block to `tables-raw.jsonl`:

```bash
gcp-dama-fetch-table-tags \
    --tables_jsonl source/[Environment-Name]/databricks/[Account-ID]/[Region]/metastores/[Metastore-ID]/metadata/tables-raw.jsonl \
    --profile [Databricks-Profile] \
    --warehouse_id [SQL-Warehouse-ID]
```

### Step 6: Compile Table Mapping Payloads (`gcp-dama-tablemap build`)

After dumping table metadata, compile the offline table mappings using the
`gcp-am-map-tables` skill:

1.  **Ensure `migration/table-mappings/databricks/tables.config.yaml` exists**:
    If no `*.config.yaml` file is present under
    `migration/table-mappings/databricks/`:

    *   First check whether a legacy root `tables.config.yaml` or
        `migration/tables-migration.yaml` already exists. If so, rather than
        scaffolding a new catch-all file over it, follow the legacy-migration
        steps in the `databricks-migration` skill's "Tables mapping" section to
        migrate and validate it into
        `migration/table-mappings/databricks/tables.config.yaml`.
    *   Otherwise, ask the user for the default target GCP project and dataset
        naming convention (for example, `<catalog>_<schema>` or `${schema}`) and
        scaffold `migration/table-mappings/databricks/tables.config.yaml`:

    ```yaml
    type: object_rewriter
    global:
      case:
        database: LOWERCASE
        schema: LOWERCASE
        relation: LOWERCASE
    relation:
      - match:
          databaseRegex: ".*"
        outputName:
          database: "[Target-GCP-Project]"
          schema: "${schema}"
          relation: "${relation}"
        target_architecture: bq_native
        target_format: bigquery
    ```

2.  **Compile mappings into `mappings/`** (from the migration project root):

    ```bash
    gcp-dama-tablemap build --technology databricks
    ```

    This compiles the dump of the reference environment's Databricks system into
    one namespace per Unity Catalog metastore
    (`mappings/databricks/uc-[Metastore-ID]/...`) and one per workspace Hive
    Metastore (`mappings/databricks/hms-ws-[Workspace-Name]/...`, from
    `.../workspaces/[Workspace-Name]/metadata/tables-raw.jsonl`). A dump that
    mixes both needs no extra flags. `mappings/` describes this one environment,
    which the translate skills use.

    > [!WARNING] Do not add `--env` to build another environment into
    > `mappings/`: environments can share a Unity Catalog metastore, and the
    > build replaces each `uc-[Metastore-ID]` namespace it compiles with that
    > environment's tables only. A `--source-dir` must likewise cover complete
    > namespaces.

    The build expects the `dbx-dumper` layout written in the steps above. Hive
    Metastore tables outside `.../workspaces/[Workspace-Name]/metadata/` and
    flat or hand-made dumps are not supported in this version. See the build
    guide of the `gcp-am-map-tables` skill for all build flags and build errors.

3.  **Log to Action Ledger**: Invoke `gcp-am-action-ledger`
    (`--command="log_action"`, `--category="metadata"`,
    `--artifact="migration/table-mappings/databricks/tables.config.yaml"`) to
    record the table mapping rules and compiled `mappings/` directory.

### Step 7: Dump Jobs and Lineage (`--jobs`)

Ask the user if they want to dump jobs and table lineage. If confirmed:

1.  Identify any explicit warehouse IDs configured for the run (`--warehouse` or
    a non-`"auto"` `hiveMetastore.dumpWarehouseId` in
    `databricks-account.json`).
2.  Check each named warehouse's live `state` via `databricks warehouses get
    [SQL-Warehouse-ID] --profile [Databricks-Profile] -o json` (do not run
    `dbx-dump` with `--warehouse=auto` to probe state, because a pinned
    `hiveMetastore.dumpWarehouseId` is still selected and started).
3.  **If any named warehouse is not `RUNNING`, ask for explicit user
    confirmation before running `--jobs`, because querying
    `system.access.table_lineage` will start it and bill the customer.** If the
    user declines, either pass `--warehouse=[Running-Warehouse-ID]` (when
    another `RUNNING` warehouse exists, which overrides
    `hiveMetastore.dumpWarehouseId`) or set that workspace's
    `hiveMetastore.dumpWarehouseId` to `"auto"` before running `--jobs` so job
    definitions are still dumped without starting the stopped warehouse.
4.  Run `dbx-dump dump --jobs`:

```bash
dbx-dump dump source/[Environment-Name]/databricks \
    --account=[Account-ID] \
    --jobs \
    --non_interactive \
    --log_dir=/tmp/dbx-dumper-logs
```

Optional flags for `dbx-dump dump --jobs`:

-   `--warehouse=[SQL-Warehouse-ID]`: Explicit SQL warehouse ID used to query
    `system.access.table_lineage` (automatic `"auto"` selection only picks an
    already-`RUNNING` warehouse and never starts a stopped one):
    -   **Single workspace**: Pass `--warehouse=[SQL-Warehouse-ID]` after
        completing pre-check steps 2–3 above.
    -   **Multiple workspaces**: Set `hiveMetastore.dumpWarehouseId` per
        workspace in `databricks-account.json` (or reuse one already pinned
        there) after completing pre-check steps 2–3 above for each named
        warehouse. Adding a `hiveMetastore` block also enables legacy Hive
        Metastore dumping during `--metadata`, so pass `--nohive_metastore` to
        `dbx-dump dump --metadata` if legacy `hive_metastore` tables are not in
        scope.
-   `--auto_create_warehouse`: **Ask for explicit user confirmation first**
    (billable; requires permission to create SQL warehouses). For workspaces
    using automatic warehouse selection (`hiveMetastore.dumpWarehouseId` set to
    `"auto"` or omitted, and `--warehouse` not set) that have no `RUNNING`
    warehouse, leases and deletes a temporary SQL warehouse (same `2X-Small`
    serverless/`PRO` fallback and `--auto_warehouse_type=serverless` behaviour
    as in Step 5, leased separately from `--metadata`) to query
    `system.access.table_lineage`.

**Output**:

-   Job JSON definitions are written to
    `.../workspaces/[Workspace-Name]/jobs/[job-id].json` with plaintext secrets
    scrubbed to `"<REDACTED_SECRET>"`.
-   Table-to-job lineage is queried from `system.access.table_lineage` (scoped
    to the workspace's `workspace_id` when available) on a SQL warehouse and
    written to `.../workspaces/[Workspace-Name]/jobs_lineage.json` (mapping
    `<table_fqn> -> [<job_id>, ...]`).
-   If `jobs_lineage.json` is `{}` because no SQL warehouse was `RUNNING` or the
    principal lacked `USE CATALOG` / `USE SCHEMA` / `SELECT` on
    `system.access.table_lineage`, `dbx-dump` preserves all job definitions and
    surfaces the exact lineage warning under `1 warning:` / `N warnings:` in
    `==> Results`. Check the `Results` summary warnings before assuming a job
    never ran or lineage lagged, report any lineage warning to the user, and
    offer to re-run `--jobs` with a user-confirmed `--warehouse` or
    `--auto_create_warehouse` (or ask a metastore admin to grant `USE CATALOG`
    on `system`, `USE SCHEMA` on `system.access`, and `SELECT` on
    `system.access.table_lineage`).
-   Runtime table and storage-path lineage rows are also written to
    `.../workspaces/[Workspace-Name]/system_table_lineage.jsonl` for Step 8.

### Step 8: Build the Lineage Graph

After the code dump (and, when run, Step 7), build the account's lineage graph
locally from the dump. It makes no Databricks API calls and starts no SQL
warehouse. It combines the code's static table references, the dumped job
definitions and the runtime lineage of Step 7 across Unity Catalog tables
(shared by the workspaces of a metastore), Hive Metastore tables (one per
workspace) and storage paths. It writes
`source/[Environment-Name]/databricks/[Account-ID]/lineage/` and rewrites each
workspace's `jobs_lineage.json` from the graph:

```bash
gcp-dama-code-lineage run \
    --account-file source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json
```

Rerunning it is cheap: unchanged inputs are skipped. The Phase 2 lineage tools
refresh the graph the same way on every call.
