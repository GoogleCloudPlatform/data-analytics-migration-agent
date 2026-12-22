# Databricks Discovery and Metadata Dump

This reference guides Phase 1 of a Databricks-to-GCP migration: discovering a
Databricks account and dumping its metadata, workspace code, and job definitions
to local files under `source/`.

## Contents

-   [1. `dbx-dump` CLI Setup and Invocation](#1-dbx-dump-cli-setup-and-invocation)
-   [2. Discovered Directory Structure](#2-discovered-directory-structure)
-   [3. Step-by-Step Discovery Workflow](#3-step-by-step-discovery-workflow)
    -   [Step 1: Identify Discovery Environment and Track](#step-1-identify-discovery-environment-and-track)
    -   [Step 1A: Admin-Run Production Discovery Handoff (Track A)](#step-1a-admin-run-production-discovery-handoff-track-a)
    -   [Step 2: Validate CLI Profiles and Access (Track B)](#step-2-validate-cli-profiles-and-access-track-b-development-only)
    -   [Step 3: Discover Account Structure (Track B)](#step-3-discover-account-structure-databricks-accountjson-track-b-development-only)
    -   [Step 4: Dump Workspace Code (Track B)](#step-4-dump-workspace-code---code-track-b-development-only)
    -   [Step 5: Dump Table Schemata (Track B)](#step-5-dump-table-schemata---metadata-track-b-development-only)
    -   [Step 6: Compile Table Mapping Payloads (Reference Environment)](#step-6-compile-table-mapping-payloads-gcp-dama-tablemap-build-reference-environment)
    -   [Step 7: Dump Jobs and Lineage (Track B)](#step-7-dump-jobs-and-lineage---jobs-track-b-development-only)
    -   [Step 8: Build or Refresh the Lineage Graph (Tracks A and B)](#step-8-build-or-refresh-the-lineage-graph-tracks-a-and-b)

## 1. `dbx-dump` CLI Setup and Invocation

Account discovery, access verification, and workspace code, jobs, and metadata
dumping use the bare `dbx-dump` CLI (`dbx-dumper` package) and `gcp-dama-*` CLIs
(`gcp-dama-tools` package). Run `dbx-dump` from the agent session **only**
against the development environment (Track B; see `environments.md` §2). For
every other environment, a customer Databricks administrator runs `dbx-dump`
outside the agent session and hands off the reviewed export (Track A).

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

### Step 1: Identify Discovery Environment and Track

Confirm which Databricks environment defined in `source/environments.yaml` the
user wants to discover—typically the reference (`reference: true`) production
environment or a dedicated development (`development: true`) environment. Its
Databricks account ID is the `accountId` of the target `technology: databricks`
entry in the environment's `systems` list (ask the user which one if the
environment lists several).

Choose the discovery track from the environment's flags (`environments.md` §2):

-   **Track A — Every environment except the development environment
    (production, `reference: true`, QA, staging): Admin-Run Offline Handoff.**
    Complete discovery requires Account Admin and Workspace Admin permissions
    because Databricks silently filters workspace objects, jobs, and catalogs
    for non-admins. Do **not** run `dbx-dump`, expect Account Admin or Workspace
    Admin credentials, or run `gcp-dama-fetch-table-tags` against this
    environment from the agent session. Follow **Step 1A** below, skip Steps 2–5
    and Step 7, then run **Step 8** (offline lineage graph) and, for the
    `reference: true` environment, **Step 6** (table mappings).
-   **Track B — Dedicated Development / Sandbox (`development: true` and not
    `reference: true`): Agent-Run Discovery.** Proceed to **Steps 2–8** using
    only the development workspace profile. Never configure a production profile
    or any Account Console (`accounts.*`) profile on the agent workstation.

Every Databricks environment in `source/environments.yaml` needs its own
`databricks-account.json`, even when only the reference environment's assets are
dumped: `gcp-am-prepare-test-data` Databricks loads and
`gcp-dama-cross-env-runner` refuse to run until the development environment has
one (Track B, Steps 2–3) and every other Databricks environment has one (from
its administrator, Track A), because they check that no non-development account
file lists the development workspace host.

### Step 1A: Admin-Run Production Discovery Handoff (Track A)

#### 1. Collect and Review the Export on an Isolated Admin Host

If `source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json`
and the requested dump files are already on disk, skip to sub-step 2 (Ingest and
Validate) below.

Otherwise, present the following instructions to the user so a Databricks
administrator can run them on a **separate machine** (never copying production
credentials onto the agent workstation):

1.  Verify credentials (writes nothing):
    `dbx-dump init <dump-dir> --account=[Account-ID] --check`
2.  Discover the account topology into
    `<dump-dir>/[Account-ID]/databricks-account.json`:
    `dbx-dump init <dump-dir> --account=[Account-ID]`
3.  Review and narrow `<dump-dir>/[Account-ID]/databricks-account.json` (remove
    out-of-scope regions, workspaces, catalogs, or unused `hiveMetastore`
    blocks).
4.  Dump code, metadata, and jobs, optionally narrowing the scope with
    `--base_path`, `--workspace`, `--region`, or `--nohive_metastore`:
    `dbx-dump dump <dump-dir> --account=[Account-ID] --code --metadata --jobs`

Include these operational notes in the handoff message:

-   **Workspace-only administrators:** Steps 1–2 need an Account Console
    (`accounts.*`) profile. An administrator who has only workspace profiles
    skips them, creates `<dump-dir>/[Account-ID]/databricks-account.json` from
    the `databricks-account.json` schema template linked from `SKILL.md`
    (include the template in the handoff message), filling it in with
    `databricks metastores summary --profile <admin-workspace-profile> -o json`
    for the metastore ID and region and
    `databricks catalogs list --profile <admin-workspace-profile> -o json` for
    catalogs, and runs `dbx-dump init <dump-dir> --account=[Account-ID] --check`
    to validate workspace access against that file before step 4.
-   **Warehouse usage and billing:** Default `"auto"` warehouse selection picks
    only an already-`RUNNING` SQL warehouse. Passing an explicit stopped
    warehouse ID starts it, and passing `--auto_create_warehouse` creates and
    deletes a temporary billable `2X-Small` SQL warehouse (requiring warehouse
    creation permissions). Pass `--nohive_metastore` when legacy
    `hive_metastore` is out of scope. Runtime job lineage also needs
    `USE CATALOG` on `system`, `USE SCHEMA` on `system.access`, and `SELECT` on
    `system.access.table_lineage`; without them, `jobs_lineage.json` is `{}` and
    `dbx-dump` reports a warning.
-   **Optional Unity Catalog table and column tags:** Because the tables listing
    API omits tags, if table or column tags are needed, the administrator also
    runs `gcp-dama-fetch-table-tags` on the admin host before the review. It
    needs `gcp-dama-tools` and the `databricks` CLI, `--profile` must be a
    workspace profile attached to that metastore (an Account Console profile
    fails), and it submits SQL to `--warehouse_id` directly, starting a stopped
    warehouse, so pass an already-`RUNNING` warehouse. For column tags, the
    profile must also read the governed tags (the Tag Policies API or `SELECT`
    on `system.tags.governed_tags`); otherwise only table tags are written, with
    a warning (details in Step 5):

    ```bash
    gcp-dama-fetch-table-tags \
        --tables_jsonl <dump-dir>/[Account-ID]/[Region]/metastores/[Metastore-ID]/metadata/tables-raw.jsonl \
        --profile <admin-workspace-profile> \
        --warehouse_id <running-sql-warehouse-id>
    ```

-   **Review before transfer:** `dbx-dump` never writes `~/.databrickscfg` into
    the output, strips notebook cell outputs, and scrubs known plaintext secrets
    in job definitions to `"<REDACTED_SECRET>"`. Because notebook source code,
    table properties, or unmatched secret patterns can still hold sensitive
    values, review the output directory before sharing.

-   **Destination path:** Copy the reviewed `[Account-ID]` directory into
    `source/[Environment-Name]/databricks/[Account-ID]/` without symlinks,
    special files, or any `lineage/` directory created on the admin host:

    ```bash
    rsync -rt --no-links --exclude='/lineage/' \
        <handoff-dir>/[Account-ID]/ \
        source/[Environment-Name]/databricks/[Account-ID]/
    ```

    If the export came from a read-only mount or archive, run
    `chmod -R u+rwX source/[Environment-Name]/databricks/[Account-ID]/` so
    `gcp-dama-code-lineage` can rewrite `jobs_lineage.json`. Keep `profile`
    omitted on that environment in `source/environments.yaml`.

**STOP** after presenting these instructions: end the turn and wait until the
user confirms that the reviewed dump is in
`source/[Environment-Name]/databricks/[Account-ID]/`. Do not create
`databricks-account.json` yourself or validate files that are not there yet.

#### 2. Ingest and Validate the Reviewed Dump

Once the dump is in place (without calling `dbx-dump` against production):

1.  Validate `databricks-account.json`:

    ```bash
    gcp-dama-validate-metadata \
        --type databricks-account.json \
        --file source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json
    ```

2.  Verify expected outputs exist for each requested scope:
    `dumper-metadata.json`, `workspace-objects.json`, and `code/` (code);
    `tables-raw.jsonl` under `metastores/[Metastore-ID]/metadata/` and/or
    `workspaces/[Workspace-Name]/metadata/` (metadata); and `jobs/` plus
    `jobs_lineage.json` (jobs/lineage; `system_table_lineage.jsonl` is only
    present when a workspace-scoped SQL warehouse query of
    `system.access.table_lineage` succeeded). If any `dumper-metadata.json` sets
    `"partial": true`, surface its `notes` as warnings.

3.  Check for leftover pre-JSONL nested `metadata/*/` subdirectories or
    `[Region]`, `[Region]/workspaces/*`, and `[Region]/metastores/*` directories
    not present in `databricks-account.json`; list them and delete only after
    user confirmation so `gcp-dama-tablemap build` does not include stale
    `tables-raw.jsonl` bundles. Ask the administrator to delete them from
    `<dump-dir>` too, or the next refresh copies them back.

4.  Run **Step 8** (offline lineage graph) when any workspace in scope has a
    `code/` directory, and **Step 6** (table mappings) for the `reference: true`
    environment. The two steps don't depend on each other.

#### 3. Incremental Refresh When New Code or Metadata Is Dumped

When production notebooks, jobs, or schemas change after the initial handoff:

1.  Ask the administrator to refresh the dump on the admin host, in this order:
    1.  Make any scope change in the admin host's `databricks-account.json` (the
        sync below overwrites the local copy), and delete the directories of
        regions, workspaces, or metastores that left the scope from `<dump-dir>`
        (`dbx-dump` does not prune them). Do not re-run `dbx-dump init` unless
        resetting manual edits to `databricks-account.json`.
    2.  Re-run `dbx-dump dump` against the same `<dump-dir>`. It downloads only
        new or modified notebooks and files via `workspace-objects.json`,
        removes code deleted in Databricks, and rewrites metadata and job
        definitions, but it keeps the `jobs/[job-id].json` files of deleted
        jobs: if jobs were deleted, clear each workspace's `jobs/` directory
        before re-running with `--jobs`.
    3.  Re-run `gcp-dama-fetch-table-tags` if table or column tags are used.
    4.  Review the updated dump, then hand off the **complete**
        `<dump-dir>/[Account-ID]/` directory, never only the changed files or a
        partial scope.
2.  Preview the sync, which preserves modification times, skips symlinks and
    special files, deletes local files that are gone from the handoff, and keeps
    `lineage/` and any separately staged ADF dump:

    ```bash
    rsync -rtv --no-links --delete --dry-run \
        --exclude='/lineage/' --exclude='/adf_dump*' --exclude='/adf_export_*.zip' \
        <handoff-dir>/[Account-ID]/ \
        source/[Environment-Name]/databricks/[Account-ID]/
    ```

    Show the user the files that the preview would delete or overwrite and wait
    for explicit confirmation, then re-run the same command without `--dry-run`.
    If the handoff came from a read-only mount or archive, run
    `chmod -R u+rwX source/[Environment-Name]/databricks/[Account-ID]/`.
3.  Re-validate `databricks-account.json` and check `dumper-metadata.json` for
    `"partial": true` as in sub-step 2.
4.  Re-run **Step 8** without `--resume` (S0 skips files whose modification time
    did not change, and S1 skips unchanged content hashes). If a region,
    workspace, metastore, or ADF dump left the scope, delete `lineage/` first so
    Step 8 rebuilds it cleanly. Re-run **Step 6** whenever table metadata
    changed, after deleting the `mappings/databricks/` namespace of any
    metastore or workspace that left the scope.

### Step 2: Validate CLI Profiles and Access (Track B: Development Only)

Skip this step for Track A. For the development environment, before starting
discovery (and again after `databricks-account.json` is created or edited),
inspect configured profiles using `databricks auth profiles -o json` and
`databricks auth describe --profile <name>` (without `--sensitive`), confirm the
matching profile targets the development workspace (never production), and
verify that it can authenticate (follow Ground Rule 5 in `SKILL.md`—never read
or filter `~/.databrickscfg` or environment secrets):

> [!IMPORTANT] **Workspace Profiles Only (No Account Console Profiles)**: When a
> user logs into a workspace via
> `databricks auth login --host https://<workspace-host>`, the Databricks CLI
> automatically writes both `workspace_id` and `account_id = <Account-ID>` into
> that workspace profile alongside the workspace `host` (for example,
> `https://adb-<id>.<region>.azuredatabricks.net`). That profile is a
> **workspace** profile, not an Account Console profile (`https://accounts.*`).
>
> -   **Never configure an Account Console (`accounts.*`) profile on the agent
>     workstation**, even for a development account: an account profile reaches
>     every workspace in the account, which often includes production. If
>     `databricks auth profiles -o json` lists an `accounts.*` host, stop before
>     running `dbx-dump` (which would use it automatically) and ask the user to
>     remove it.
> -   **Use the workspace-only path**: without an Account Console profile,
>     `dbx-dump init` cannot query the Account Console API
>     (`/api/2.0/accounts/...`), so create or reuse
>     `source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json`
>     in Step 3 first, then run `dbx-dump init ... --check` to validate
>     workspace access against that file. `dbx-dump` matches workspace profiles
>     automatically by `host`; there is no `--profile` flag.

Once `databricks-account.json` is on disk, verify access:

```bash
dbx-dump init source/[Environment-Name]/databricks \
    --account=[Account-ID] \
    --check \
    --non_interactive \
    --log_dir=/tmp/dbx-dumper-logs
```

This validates every workspace in scope, checking workspace authentication,
admin visibility, Unity Catalog visibility against `databricks-account.json`,
and SQL warehouse availability for `hive_metastore`.

### Step 3: Discover Account Structure (`databricks-account.json`) (Track B: Development Only)

Skip this step for Track A. Produce
`source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json` for
the development account through the workspace-only path. If this file already
exists, ask the user whether to reuse it or recreate it.

1.  Query the workspace host, metastore ID and region, and accessible catalogs
    through the development workspace profile
    (`databricks auth profiles -o json` for `host`,
    `databricks metastores summary --profile <profile> -o json` for
    `metastore_id` and `region`, and
    `databricks catalogs list --profile <profile> -o json` for catalogs), ask
    the user for any values that cannot be queried, and create the file from the
    `databricks-account.json` schema template linked from `SKILL.md` (omitting
    the `hiveMetastore` block if legacy `hive_metastore` is not used).

2.  **Staged Scope Confirmation**: Present the discovered account hierarchy to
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

3.  After creating or editing `databricks-account.json`, validate its schema and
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

### Step 4: Dump Workspace Code (`--code`) (Track B: Development Only)

Skip this step for Track A. Ask the user if they want to dump development
workspace code. If confirmed, run `dbx-dump dump --code`:

> [!TIP] **Workspace Path Scoping**: Pass `--base_path=[Workspace-Path]` (for
> example, `--base_path=/Shared/ETL`) to scope the dump to pipeline folders
> instead of crawling `/` (which includes `/Users` scratchpads and `/Trash`).
> You can also filter by `--workspace=[Workspace-1,Workspace-2]` and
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

### Step 5: Dump Table Schemata (`--metadata`) (Track B: Development Only)

Skip this step for Track A. Ask the user if they want to dump development table
schemata. If confirmed, run `dbx-dump dump --metadata`:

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
    `.../[Region]`, `.../[Region]/workspaces/*`, or `.../[Region]/metastores/*`
    directories not present in `databricks-account.json`, show them to the user,
    and delete them only after the user confirms (otherwise
    `gcp-dama-tablemap build` will still include their `tables-raw.jsonl`
    bundles). Then delete `lineage/` before Step 8, and the dropped namespaces
    in `mappings/databricks/` before Step 6, as in Step 1A.3.

**Enrich Unity Catalog `tables-raw.jsonl` with Table and Column Tags (Track B
Only)**:

Because the standard Databricks tables listing API returns neither Unity Catalog
table tags nor column tags, run `gcp-dama-fetch-table-tags`
(`table_tags_fetcher.py`) after dumping development table metadata. It queries
`system.information_schema.table_tags` and
`system.information_schema.column_tags` on a development SQL warehouse and
attaches each table's `"tags"` block, and each column's `"tags"` block inside
`"columns"`, to `tables-raw.jsonl` (for Track A, the administrator runs this on
the admin host in Step 1A before handoff). It submits SQL to `--warehouse_id`
directly and starts a stopped warehouse, so check the warehouse `state` first as
in Step 7 and pass a `RUNNING` warehouse, or get explicit user confirmation
before starting one:

```bash
gcp-dama-fetch-table-tags \
    --tables_jsonl source/[Environment-Name]/databricks/[Account-ID]/[Region]/metastores/[Metastore-ID]/metadata/tables-raw.jsonl \
    --profile [Development-Workspace-Profile] \
    --warehouse_id [SQL-Warehouse-ID]
```

-   Column tags keep only non-governed metadata tags, which
    `gcp-dama-tablemap build` writes into BigQuery column descriptions. Governed
    tags (tag policies, and the Databricks system tags `system.*`, `class.*`,
    `sap.*` and `ai.*`) are dropped: they belong to the governance and access
    policy migration. The command reads the governed tag keys from the Tag
    Policies API (`GET /api/2.1/tag-policies`), or from
    `system.tags.governed_tags` when the profile cannot call that API.
-   If neither source can be read, the command still writes table tags but
    leaves column tags unchanged and warns. Give the profile access to the Tag
    Policies API or `SELECT` on `system.tags.governed_tags`, then run it again.
-   A catalog whose tag query returns no rows (the profile may lack privileges
    on it) keeps the table or column tags of an earlier run, with a warning.
    Column tags that are kept still lose every key that is now governed.

### Step 6: Compile Table Mapping Payloads (`gcp-dama-tablemap build`) (Reference Environment)

After ingesting or dumping table metadata (and whenever table metadata is
refreshed), compile the offline table mappings using the `gcp-am-map-tables`
skill. `mappings/` describes the `reference: true` environment: run this step
for the reference environment's dump (Track A), and skip it on Track B when
`source/environments.yaml` has a `reference: true` environment. Only in a
development-only project with no `reference: true` environment, compile the
development dump by adding `--env [Environment-Name]` to the build below.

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

    > [!WARNING] In a project with a `reference: true` environment, do not add
    > `--env` to build another environment into `mappings/`: environments can
    > share a Unity Catalog metastore, and the build replaces each
    > `uc-[Metastore-ID]` namespace it compiles with that environment's tables
    > only. A `--source-dir` must likewise cover complete namespaces.

    The build only replaces the namespaces it still compiles: when a metastore
    or workspace leaves the scope, delete its
    `mappings/databricks/uc-[Metastore-ID]/` or
    `mappings/databricks/hms-ws-[Workspace-Name]/` directory before rebuilding.

    The build expects the `dbx-dumper` layout written in the steps above. Hive
    Metastore tables outside `.../workspaces/[Workspace-Name]/metadata/` and
    flat or hand-made dumps are not supported in this version. See the build
    guide of the `gcp-am-map-tables` skill for all build flags and build errors.

3.  **Log to Action Ledger**: Invoke `gcp-am-action-ledger`
    (`--command="log_action"`, `--category="metadata"`,
    `--artifact="migration/table-mappings/databricks/tables.config.yaml"`) to
    record the table mapping rules and compiled `mappings/` directory.

### Step 7: Dump Jobs and Lineage (`--jobs`) (Track B: Development Only)

Skip this step for Track A. Ask the user if they want to dump development jobs
and table lineage. If confirmed:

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
    `.../workspaces/[Workspace-Name]/system_table_lineage.jsonl` for Step 8 when
    the workspace-scoped SQL lineage query succeeds.

### Step 8: Build or Refresh the Lineage Graph (Tracks A and B)

After the initial dump or Track A handoff—and **whenever updated code, jobs, or
metadata are dumped or synced**—build or refresh the account's lineage graph
locally from the dump. Skip this step when no workspace in scope has a `code/`
directory (for example, after a metadata-only dump): `gcp-dama-code-lineage run`
then exits with `No dumped workspace with code`. It makes no Databricks API
calls and starts no SQL warehouse. It runs stages S0–S4 over the code's static
table references, the dumped job definitions, any adjacent ADF dump
(`adf_dump/`, `adf_dump.zip`, or a single `adf_export_*.zip`), and any runtime
lineage dumped with `--jobs` across Unity Catalog tables (shared by the
workspaces of a metastore), Hive Metastore tables (one per workspace), and
storage paths. It writes
`source/[Environment-Name]/databricks/[Account-ID]/lineage/` (including
`.dump_digest`) and rewrites each workspace's `jobs_lineage.json` from the
graph:

```bash
gcp-dama-code-lineage run \
    --account-file source/[Environment-Name]/databricks/[Account-ID]/databricks-account.json
```

Rerunning it is incremental: S0 skips files whose modification time did not
change (preserve or update mtimes when copying refreshed dumps, and exclude
`lineage/` when deleting removed files), and S1 skips unchanged content hashes.
Pass `--resume` only to finish an interrupted run on the same, unchanged dump:
after an updated dump is synced, `--resume` runs no stage (or skips S0) yet
still stamps `.dump_digest`, so Phase 2 tools would treat the stale graph as
current. If a region, workspace, metastore, or ADF dump left the scope, or an
earlier lineage store was created with an older ADF dump reader or before an S0
extractor-version upgrade, delete `lineage/` and rerun cleanly. The Phase 2
lineage tools also check `.dump_digest` and refresh the graph automatically when
inputs change.
