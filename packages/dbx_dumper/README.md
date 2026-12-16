# dbx-dumper

Dumps the structure and contents of a Databricks account into a directory tree:
account topology, workspace notebooks and files, Unity Catalog table metadata,
and job definitions with table lineage.

It is a standalone, installable tool with no Google dependencies, so it can be
handed to a customer to run inside their own environment against their own
credentials. Nothing is uploaded anywhere; the output is a local directory.

This package is licensed under the Apache License, Version 2.0 (see `LICENSE`);
see the [Support Policy](https://github.com/GoogleCloudPlatform/data-analytics-migration-agent/blob/main/SUPPORT.md) for support channels and eligibility. It uses the Databricks SDK
against your own Databricks account. The SDK and Databricks services are
separate third-party offerings, subject to their own terms.

## Install

Install the wheel into a virtual environment of its own. With
[uv](https://docs.astral.sh/uv/):

```shell
uv venv ~/dbx-dumper/venv --python 3.11
uv pip install --python ~/dbx-dumper/venv/bin/python \
  dbx_dumper-0.1.5-py3-none-any.whl
~/dbx-dumper/venv/bin/dbx-dump --help
```

or with the standard library alone, if `uv` is not available:

```shell
python3 -m venv ~/dbx-dumper/venv
~/dbx-dumper/venv/bin/pip install dbx_dumper-0.1.5-py3-none-any.whl
~/dbx-dumper/venv/bin/dbx-dump --help
```

For a local checkout, either `uv pip install -e .` or `pip install -e .`.

## Authentication

Credentials are read from `~/.databrickscfg` (override with `--config_file`) or
from the `DATABRICKS_*` environment variables.

A profile is treated as an **account** profile if its host starts with
`accounts.` (or if it has an `account_id` key and no workspace host); a profile
with a workspace host is a **workspace** profile even when it also carries
`account_id` (as written automatically by `databricks auth login`). Workspace
profiles are matched to workspaces by host, so the profile name does not matter.

There are two ways to set this up, and both are supported.

### One profile per workspace

The long-standing arrangement: an account profile to discover the account, and
one workspace profile for each workspace you want to dump.

```ini
[ACCOUNT]
host       = https://accounts.azuredatabricks.net/
account_id = 00000000-0000-0000-0000-000000000000
client_id  = ...

[PROD]
host  = https://adb-1234567890123456.7.azuredatabricks.net/
token = ...
```

### One service principal for everything

An account-level service principal's OAuth credentials are exchanged for a token
scoped to whichever host they are sent to, so the same `client_id` and
`client_secret` reach the account API *and* every workspace the principal has
been added to. That means one stanza is enough:

```ini
[ACCOUNT]
host          = https://accounts.azuredatabricks.net/
account_id    = 00000000-0000-0000-0000-000000000000
client_id     = 11111111-1111-1111-1111-111111111111
client_secret = <client-secret>
```

or no file at all:

```shell
export DATABRICKS_HOST=https://accounts.azuredatabricks.net/
export DATABRICKS_ACCOUNT_ID=00000000-0000-0000-0000-000000000000
export DATABRICKS_CLIENT_ID=11111111-1111-1111-1111-111111111111
export DATABRICKS_CLIENT_SECRET=<client-secret>
```

A workspace with no profile of its own then borrows the account credential. The
two setups mix freely: a workspace that *does* have its own profile keeps using
it, so adding a service principal to an existing config changes nothing for the
workspaces already covered.

Borrowing only happens when the account credential is host-independent — OAuth
machine-to-machine, which is the service principal case. A personal access token
is minted by one workspace and means nothing at another, and a browser login
(`auth_type = databricks-cli`) caches a token per host, so neither is ever
presented to a host it was not issued for.

### What the credentials need to be able to do

A workspace that cannot be read completely **fails the run before anything is
dumped**, rather than being skipped with a warning. See
[Access checks](#access-checks).

## Usage

A dump happens in two steps (`init` and `dump`), so that you get a chance to
decide what is worth downloading before anything large is downloaded.

**1. Discover the account (`init`).**

```shell
dbx-dump init ~/dbx-dump --account=00000000-0000-0000-0000-000000000000
```

It writes `~/dbx-dump/<account-id>/databricks-account.json`: every region,
workspace, metastore and catalog the account can see.

```json
{
  "northcentralus": {
    "metastores": {
      "00000000-0000-0000-0000-000000000001": {
        "catalogs": {
          "analytics_catalog": {}
        }
      }
    },
    "workspaces": {
      "prod-workspace-1": {
        "host": "https://adb-1234567890123456.7.azuredatabricks.net",
        "linkedCatalogs": {
          "00000000-0000-0000-0000-000000000001": [
            "analytics_catalog"
          ]
        },
        "hiveMetastore": {
          "name": "hive_metastore",
          "dumpWarehouseId": "auto"
        }
      }
    }
  }
}
```

`metastores` and `linkedCatalogs` are Unity Catalog only. The legacy
`hive_metastore` is not a Unity catalog and is not owned by a metastore: it is
workspace-local, unshared, and reachable only over SQL, so it gets its own
`hiveMetastore` block on the workspace. That block is written from knowledge
rather than discovery, because no API will confirm it exists — see below. A
workspace known to have no Hive Metastore has **no `hiveMetastore` key at all**,
rather than a null one.

`dumpWarehouseId` defaults to `"auto"`: the dumper selects an already-running
warehouse and will never start a stopped one. Replace it with an explicit ID to
pin the choice or allow starting a stopped warehouse.

The file records **decisions, not observations**. SQL warehouses are
deliberately absent from it: a warehouse's `state` is stale the moment it is
written, and choosing one on a day-old listing means preferring a "running"
warehouse that has since stopped. Discovery does not list them at all — it has
no use for the answer, and asking costs a call per workspace. The dump stage
reads the live listing instead, and `"auto"` means you never need an ID in the
first place. If you do pin one and it is not usable, the access check names the
ones that are:

```
prod-workspace-1: warehouse wh-typo is not usable in this workspace;
available: 0123456789abcdef (Serverless Starter Warehouse, STOPPED)
```

**2. Edit that file** if you want less than all of it. Delete regions,
workspaces or catalogs you do not care about, delete a `hiveMetastore` block to
skip that workspace's Hive Metastore, and fill in its `dumpWarehouseId` if you
care which warehouse it is read on. Nothing in step 3 rewrites the file, so your
edits decide what gets dumped.

**3. Dump the contents (`dump`).** Once the structure is there, run `dump` to
dump code, metadata and jobs.

```shell
dbx-dump dump ~/dbx-dump --account=00000000-0000-0000-0000-000000000000
```

Step 3 refuses to run if step 1 (`init`) has not happened, rather than silently
discovering an account structure you never had the chance to edit. It also
strictly validates `databricks-account.json` for JSON syntax and schema
structure before proceeding. Repeating step 1 over an edited file with `dbx-dump
init` warns that it is overwriting the file and discarding edits.

To check credentials without dumping anything:

```shell
dbx-dump init ~/dbx-dump --account=00000000-0000-0000-0000-000000000000 --check
```

## What to dump

| Mode / Flag | Writes |
| :--- | :--- |
| `init` | `databricks-account.json` |
| `dump` | code, metadata and jobs (default when no scope flags are passed) |
| `--check` | nothing; verifies the profiles and their tokens |
| `--code` | `code/**`, `workspace-objects.json` (notebooks and code files: `.py`, `.sql`, `.ipynb`, `.scala`, `.r`, `.sh`) |
| `--metadata` | `metadata/` — the Java-compatible metadata bundle, per workspace **and** per metastore |
| `--jobs` | `jobs/<job_id>.json`, `jobs_lineage.json` |

In `dump` mode, scope flags can be combined and always run in the order above.
`--check` needs only `~/.databrickscfg`; the other three need the account
structure from step 1.

`--metadata` writes the same set of files the Java OSS dumper
(`dwh-migration-dumper`, connector `databricks`) puts in its zip, so a dump from
this tool and a dump from that one are interchangeable downstream:

```
metadata/
  catalogs.jsonl                one record per catalog
  databases.jsonl               one record per schema
  tables-raw.jsonl              one record per table, including its columns
  compilerworks-format.txt      the literal string `databricks`
  compilerworks-metadata.yaml   format, timestamp and product block
  compilerworks-version.txt     what produced the dump
  compilerworks-arguments.txt   how it was invoked
```

It writes that bundle in **two places**, and each record goes to exactly one of
them, because the things it dumps have two different owners:

| Where | What is in it |
| :--- | :--- |
| `<region>/metastores/<id>/metadata/` | **Unity Catalog**: one metastore, unioned over every workspace in the run attached to it. |
| `<region>/workspaces/<ws>/metadata/` | **That workspace's own legacy `hive_metastore`**, and nothing else. |

A Unity Catalog metastore is regional and is shared by every workspace assigned
to it, so its catalogs are not owned by any one of them — which is what
`databricks-account.json` has always said, and what the tree says too. The
legacy `hive_metastore` is the opposite: workspace-local, unshared, and not
owned by a metastore. Two workspaces on one metastore have two unrelated Hive
Metastores.

Unity Catalog used to be written at both levels. A catalog visible from three
workspaces was then on disk four times, and anything that read the tree whole
counted its tables four times over. The levels partition the records now:
concatenate every `tables-raw.jsonl` under an account and each table appears
once.

Two consequences worth knowing:

*   A **Unity-Catalog-only workspace** — or any run with `--nohive_metastore` —
    gets an empty workspace bundle: all seven files, no records. That is the
    workspace honestly owning nothing, not a failed dump. Its tables are under
    `metastores/`.
*   Catalog records no longer carry `accessible_in_current_workspace` or
    `browse_only`. Those describe the workspace doing the asking rather than the
    catalog, so they are not facts about the shared metastore that now owns the
    record. Which workspace is linked to which catalogs is in
    `databricks-account.json`.

The metastore bundle also describes **what this run saw**. Narrowing a run with
`--workspace` narrows the union, so the bundle it writes is only as wide as the
workspaces in scope. The contributing workspaces are listed in
`compilerworks-arguments.txt`, so a narrow bundle can be recognised as one.

Records are otherwise written exactly as the API returned them — nothing is
filtered out — so `tables-raw.jsonl` carries the full Unity Catalog payload per
table.

Most of this comes from the Unity Catalog REST API and needs no SQL warehouse.
The exception is the legacy `hive_metastore` catalog, which that API does not
return at all: it can only be read by running `SHOW`/`DESCRIBE` on a warehouse.

That blind spot is total, not partial. `GET /api/2.1/unity-catalog/catalogs`
omits `hive_metastore` even with `include_browse=true`, and asking for it by
name answers `Catalog 'hive_metastore' does not exist.` — in workspaces where it
demonstrably exists and holds tables.

One signal does work, and it is free. `GET
/api/2.0/settings/types/disable_legacy_access/names/default` returns the
workspace's **Disable legacy access** setting, and turning that on is what
removes `hive_metastore` from the workspace. So step 1:

*   writes a `hiveMetastore` block when the setting is `false`, or when it
    cannot be read at all;
*   omits it when the setting is `true`, because there is genuinely nothing
    there.

Only positive evidence withdraws the block — a workspace whose setting is
missing or unreadable keeps it, and step 3 finds out by asking.

> [!NOTE] Reading that setting needs **workspace admin** — as do complete `code`
> and `jobs` stages, since workspace objects and jobs are ACL-filtered per item.
> A principal that is demonstrably not a workspace admin therefore fails the
> access check rather than dumping whatever subset it happens to be able to see.
> `--verbose` prints which of the three answers each workspace gave.

A workspace can lack a Hive Metastore for three different reasons, and this
setting covers all of them: an admin turned **Disable legacy access** on, the
account has `disable_legacy_features` set, or the workspace is new enough to
have been provisioned Unity-Catalog-only.

Reading it costs real warehouse time, so:

*   `--nohive_metastore` skips it everywhere; deleting a workspace's
    `hiveMetastore` block skips it for that workspace only.
*   The warehouse is chosen per workspace, because warehouse IDs are scoped to a
    workspace. Precedence is `--warehouse`, then that workspace's
    `hiveMetastore.dumpWarehouseId`, then one from the workspace's live
    warehouse listing. Both named sources accept `"auto"`, which is the default
    written into the file and means "select an already-RUNNING warehouse".
    Automatic selection will never start a stopped warehouse; to allow starting
    a stopped warehouse, you must explicitly configure its ID in `--warehouse`
    or `hiveMetastore.dumpWarehouseId`.
*   The listing is read fresh at dump time rather than taken from the account
    file, so whether a warehouse is running or stopped is decided on its
    current live state.
*   Naming a warehouse that belongs to a different workspace is an error, not a
    statement sent off to fail.
*   A workspace with no running warehouse under `"auto"` (or no warehouse at
    all) is reported as an error by preflight before any extraction begins —
    unless `--auto_create_warehouse` is given (see below).
*   Starting an explicitly configured stopped warehouse is reported with a
    warning rather than done quietly, and the warehouse actually used is printed
    before the first statement runs.
*   Its tables appear in `tables-raw.jsonl`, and — **unlike the Java dumper** —
    `hive_metastore` is also declared in `catalogs.jsonl` and its schemas in
    `databases.jsonl`. Java writes the tables and neither of the other two, so a
    consumer walking catalogs → databases → tables never reaches them. Those
    synthesized records carry only what is actually known (`name`, `full_name`,
    `catalog_type: "HIVE_METASTORE"`, `securable_type`); a legacy metastore has
    no owner, timestamps or securable IDs to report.

When one account has several workspaces on the same metastore, the shared
catalogs are fetched once and reused, rather than once per workspace. Every
workspace still gets a complete, self-contained bundle, and so does the
metastore. `--nodedupe` turns this off; it changes how many times the API is
called, not what ends up in the tree.

### Temporary warehouses

`--auto_create_warehouse` fills one gap: selection is `"auto"` and the workspace
has no `RUNNING` warehouse when reading the Hive Metastore (`--metadata`) or
querying `system.access.table_lineage` (`--jobs`). Instead of failing (or
leaving `jobs_lineage.json` empty), each SQL stage leases a temporary warehouse,
runs its SQL read, and deletes it before returning. A running warehouse is still
preferred, an explicit ID still wins, and a customer's stopped warehouse is
still never started. Per-workspace warehouse pinning stays in
`hiveMetastore.dumpWarehouseId`; deleting the `hiveMetastore` block opts the
workspace out of the Hive Metastore read only (omit `--jobs` as well to skip SQL
lineage queries).

*   The request is serverless, `2X-Small`, one cluster, auto-stop 10 minutes,
    named `google-dbx-dumper-tmp-<UTC timestamp>-<random>-<workspace>` and
    tagged `google-dbx-dumper=ephemeral` plus a per-run tag. Size is irrelevant
    to catalog statements, which wait on the metastore, not on compute.
    `--auto_warehouse_type`, `--auto_warehouse_size`,
    `--auto_warehouse_auto_stop_mins`, `--auto_warehouse_start_timeout_s` and
    `--auto_warehouse_max_concurrent` (how many workspaces dumped in parallel
    may hold one at once; default 4) tune it and are rejected without
    `--auto_create_warehouse`.
*   A defaulted serverless request that the workspace refuses because serverless
    is not enabled, supported or available is retried once as PRO, with a
    warning. A refusal for any other reason (quota, policy, limits) is reported
    as is, and an explicit `--auto_warehouse_type=serverless` never falls back.
*   The create call is **never retried blindly**: it is not idempotent, and the
    Databricks SDK itself repeats a POST that timed out. Every failed create
    therefore looks the run's unique name up first and adopts what it finds;
    only a transient failure that left nothing behind is posted again, at most
    three times in all.
*   Startup is polled until `RUNNING`; a warehouse that stops instead reports
    Databricks' `health.failure_reason`, with a hint for the usual Azure causes
    (vCPU quota, VNet egress, Standard tier, missing entitlement).
*   Deletion runs however the read ends, including Ctrl-C and `SIGTERM` (which
    the CLI turns into the same unwinding): the first one tells every workspace
    to stop, and each deletes its warehouse before the tool exits. A second
    Ctrl-C or `SIGTERM` quits at once without waiting, and can leave a warehouse
    running until it stops itself. It removes every warehouse carrying
    the run's unique name, which also catches a duplicate left by the SDK's own
    retry. A failed delete is a warning, printed at once, that names the
    leftover, not a failure: the metadata is already read. Only warehouses
    created by this process are ever deleted; there is no sweep for leftovers
    of earlier runs.
*   Preflight lists the workspaces that will get one (`willCreateWarehouse` in
    the JSON report) and never creates anything itself; `--dry_run` creates
    nothing either. Creating one needs workspace admin or the
    `allow-cluster-create` entitlement, so a principal known not to be an admin
    gets a finding saying the create may be refused.
*   `compilerworks-arguments.txt` records the temporary warehouse's ID like any
    other; it no longer exists by the time the bundle is read.

## Access checks

Everything above assumes the credentials can read what they were pointed at. The
awkward part is that Databricks mostly does not say when they cannot:

*   Unity Catalog list APIs are **privilege-filtered**. A principal with no
    grants gets `200 []`, not `403`. An empty catalog listing and an account
    with no catalogs are the same response.
*   Notebook and job listings are **ACL-filtered per object**. A non-admin
    principal reads the subset it was granted and the stage reports success.

Each of those produces a dump that is quietly incomplete, which is worse than
one that failed: it is the one that gets handed downstream and believed. So
access is checked up front, for every workspace in scope, before anything is
written:

| Check | What it compares |
| :--- | :--- |
| `credential` | A credential resolves for the workspace's host at all. |
| `authentication` | It is accepted by that workspace. |
| `admin` | The principal is a workspace admin. |
| `catalogs` | The catalogs the **account API** attributes to the workspace against the catalogs the **workspace credential** can see. |
| `warehouse` | A usable SQL warehouse exists, when `hive_metastore` is in scope. |

The `catalogs` check is the one that matters. The account file was written with
account-admin rights and records what the metastore holds; the workspace listing
is filtered by that credential's grants. Anything in the first and not the
second is a catalog the dump would have silently omitted, and it is reported by
name along with the grant that fixes it.

Every workspace is checked even after one fails, so the whole list of grants to
request arrives in one pass rather than one re-run at a time. The output is
meant to be forwardable to a Databricks administrator as-is.

"In scope" is `databricks-account.json` as you left it. Deleting an entry is the
supported way to say "not that one", which is what makes failing on the rest
reasonable rather than obstructive.

Two escape hatches:

*   `--check` runs the checks and writes nothing. Before discovery has ever run
    there is no scope to validate, so it falls back to proving the account
    credential works and says so.
*   `--allow_partial` downgrades the gate to a warning and dumps what is
    reachable. Workspaces that failed the check are excluded, and reported as
    skipped on every stage rather than dropped from the summary.

> [!WARNING] `--allow_partial` produces a bundle that is incomplete in ways
> nothing downstream can detect. Prefer granting the access.

One thing is deliberately **not** checked: table-level legacy ACLs in
`hive_metastore`. Proving `DESCRIBE` works means starting a SQL warehouse, and
billing the customer for what was presented as a validation step is its own kind
of surprise. Warehouse *reachability* is checked; statement success stays a
runtime concern.

## Flags

| Flag | Default | Meaning |
| :--- | :--- | :--- |
| `--account` | required | Account to dump. Matched against profile names and `account_id` values. |
| `--check` | `false` | Only verify that the credentials work. |
| `--allow_partial` | `false` | Dump what the credentials can reach instead of stopping when the access check finds a gap. Produces a knowingly incomplete bundle. |
| `--code` | `false` | Notebooks, queries and workspace code files. |
| `--metadata` | `false` | Catalog, schema and table metadata. |
| `--jobs` | `false` | Job definitions and table lineage (queried from `system.access.table_lineage` over SQL). |
| `--workspace` | `all` | Workspace names. |
| `--region` | `all` | Regions. |
| `--base_path` | `/` | Workspace path to start the code dump from. |
| `--hive_metastore` | `true` | Dump the legacy `hive_metastore` catalog over SQL. `--nohive_metastore` to skip. |
| `--warehouse` | `auto` | SQL warehouse for `hive_metastore` and job lineage, or `auto` to choose one. A named warehouse must belong to the workspace being dumped, so on a multi-workspace run set each workspace's `hiveMetastore.dumpWarehouseId` instead. |
| `--dedupe` | `true` | Fetch a catalog shared by several workspaces once. `--nodedupe` to re-fetch. |
| `--config_file` | SDK default | Path to the Databricks config file. |
| `--dry_run` | `false` | Print the plan and exit without writing. |
| `--force` | `false` | Re-download everything, ignoring incremental state. |
| `--non_interactive` | `false` | Never prompt, even on a terminal. |
| `--json` | `false` | Emit results as JSON on stdout. Implies `--non_interactive`. |
| `--log_file` | `true` | Also write the output to a timestamped file in `DIR/logs/`, readable by you only. Created once the run starts, so a declined prompt, `--dry_run` or `--check` leaves none. `--nolog_file` to skip. |
| `--color` | `auto` | `auto`, `always` or `never`. `auto` colours terminal output unless `NO_COLOR` is set. The log file is never coloured. |
| `--verbosity` | `0` | `-1` warnings only, `0` normal, `1` debug. |
| `--max_concurrency` | `4` | Parallel API calls per workspace. |
| `--max_parallel_workspaces` | `8` | Workspaces dumped at the same time. See [Performance](#performance). |
| `--retries` | `5` | Retries per request on 429/5xx. |
| `--backoff_base_s` | `1.0` | Initial backoff delay. |
| `--backoff_max_s` | `60.0` | Maximum backoff delay. |
| `--timeout_s` | `60` | Per-request timeout. |

`--account`, `--workspace` and `--region` accept a comma-separated list and may
be repeated.

`--auto_create_warehouse` (default off) and its `--auto_warehouse_*` tuning
flags are described in [Temporary warehouses](#temporary-warehouses).

### Performance

Databricks rate-limits its APIs per workspace, so the dump runs several
workspaces at once: up to `--max_parallel_workspaces` (default 8) workspaces,
each making up to `--max_concurrency` (default 4) requests in parallel. Each
workspace goes through code, metadata and jobs in turn, and the metastore
bundles are written once every workspace has finished. A Unity Catalog catalog
or Hive Metastore shared by workspaces being dumped at the same moment is still
read only once.

Log lines from different workspaces interleave; every line carries its
`[account / region / workspace]`. Press Ctrl-C **once** to stop: running
workspaces finish their current request and delete any temporary SQL warehouse
before the tool exits. A second Ctrl-C quits immediately and can leave a
temporary warehouse running until it stops itself.

Exit codes: `0` success, `1` something failed, `2` configuration or installation
problem, `130` interrupted or aborted at the prompt.

## Output layout

```
<output_dir>/
  logs/
    dbx-dumper-<time>.log         copy of each run's output (--nolog_file)
  <account-id>/
    dumper-metadata.json          identity and provenance
    databricks-account.json       the account topology
    <region>/
      workspaces/
        <workspace-name>/
          dumper-metadata.json
          workspace-objects.json  incremental download state
          code/...                notebooks (.ipynb) and files
          jobs/<job-id>.json
          jobs_lineage.json
          metadata/               this workspace's own legacy
            catalogs.jsonl        hive_metastore, and nothing else
            databases.jsonl
            tables-raw.jsonl
            compilerworks-format.txt
            compilerworks-metadata.yaml
            compilerworks-version.txt
            compilerworks-arguments.txt
      metastores/
        <metastore-id>/
          metadata/               one Unity Catalog metastore, unioned
            catalogs.jsonl        over the workspaces attached to it
            databases.jsonl
            tables-raw.jsonl
            compilerworks-format.txt
            compilerworks-metadata.yaml
            compilerworks-version.txt
            compilerworks-arguments.txt
```

`workspaces/` and `metastores/` are siblings because that is what they are in
`databricks-account.json`: a region contains both, and neither owns the other. A
workspace is attached to a metastore; it does not contain one.

Both `metadata/` directories hold the full set of Java connector files, so
either can be handed downstream on its own. They do not overlap: a Unity Catalog
table is written under `metastores/` and nowhere else, and a `hive_metastore`
table under its workspace and nowhere else. A workspace with no Hive Metastore
has an empty bundle rather than a copy of its metastore's.

Catalogs, schemas and tables do not get directories. They are records inside
`metadata/`, which holds exactly what the Java connector puts in its zip and
nothing else — `code/` and `jobs/` are this tool's own and stay outside it.

Notebooks under `code/` are source only: cell outputs and run state (execution
counts, run timestamps, Structured Streaming progress, the raw result rows
Databricks keeps in cell metadata) are stripped from every exported notebook and
workspace `.ipynb` file before it is written. Cell sources, titles, widgets and
dashboards are kept, so a stripped notebook imports back into Databricks
unchanged apart from its outputs.

Directory names are for humans. Identity lives in `dumper-metadata.json`, so
renaming an account or workspace directory does not cause a re-dump into a
second directory — the existing one is recognised and reused.

`databricks-account.json` uses a schema shared with other tooling and is not
changed by this tool.

## Re-running

Re-running is the normal case and is safe:

*   Notebooks and files are re-downloaded only when their `modified_at` changed,
    or the local copy is missing. Use `--force` to override, e.g. to strip
    outputs from notebooks dumped by a version that kept them.
*   Objects deleted remotely are removed locally and untracked.
*   Metadata and jobs are rewritten each run; they are small.

## Development

```shell
python -m pytest tests -q
python -m build -o dist/
```

The package is structured so that everything except `dbx_dumper/client.py` is
testable without `databricks-sdk` installed. `ports.py` declares the protocols
the dumpers talk to, `client.py` implements them over the SDK, and
`testing/fakes.py` implements them in memory. Only `client.py` may import
`databricks.sdk`.
