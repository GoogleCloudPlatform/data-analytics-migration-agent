# Migration Artifact Layout

This file defines where migration skills write plans, reports, and temporary
files, how they name them, and how reports carry results forward between runs.
Other skills use the same canonical paths and refer here for the naming, reuse,
and carry-forward rules. If you customize the layout in your copy of the skills,
change this file and the paths in the skills that refer to it together.

## Contents

-   [Locations](#locations)
-   [Placeholders](#placeholders)
-   [Deriving the Pipeline Slug](#deriving-the-pipeline-slug)
-   [Migration Plans](#migration-plans)
-   [Migration Reports](#migration-reports)
-   [Temporary Files](#temporary-files)

## Locations

All paths are relative to the migration project root
(`<MIGRATION_PROJECT_ROOT_DIR>`).

| Artifact | Path | Lifetime |
| :--- | :--- | :--- |
| Migration plan | `migration/docs/<scope>/<slug>.plan.md` | Kept |
| Migration report | `migration/docs/<scope>/<slug>.report.md` | Kept |
| Cloud Composer Airflow DAG | `gcp/composer/dags/<dag_id>.py` | Kept |
| Translated workspace code | `gcp/code/<workspace>/...` | Kept |
| Intermediate files | `.tmp/<scope>/<slug>/...` | Temporary |

"Kept" files are committed to version control. Intermediate files are
regenerable and git-ignored, for example the DAG skeleton
`.tmp/<scope>/<slug>/dag_skeleton_<job_id>.json`.

Never write plans or reports to the project root, `migration/` directly,
`migration/plans/`, or `reports/`, and never save Airflow DAGs under
`gcp/code/<workspace>/dags/`.

## Placeholders

-   **`<scope>`**: The source container that owns the pipeline, normalized with
    the same rules as the slug (step 3 below). For Databricks, normalize the
    workspace name recorded in `migration/workspaces-migration.json`
    (`source.name`), so `Workspace 1` becomes `workspace_1`. For other sources,
    normalize the equivalent container name (for example the Azure Data Factory
    name). A pipeline that spans several workspaces uses the scope of the job
    that orchestrates it. If no job does, it uses the scope of the workspace
    that holds the code writing its final target table; if several workspaces
    do, use the one whose normalized name sorts first.
-   **`<slug>`**: The pipeline slug. Every unit of migration is a pipeline: a
    table together with the code that produces it, a Databricks job, an Azure
    Data Factory pipeline, or a group of jobs.
-   **`gcp/code/<workspace>/`**: The folder for a workspace's translated code,
    as recorded in that workspace's `destination.sources.localPath` in
    `migration/workspaces-migration.json`. If the workspace has no entry yet, do
    not add a partial one: a mapping also needs the workspace's GCS deployment
    target. Stop and ask the user for the missing values, suggest
    `localPath: gcp/code/<scope>` so the code folder and the docs folder share
    the normalized name, write the full mapping in the format described by the
    `databricks-migration` skill, and validate it with
    `gcp-dama-validate-metadata --type workspaces-migration.json --file
    migration/workspaces-migration.json`.

## Deriving the Pipeline Slug

Slug reuse and the `**Source artifacts**:` line use only the pipeline's **root
source artifacts**: the artifacts the user asked to migrate (for example the
target table, the Databricks job definition, or the Azure Data Factory pipeline
definition). Upstream tables, shared notebooks, and other dependencies are not
root artifacts, because several pipelines can share them.

1.  **Reuse an existing slug**: Before choosing a slug, look in
    `migration/docs/<scope>/` for a plan whose `**Source artifacts**` line lists
    exactly the same root source artifacts, and (when
    `<project_root>/action_ledger/` under `AGENTIC_MIGRATIONS_ROOT`, else the
    working directory, contains `.jsonl` entries for those root source
    artifacts) check `gcp-am-action-ledger` history (`get_history`) of those
    root source artifacts (using the compiled mapping `path` from
    `gcp-dama-tablemap find` for tables; never of upstream dependencies) for a
    `migration_plan` entry in `--data`. If either exists, reuse its slug. Never
    create a second plan for the same pipeline.
2.  **Derive a new slug from the user's request**:
    -   Table: the target table name (`<table>`). Prefix the schema
        (`<schema>_<table>`) if another pipeline in the same scope already uses
        `<table>`.
    -   Databricks job: the job name.
    -   Azure Data Factory or other orchestrator pipeline: its name, falling
        back to its ID.
    -   Group of jobs: the name the user gave the pipeline; otherwise the name
        of the job that produces the final target.
3.  **Normalize**: Lowercase, replace each run of characters outside
    `[a-z0-9_-]` with `_`, truncate to 60 characters, and then strip leading and
    trailing `_`. If the result is empty (for example for a name written only in
    non-Latin characters), use the job ID, pipeline ID, or workspace ID instead
    (or `<schema>_<table>` for a table). If the result collides with the slug of
    a different pipeline in the same scope, append `--<id>` (the job ID,
    pipeline ID, or schema).
4.  **Record it**: Start the plan with a `**Source artifacts**:` line that lists
    the pipeline's root source artifacts in a fixed format, sorted: files by the
    same project-relative path used as the Action Ledger `--artifact` (for
    example
    `source/prod/databricks/<account>/<region>/workspaces/ws1/jobs/12345.json`),
    and tables by their FQN (`catalog.schema.table`). Log the plan and report
    paths in `gcp-am-action-ledger` `--data` (`migration_plan` and
    `report_path`) on the root source artifacts—using the compiled table mapping
    `path` from `gcp-dama-tablemap find` (`--category="metadata"`) as
    `--artifact` for table roots (never a bare table FQN) and the
    project-relative file path (`--category="code"`) for file/job roots.

## Migration Plans

-   Write exactly one plan per pipeline at
    `migration/docs/<scope>/<slug>.plan.md`, following
    `assets/migration-plan-example.md`.
-   Never split a plan into separate high-level, implementation, and testing
    files. A pipeline with several jobs has one plan that covers all of them.
-   On a later run for the same pipeline, update the existing plan in place
    rather than creating a new one. For targeted edits, follow the Warm-Resume
    Fast Path in `migration_process.md` (Section 2), which defines when it
    applies, when to fall back to the full planning steps, and how to keep
    `## Warnings` in sync.

## Migration Reports

-   Write exactly one report per pipeline at
    `migration/docs/<scope>/<slug>.report.md`, using one of two layouts:
    -   **Single-job pipeline** (the only root source artifact is one Databricks
        job definition, whichever skill started the migration): follow the
        `databricks-migration` job migration report template directly, with its
        numbered sections, including `## 5. Warnings` and `## 7. Run history`.
    -   **Any other pipeline** (a table, several jobs, or a non-Databricks
        orchestrator pipeline): follow the pipeline report sections in
        `migration_process.md` (Mandatory Pipeline Migration Reports). Add a
        `## Job: <job_name>` section per Databricks job in scope, using sections
        1-4 and 6 of the job migration report template demoted by one level
        (`###`). Do not repeat the template's `5. Warnings` or `7. Run history`
        per job: the pipeline report has one top-level `## Warnings` section
        (per `warning_propagation.md`) and one `## Run history` table at the
        end.
-   Each run overwrites the report with the latest results. Before overwriting,
    read the previous report (if it exists) and carry forward anything that is
    still relevant:
    -   Validation failures, data mismatches, and manual follow-ups that are not
        yet resolved, including those for artifacts that the latest run did not
        process again, unless the artifact left scope (for example, its relation
        was marked `REPLICATED`); note that removal in the latest run's
        `## Run history` row.
    -   The run history table (`## Run history`, or `## 7. Run history` in the
        single-job layout): one row per run (date, what was run, outcome, key
        validation metrics), newest first. Copy the earlier rows from the
        previous report and add a row for the latest run.
-   Do not copy the `## Warnings` table from the previous report. Re-render it
    1:1 from the Action Ledger per `warning_propagation.md`; the ledger already
    holds every earlier warning together with its latest `OPEN` or `MITIGATED`
    status.
-   Drop validation failures and follow-ups that the latest run resolved, after
    noting the resolution in its `## Run history` row. Earlier versions of the
    report remain available in version control.

## Temporary Files

-   Write intermediate and regenerable files (for example the output of
    `gcp-dama-generate-dag-skeleton`) only under `.tmp/<scope>/<slug>/`. Create
    the directory first (`mkdir -p .tmp/<scope>/<slug>`), because tools such as
    `gcp-dama-generate-dag-skeleton` do not create missing parent directories.
-   Make sure `.tmp/` is listed in the project's `.gitignore`.
-   Never write temporary files under `migration/docs/`, `gcp/`, or the project
    root, and never reference a `.tmp/` file from a plan or report.
-   Log Action Ledger entries for work based on an intermediate file against the
    stable source artifact it was generated from, never against the `.tmp/`
    path. For example, log DAG-level actions and warnings against the source
    Databricks job definition (`source/.../jobs/<job_id>.json`), not the DAG
    skeleton.
-   Files under `.tmp/` may be deleted at any time; regenerate them when needed
    (for example by running `gcp-dama-generate-dag-skeleton` again).
