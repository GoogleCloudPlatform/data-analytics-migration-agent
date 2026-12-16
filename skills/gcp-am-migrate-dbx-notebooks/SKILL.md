---
name: gcp-am-migrate-dbx-notebooks
description: >-
  Orchestrates the migration of Databricks notebooks and Python files to GCP.
  Use when you need to process a set of discovered Databricks workspace objects
  listed in a `workspace-objects.json` file and translate them for GCP.
  Also use each time when user asks to translate Databricks notebooks and Python files to GCP.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# gcp-am-migrate-dbx-notebooks

This skill guides the agent in orchestrating the migration of Databricks
notebooks and Python files to GCP based on a discovery manifest.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Operational Rules

Read `../gcp-da-migration/references/warning_propagation.md`.

## Inputs

*   **Manifest**: `workspace-objects.json` in the workspace directory (e.g.,
    `source/[Environment-Name]/databricks/[Account-ID]/[Region]/workspaces/[Workspace-Name]/workspace-objects.json`).
*   **Migration Scope**: An explicit list of files to migrate (e.g., provided
    via a task ticket). If no scope is defined, all files found in
    `workspace-objects.json` constitute the migration scope after explicit user
    confirmation.
*   **Format Conversion**: Notebooks are migrated to `.ipynb` unless the calling
    context requests conversion to `.py`. Do not generate the same notebook in
    both `.ipynb` and `.py` formats.

## Dependencies

*   `gcp-am-migrate-dbx-jupyter-notebook`
*   `gcp-am-migrate-dbx-python-file`
*   `gcp-am-action-ledger`

The skill should fail if any dependency cannot be found.

## Instructions

1.  **Prepare Required Configuration(s)**:

    *   Check for the presence of the `fs-mappings.json` file in the project
        root directory.
    *   If absent, instruct the user that a filesystem mapping is needed. Write
        the following example mapping to `fs-mappings.json` in the project root:

        ```json
        {
          "northcentralus": {
            "migration_workspace": {
              "filesystem_mappings": [
                {
                  "source_mount": "",
                  "source_uri": "/Volumes/<catalog>/<schema>/<volume>/<path>",
                  "gcp_uri": "gs://<your-bucket>/<path>",
                  "description": "dbutils.fs demo"
                }
              ]
            }
          }
        }
        ```
    *   Instruct the user to copy the file to a GCP bucket.

2.  **Locate and Parse Manifest**:

    *   Find and load `workspace-objects.json` in the workspace directory
        (`source/[Environment-Name]/databricks/[Account-ID]/[Region]/workspaces/[Workspace-Name]/workspace-objects.json`).
    *   Schema structure: `region` -> `workspace_name` -> `object_id` -> `{path,
        type, modified_at}` (note: `NOTEBOOK` entries produced by `dbx-dump`
        have `.ipynb` appended to `path`, matching the local file under
        `code/<path_without_leading_slash>`).

3.  **Iterate and Process**: For each file in the migration scope, find it in
    the `workspace-objects.json` map:

    *   If the file cannot be found in the map, fail the skill.
    *   **Pre-Action Check**: Invoke `gcp-am-action-ledger` with command
        `get_history` for the artifact to inspect past transformations and
        context.
    *   If the resource `type` is `"NOTEBOOK"`:
        *   Resolve the absolute source path (`SOURCE_PATH`) of the `.ipynb`
            file under `<workspace_dir>/code/`.
        *   Resolve the absolute target path (`TARGET_PATH`) in the mirroring
            `gcp` directory.
        *   Invoke the `gcp-am-migrate-dbx-jupyter-notebook` skill, passing
            `SOURCE_PATH`, `TARGET_PATH`, and the format conversion requirement
            (`.ipynb` -> `.py`) as explicit arguments.
    *   If the resource `type` is `"FILE"` AND the file path ends with `.py`:
        *   Resolve the absolute source path (`SOURCE_PATH`) of the file under
            `<workspace_dir>/code/`.
        *   Resolve the absolute target path (`TARGET_PATH`) in the mirroring
            `gcp` directory.
        *   Invoke the `gcp-am-migrate-dbx-python-file` skill, passing
            `SOURCE_PATH` and `TARGET_PATH` as explicit arguments.
    *   **Child Skill Logging & Outcomes**: Because
        `gcp-am-migrate-dbx-jupyter-notebook` and
        `gcp-am-migrate-dbx-python-file` already log their file transformation
        and `--data.warnings` to `gcp-am-action-ledger` for `SOURCE_PATH`, do
        **not** re-log duplicate `--data.warnings` entries for those translated
        files; collect the `warnings` lists returned in their `## Outcomes`.
    *   For all other files: Skip them and log a `LOW`
        (`ENVIRONMENT_DEPENDENCY`) warning under `--data.warnings` in
        `gcp-am-action-ledger` against `workspace-objects.json` for each skipped
        non-code object.

4.  **Logging & Warning Propagation**: Log the overall batch summary (processed
    files, skipped files, and any batch-level skipped-file `--data.warnings`) to
    the Action Ledger via `gcp-am-action-ledger`, and return the combined
    deduplicated `warnings` list (keyed by `(artifact, category, limitation)`)
    to the calling orchestrator.

5.  **Output Structure**: Store the results in the `gcp` subdirectory of the
    project, mirroring the directory tree found in the `databricks` source
    folder from the region level downwards (e.g.,
    `source/[Environment-Name]/databricks/[Account-ID]/[Region]/workspaces/[Workspace-Name]/code/[File]`
    maps to `gcp/[Region]/workspaces/[Workspace-Name]/code/[File]`).

## Gotchas

*   The `type` in JSON might be represented as string names (`NOTEBOOK`, `FILE`)
    or enum integers (`1`, `2`). Handle both.
*   Notebook files may have no filename extension in the manifest path. Rely on
    the `type` field rather than the file extension to identify notebooks.
