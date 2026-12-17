---
name: gcp-am-migrate-dbx-jupyter-notebook
description: >-
  Manages the migration of individual Jupyter Notebooks (.ipynb) written for Databricks to GCP-compatible code.
  Use when you need to translate a single, specific Jupyter Notebook file. This may be invoked by any context requiring notebook translation, most commonly delegated by the `gcp-am-migrate-dbx-notebooks` orchestrator.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# gcp-am-migrate-dbx-jupyter-notebook

This skill manages the migration of individual Jupyter Notebooks (`.ipynb`)
written for Databricks to GCP-compatible code. For Databricks ETL workloads, the
target script format is set to `.py` (`CONVERT_TO_PY=True`), converting
notebooks into standalone Python scripts.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Execution Context

This skill should be delegated to a specialized subagent to prevent context rot
and allow parallelization.

## Dependencies

*   `gcp-am-translate-python-code-unit-dbx`
*   `gcp-am-migrate-dbx-python-file`
*   `gcp-am-action-ledger`

## Inputs

*   `SOURCE_PATH`: Absolute path to the source Databricks notebook file
    (.ipynb).
*   `TARGET_PATH`: Absolute path to the target GCP notebook or Python file.
*   `CONVERT_TO_PY`: Boolean flag indicating if the notebook should be converted
    to a Python script (`.py`). Defaults to `True` for Databricks ETL workloads.

## Instructions

1.  **Pre-Action Check**: Invoke `gcp-am-action-ledger` with command
    `get_history` for `SOURCE_PATH` to recall previous transformations,
    decisions, and context. Skip it when the ledger has no `.jsonl` file for
    `SOURCE_PATH`, as `gcp-am-action-ledger` Step 3 describes.
2.  **Parse Notebook**: Parse the `.ipynb` file at `SOURCE_PATH` as a JSON
    structure.
3.  **Format Conversion Check (`CONVERT_TO_PY`)**:
    *   If `CONVERT_TO_PY` is **True**:
        *   Extract Python code cells and convert markdown cells (`%md`) into
            regular Python comments (`# `), capturing any notebook-level
            warnings (such as non-Python `%scala`/`%r` cells).
        *   Save this script to a temporary `.py` file.
        *   Delegate further processing to the `gcp-am-migrate-dbx-python-file`
            skill, passing the temporary file for code translation, the original
            notebook `SOURCE_PATH` as the canonical Action Ledger `--artifact`,
            and the final `TARGET_PATH` (which should end in `.py`).
        *   Return the deduplicated `warnings` list (keyed by
            `(artifact, category, limitation)`) after delegation.
    *   If `CONVERT_TO_PY` is **False**:
        *   Proceed with standard notebook translation (step 4).
4.  **Process Cells**: Iterate through the cells in the notebook:
    *   If the cell type is `code` and the language is Python:
        *   Extract the code content.
        *   Invoke `gcp-am-translate-python-code-unit-dbx` to translate the
            code. Pass metadata regarding the context (e.g., cell type) to
            inform parsing rules.
        *   Update the cell content with the translated code.
    *   For all other cell types (e.g., markdown) or languages: Leave them
        unchanged.
    *   If any translated cell still references `dbutils`, insert one first code
        cell, `from gcp_spark_utils import dbutils`, unless the user confirms
        that the kernel starts with `GCP_SPARK_UTILS_AUTO_INIT=1` and
        `gcp_spark_utils` already installed. Only the Dataproc batch templates
        set that variable, not notebook kernels, and the import also works when
        the startup hook ran.
5.  **Save Notebook**: Write the modified JSON structure to `TARGET_PATH`.
6.  **Post-Action Logging**: Invoke `gcp-am-action-ledger` with command
    `log_action` to record `--category="code"`, `--action="translated"`, the
    source `--artifact` (`SOURCE_PATH`), a detailed `--state_change` narrative
    (e.g. cells translated, magics converted, and any migration warnings), and
    structured `--data` containing `TARGET_PATH` and the deduplicated `warnings`
    list (keyed by `(artifact, category, limitation)` with latest-entry-wins)
    surfaced during cell translation. When `gcp-am-translate-sql` returned a
    `bqms` object (Snowflake SQL), add it to `--data` as a nested `bqms` object,
    unchanged, for example:

    ```bash
    --data='{"target_file": "<TARGET_PATH>", "warnings": [...],
      "bqms": {"workflow": "interactive",
               "translation_id": "<BQMS translation or workflow ID>",
               "bqms_warnings": []}}'
    ```

## Operational Rules

Read `../gcp-da-migration/references/warning_propagation.md`.

## Outcomes

*   A translated notebook (or Python script `.py` when `CONVERT_TO_PY` is True)
    placed at `TARGET_PATH`.
*   A recorded transformation entry in the Action Ledger (including deduplicated
    `--data.warnings` for `SOURCE_PATH`).
*   A deduplicated `warnings` list (keyed by `(artifact, category, limitation)`)
    returned to the caller (`gcp-am-migrate-dbx-notebooks`,
    `gcp-am-translate-dbx-jobs`, or `gcp-da-migration`) following the canonical
    6-field schema in `../gcp-da-migration/references/warning_propagation.md`.
