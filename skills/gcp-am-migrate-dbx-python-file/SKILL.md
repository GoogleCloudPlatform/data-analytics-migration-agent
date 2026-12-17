---
name: gcp-am-migrate-dbx-python-file
description: >-
  Manages the migration of individual Python script files (.py) written for Databricks to GCP-compatible code.
  Use when you need to translate a single, specific Python file. This may be invoked by any context requiring Python script translation, most commonly delegated by the `gcp-am-migrate-dbx-notebooks` orchestrator.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# gcp-am-migrate-dbx-python-file

This skill manages the migration of individual Python script files (.py) written
for Databricks to GCP-compatible code.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Execution Context

This skill should be delegated to a specialized subagent to prevent context rot
and allow parallelization.

## Dependencies

*   `gcp-am-translate-python-code-unit-dbx`
*   `gcp-am-action-ledger`

## Inputs

*   `SOURCE_PATH`: Absolute path to the source Databricks Python file (.py).
*   `TARGET_PATH`: Absolute path to the target GCP Python file (.py).

## Instructions

1.  **Pre-Action Check**: Invoke `gcp-am-action-ledger` with command
    `get_history` for `SOURCE_PATH` to recall previous transformations,
    decisions, and context. Skip it when the ledger has no `.jsonl` file for
    `SOURCE_PATH`, as `gcp-am-action-ledger` Step 3 describes.
2.  **Load Source**: Read the content of the Python file at `SOURCE_PATH`.
3.  **Translate Code**: Invoke `gcp-am-translate-python-code-unit-dbx` to
    translate the file content. Pass metadata regarding the context (e.g., file
    snippet) to inform parsing rules. Follow `gcp-am-map-proprietary-code-dbx`
    section 2 for `dbutils` imports: by default (Dataproc Serverless scripts,
    whose templates set `GCP_SPARK_UTILS_AUTO_INIT=1`), don't add `dbutils`
    initialization or import code. Only if the translated script still
    references `dbutils` and runs without that variable (for example in an
    Airflow `PythonOperator` or a local run), add
    `from gcp_spark_utils import dbutils`.
4.  **Save File**: Write the translated content to `TARGET_PATH`.
5.  **Post-Action Logging**: Invoke `gcp-am-action-ledger` with command
    `log_action` to record `--category="code"`, `--action="translated"`, the
    canonical source `--artifact` (`SOURCE_PATH`), a detailed `--state_change`
    narrative (e.g. imports modified, proprietary APIs replaced, and any
    migration warnings), and structured `--data` containing `TARGET_PATH` and
    the deduplicated `warnings` list (keyed by
    `(artifact, category, limitation)` with latest-entry-wins) surfaced during
    code translation. When `gcp-am-translate-sql` returned a `bqms` object
    (Snowflake SQL), add it to `--data` as a nested `bqms` object, unchanged,
    for example:

    ```bash
    --data='{"target_file": "<TARGET_PATH>", "warnings": [...],
      "bqms": {"workflow": "interactive",
               "translation_id": "<BQMS translation or workflow ID>",
               "bqms_warnings": []}}'
    ```

## Operational Rules

Read `../gcp-da-migration/references/warning_propagation.md`.

## Outcomes

*   A translated Python file placed at `TARGET_PATH`.
*   A recorded transformation entry in the Action Ledger (including deduplicated
    `--data.warnings` for `SOURCE_PATH`).
*   A deduplicated `warnings` list (keyed by `(artifact, category, limitation)`)
    returned to the caller (`gcp-am-migrate-dbx-notebooks`,
    `gcp-am-translate-dbx-jobs`, or `gcp-da-migration`) following the canonical
    6-field schema in `../gcp-da-migration/references/warning_propagation.md`.
