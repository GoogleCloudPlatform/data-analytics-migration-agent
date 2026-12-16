# Analyzing Validation Results

## Contents

-   [1. Reviewing the Console Output & High-level Status](#1-reviewing-the-console-output-high-level-status)
-   [2. Examining `validation_summary.txt`](#2-examining-validation_summarytxt)
-   [3. Granular Analysis with `column_details.txt`](#3-granular-analysis-with-column_detailstxt)
-   [4. Deep Debugging via BigQuery Tables](#4-deep-debugging-via-bigquery-tables)
-   [5. Domain Observability Standards (Completed vs. Error)](#5-domain-observability-standards-completed-vs-error)
-   [6. Common Failure Scenarios & Fixes](#6-common-failure-scenarios-fixes)

To verify the migration's correctness or diagnose failures, follow these
analysis protocols:

## 1. Reviewing the Console Output & High-level Status

At the end of a validation run, the CLI prints an overall `Status` and one line
per pillar (`Schema`, `Aggregate`, `Data`, `Code`). Check both: the overall
`Status` can be `COMPLETED` while a pillar line shows
`COMPLETED_WITH_MISMATCHES` (verified on `0.7.22` for schema mismatches).

-   **`COMPLETED`** (pillar line): No mismatches were found in that pillar.
-   **`COMPLETED_WITH_MISMATCHES`**: The run finished, but that pillar found
    differences; see `column_details.txt` (on multi-slice partitioned runs,
    overall `Status` can be `COMPLETED_WITH_MISMATCHES` from slice-level
    failures in `run_metrics` even when rolled-up `AVG` in `column_details.txt`
    shows `Match: Yes`).
-   **`HEALED`** (overall): All detected mismatches in a single-slice run were
    within the engine's microscopic jitter threshold (`|diff| < 1e-6`, such as
    Databricks `AVG(DECIMAL(p, s))` rounding for `s in {2, 3, 4}`), though the
    `Aggregate` pillar line still displays `COMPLETED_WITH_MISMATCHES` until an
    explicit `aggregate.tolerance` is configured (for `s in {0, 1}` where
    `|diff|` reaches `5e-6..5e-5 >= 1e-6`, overall `Status` remains
    `COMPLETED_WITH_MISMATCHES`).
-   **`ERROR`** (overall): The validation pipeline systematically failed or
    crashed (e.g., database timeout or syntax error).
-   **`SKIPPED`** (pillar line): The pillar was not selected (for example, a
    `--schema` only run).

## 2. Examining `validation_summary.txt`

For each validated table, check this file for high-level statistics:

-   **Table Metadata**: Total rows and columns in source vs. target.
-   **Partition/Slice Data**: Details of the `whereClause` applied to the slice,
    and the partition-specific row counts.
-   **Sample Details**:
    -   **Source Rows Queried**: Rows read from the source.
    -   **Joined Row Count**: Rows successfully aligned between source and
        target. A large gap between queried and joined rows points to data loss,
        unmatched keys, or duplicate keys.
    -   **Join Stability**: Percentage of rows matching on join key.
    -   **Sample Coverage**: Percentage of the dataset checked.
-   **Mismatch Summary**: Counts of structural (missing rows/columns) and
    content mismatches, and the overall content mismatch rate.

## 3. Granular Analysis with `column_details.txt`

If any pillar line shows `COMPLETED_WITH_MISMATCHES`, examine this file to
determine why:

-   **Type Compatibility**: Maps source types to target types (e.g.,
    `double(53)` -> `FLOAT64`). Look for compatibility notes like `COMPATIBLE`,
    `LOSSY_CONVERSION`, or `COERCED`.
-   **Content Mismatches**: Lists mismatch counts and rates.
-   **Difference Statistics**:
    -   **Min / Max / Avg Differences**: Useful for spotting floating-point
        errors (e.g., extremely small deltas like `0.00000001` indicate rounding
        differences).
-   **Aggregate Analysis**: Compares macro-level statistics (`SUM`, `AVG`,
    `MIN`, `MAX`, `COUNT`, `SUM_LENGTH` for strings).
    -   **`SUM` Mismatch**: Point to precision differences (e.g., `FLOAT` vs
        `NUMERIC`) or value truncation.
    -   **`AVG`-Only Mismatch on Fixed-Point `DECIMAL` (`COUNT`, `MIN`, `MAX`,
        `SUM`, and `DATA` All Match)**:
        -   *Display rounding*: `column_details.txt` formats `AVG` values to 6
            decimal places and `Diff` to 4 decimal places, so `3.795181` vs.
            `3.795181` (`Diff: -0.0000`) can still show `Match: No`.
        -   *Multi-slice runs*: Rollup recomputes `AVG` from `SUM / COUNT` as
            `Match: Yes` in `column_details.txt`, while slice-level `AVG`
            failures in `run_metrics` set overall
            `Status: COMPLETED_WITH_MISMATCHES`.
        -   *Confirm in `results.json`*: When `COUNT` and `SUM` have `diff = 0`
            and `|aggregateStats.<col>_AVG.diff| <= 0.5 * 10^-scale_avg`, the
            true mean `SUM / COUNT` is identical and the failure is harmless
            source `AVG` scale rounding; see
            [6. Common Failure Scenarios & Fixes](#6-common-failure-scenarios-fixes).
    -   **`SUM_LENGTH` Mismatch**: Typically indicates trailing spaces or string
        truncation.
    -   **`COUNT` Mismatch**: Points to differing `NULL` handling (e.g., `NULL`
        migrating as an empty string `""`).

## 4. Deep Debugging via BigQuery Tables

For deeper analysis of data discrepancies, query the fixed `validation_results`
dataset created in the BigQuery connection's `projectId` (independent of the
connection's `dataset:` property). It holds both the run-level observability
views and the per-run mismatch tables:

-   **`run_history`**: Overall validation execution logs (status, configuration
    details, configuration hash, and error stacktraces if the run failed).
-   **`run_metrics`**: Conformed metrics for each validation pillar (`SCHEMA`,
    `AGGREGATE`, `DATA`).
-   **`run_<RunID>_mismatches`** (or `run_<RunID>_<SliceID>_mismatches` for
    partitioned slices): Contains the full set of mismatched rows side-by-side:
    -   `s_<col_name>` vs. `t_<col_name>` representing the source and target
        values.
    -   `<col_name>_status` (e.g., `'DATA_DRIFT'`, `'STRUCTURAL'`).
    -   `<col_name>_distance` (numerical difference).
-   **`run_<RunID>_mismatches_details`** (or
    `run_<RunID>_<SliceID>_mismatches_details`): Unpivoted detail table where
    each mismatched cell is transposed into its own row (`column_name`,
    `source_value`, `target_value`, `distance`, `failure_type`).

## 5. Domain Observability Standards (Completed vs. Error)

When analyzing results (both in UI dashboards, reports, and BigQuery tables like
`run_history` or `run_metrics`), keep the following distinction in mind:

-   **Completed Validation Runs (Success)**:
    -   **Definition**: The validation pipeline executed from start to finish
        **without throwing a system exception**.
    -   **Fidelity**: Even if a completed run has a 100% cell mismatch or data
        drift rate, **it is still a Completed Run**. Cell mismatches and data
        drift are calculated data results of a successful execution, not
        pipeline crash errors.
    -   **UI/Observability Style**: Must strictly render as **Completed /
        Success** (associated with green check symbols or status codes
        indicating successful pipeline execution).
-   **System Execution Errors (Failed)**:
    -   **Definition**: The validation pipeline **exploded or crashed
        systematically with an exception** (e.g., database timeout, BigQuery
        syntax error, out-of-memory crash).
    -   **UI/Observability Style**: Systematically crashed runs must render as
        **Error / Failed** (associated with red X symbols).
-   **Timeline Audit Separation**:
    -   The Column Audit History timeline represents **overall run execution
        status** (Completed vs. System Error). Column-specific drift statistics
        (drift counts, mismatch rates) are displayed inside the summary table
        rows or tooltips, NOT as timeline-level error/failure indicators.

## 6. Common Failure Scenarios & Fixes

When validation shows mismatches, check for these typical causes:

-   **Precision & Floating Point Differences**:
    -   *Symptom*: Columns fail with very small deltas (e.g., `0.00000001`), or
        Databricks `DECIMAL(p, s)` columns (`s < 5`, or `p > 34` and
        `p - s > 29`) fail only on `AVG` while `COUNT`, `MIN`, `MAX`, `SUM`, and
        `DATA` pass with `0` mismatches.
    -   *Reason*: Source uses approximate floating types (`FLOAT`/`DOUBLE`)
        while Target uses exact types (`NUMERIC`), or Databricks Spark SQL
        rounds `AVG(DECIMAL(p, s))` to fewer fractional digits (`scale_avg < 9`
        when `s < 5`, or `p > 34` and `p - s > 29`) than BigQuery's `AVG`
        (`BIGNUMERIC` scale 38 / `NUMERIC` scale 9), exceeding the default
        `1e-9` `AVG` epsilon.
    -   *Aggregations Limit*: The validation engine reliably validates
        aggregates (`SUM`, `AVG`) up to **$2^{53} - 1$** (15-17 digits). Beyond
        this, intermediate floating-point calculations may trigger false
        mismatches.
    -   *Fix*: Configure scalar
        `columnSettings.columns.<col>.aggregate.tolerance` in
        `validation-config.yaml` (e.g., `0.000001` for `DECIMAL(5, 2)`; see
        `SKILL.md`, `Column-Level Mappings & Value Normalization` for the exact
        `10^-scale_avg` values and wide-decimal rules) and re-verify with
        `run validate <config> --table <source_table_name> --aggregate`, or
        align schemas (e.g., use `NUMERIC` on both sides).
-   **NULL vs. Empty String**:
    -   *Symptom*: Specific columns fail `COUNT` aggregates or show mismatches
        with `diff: null`.
    -   *Reason*: Source (e.g., Oracle) treats empty strings `''` as `NULL`,
        whereas Target (e.g., BigQuery) treats them as distinct.
    -   *Fix*: Normalize empty values during migration, or exclude them via a
        custom `whereClause`.
-   **Timezone Mismatches**:
    -   *Symptom*: Consistent time offset (e.g., 3600 seconds) in timestamp
        columns.
    -   *Reason*: Mismatch between `TIMESTAMP` (UTC) and local `DATETIME`.
    -   *Fix*: Ensure both sides represent the timezone consistently, or map to
        comparable types.
-   **String Whitespace / Padding**:
    -   *Symptom*: Mismatches with `EDIT_DISTANCE: 1` or length differences.
    -   *Reason*: Fixed-length char types (`CHAR(N)`) pad with spaces in the
        source, which are removed or handled differently in the target.
    -   *Fix*: Apply `RTRIM()` on the source or configure string validation
        options.
-   **Binary Data Integrity**:
    -   *Symptom*: Mismatches on binary types (`BLOB`, `RAW`, etc.).
    -   *Audit*: The service uses native byte-level comparison and reports
        differences via `BYTES_BITWISE_HAMMING_DISTANCE` (`0.0` for match, `1.0`
        for mismatch).
    -   *Fix*: Prefer Parquet transport format to avoid encoding/decoding
        corruption.
