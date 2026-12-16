# Job Migration Report: {{job_name}}

## 1. Overview

*   **Migrated Job Name**: {{job_name}}
*   **Job Schedule**: {{job_schedule}}
*   **Source Environment**: {{source_env}} (from `source/environments.yaml`)
*   **Source Workspace**: {{source_workspace}}
*   **Source Properties**: {{source_env_properties}}
*   **Target GCP Environment**: {{target_gcp_env}}

## 2. DAG Information

*   **Total Tasks**: {{task_count}}
*   **Local DAG Path**: {{local_dag_path}}

**DAG Structure**:

```mermaid
flowchart LR
    %% Insert complete DAG structure here, defining all nodes and edges correctly.
    %% Example:
    %% TaskA["Task A"] --> TaskB["Task B"]
    {{mermaid_dag_structure}}
```

**Per-Environment Handover Substitution Table**:

Constant / Parameter | Development Value | Production Value
:------------------- | :---------------- | :---------------
{{constant_name}}    | {{dev_value}}     | {{prod_value}}

## 3. Migrated Dependencies

### 3.1 Migrated Code (Notebooks / Python Files)

Entity Name   | Source Path     | Local Path     | Key Changes / Highlights
:------------ | :-------------- | :------------- | :-----------------------
{{file_name}} | {{source_path}} | {{local_path}} | {{key_changes}}

### 3.2 Migrated Tables

Entity Name    | Source Path (Databricks) | Local Path (DDL file)
:------------- | :----------------------- | :--------------------
{{table_name}} | {{source_table}}         | {{ddl_file_path}}

### 3.3 Other Files / Resources

Entity Name       | Source Path     | Local Path
:---------------- | :-------------- | :-------------
{{resource_name}} | {{source_path}} | {{local_path}}

## 4. Validation Results

*   **Test Data Generation & Seeding**: {{seeding_method_details}}
*   **Airflow DAG Run Status**: {{dag_run_status}}
*   **Airflow DAG Run Link**: {{dag_run_link}}
*   **BQMS Validation Status**: {{validation_status}}
*   **Target Schema & Physical Layout Audit**: {{schema_and_layout_audit}}
*   **Details**: {{validation_details}}

## 5. Warnings (Unsupported Features & Limitations)

Render all warnings accumulated for this job directly 1:1 from the logged
`--data.warnings` entries in the Action Ledger (or state *"No unsupported
features or limitations were detected for the artifacts in scope."* if none were
logged):

Severity     | Category     | Artifact     | Limitation     | Mitigation     | Status
:----------- | :----------- | :----------- | :------------- | :------------- | :-----
{{severity}} | {{category}} | {{artifact}} | {{limitation}} | {{mitigation}} | {{status}}

## 6. Summary of Changes and Challenges

{{summary_and_challenges}}

## 7. Run history

One row per run, newest first; carry forward the rows from the previous report:

Date     | What Was Run  | Outcome     | Key Validation Metrics
:------- | :------------ | :---------- | :---------------------
{{date}} | {{run_scope}} | {{outcome}} | {{key_metrics}}
