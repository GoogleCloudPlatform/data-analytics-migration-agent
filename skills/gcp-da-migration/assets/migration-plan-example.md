# Migration plan: Pipeline name

**Source artifacts**: `catalog.schema.table`,
`source/prod/databricks/<account>/region1/workspaces/workspace1/jobs/12345.json`

## Summary

**Target code model**: Dataproc Serverless PySpark

Put here general design, information about pattern used for migration, global
architecture and lineage diagram like the one below. Keep the target code model
line only when Databricks code is in scope, naming the single model the user
chose (Dataproc Serverless PySpark or native BigQuery SQL + `dbt-bigquery`).

```mermaid
graph LR;
  Table_A["schema.a"] -->|some_notebook.ipynb| Table_C["schema.c"];
  Table_B["schema.b"] -->|other_notebook.ipynb| Table_C;
  Table_C -->|script.py| Table_D["schema.d"];
```

## Warnings

Render all unsupported features, semantic differences, and target platform
limitations discovered across in-scope schemas, code, and jobs directly from the
logged `--data.warnings` entries (the rows below are illustrative,
non-exhaustive examples—replace them with all findings for the workload in
scope, or state explicitly if none were detected).

> [!WARNING] **Unsupported Features & Migration Limitations Detected** Review
> the following limitations identified during planning. Approving this plan
> acknowledges these adaptations and required manual actions.

| Severity | Category | Artifact | Limitation | Mitigation | Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `HIGH` | `ENVIRONMENT_DEPENDENCY` | `source/prod/databricks/<account>/region1/workspaces/workspace1/code/bronze_ingest.ipynb` | In-notebook `%pip install` magic command | Stripped during code migration; package must be provisioned via Dataproc custom container or `--py-files` / `requirements.txt`. | `OPEN` |
| `MEDIUM` | `PROPRIETARY_SQL_EXTENSION` | `source/prod/databricks/<account>/region1/workspaces/workspace1/code/gold_agg.ipynb` | Delta `OPTIMIZE ... ZORDER BY` statement | Not supported in BigQuery SQL; omitted in favour of native BigQuery clustering defined on the target table. | `MITIGATED` |
| `LOW` | `DATA_TYPE_SCHEMA_MISMATCH` | `agentic_migration_1.bronze.orders` | Multi-column partitioning `(order_date, region)` | BigQuery supports at most 1 partition column. `order_date` is mapped as the partition column; `region` is demoted to a clustering column. | `MITIGATED` |
| `LOW` | `DIALECT_SYNTAX_INCOMPATIBILITY` | `source/prod/databricks/<account>/region1/workspaces/workspace1/code/silver_transform.ipynb` | 3-level Unity Catalog table references (`agentic_migration_1.silver.customers`) | Dataproc Serverless Spark `DeltaCatalog` only supports 2-level `<db>.<table>` namespaces; catalog prefix is stripped via `fs-mappings.json`. | `MITIGATED` |

## Artifacts

### Code migration

| Code artifact | Source type | Destination type | Target path | Migration Status |
| :--- | :--- | :--- | :--- | :--- |
| `source/prod/databricks/<account>/region1/workspaces/workspace1/code/path/to/notebook.py` | Notebook | Python script | `gcp/code/workspace1/path/to/notebook.py` | Not started |
| `source/prod/databricks/<account>/region2/workspaces/workspace2/code/path/to/notebook.py` | Notebook | Python script | `gcp/code/workspace2/path/to/notebook.py` | Migrated |
| `source/prod/databricks/<account>/region1/workspaces/workspace1/jobs/12345.json` | Databricks Job | Airflow DAG | `gcp/composer/dags/pipeline_dag.py` | Not started |

### Upstream tables

Relation             | Source type | Destination type | Migration Status
:------------------- | :---------- | :--------------- | :---------------
catalog.schema.table | Databricks  | BigQuery         | Not started

### Produced tables

Table                | Source type | Destination type | Migration Status
:------------------- | :---------- | :--------------- | :---------------
catalog.schema.table | Databricks  | BigQuery         | Not started

## Validation plan

### Use synthetic data to validate the run of a migrated pipeline

#### Target and dataset

*Target*: dev/test environments in Databricks and BigQuery *Dataset*: Synthetic
data generated via `python_datagen` (`gcp-am-prepare-test-data`, driven by
`datagen.yaml`).

| Relation | Dataset Source | Seeding Target |
| :--- | :--- | :--- |
| catalog.schema.table1 | Synthetic data (via `python_datagen`) | Databricks `raw_tpch.table1` / BigQuery `raw_tpch.table1` |
| catalog.schema.table2 | Synthetic data (via `python_datagen`) | Databricks `raw_tpch.table2` / BigQuery `raw_tpch.table2` |

#### Steps

1.  Generate and seed synthetic datasets into the Databricks DEV catalog
    (`raw_tpch` schema) and BigQuery dev dataset (`raw_tpch`) using
    `gcp-am-prepare-test-data` (`python_datagen` / `datagen.yaml`) after the
    user approves its dry-run load plan (loading truncates and reloads the
    listed dev tables).
2.  Execute baseline input data validation (`gcp-bqms-validation` using
    `migration/validation-config-{source-env}-{dest-env}.yaml`).
3.  Run the migrated pipeline on both source (Databricks DEV) and target
    (GCP/Composer).
4.  Execute downstream output data validation (`gcp-bqms-validation` comparing
    Gold tables).

## Execution steps

1.  [ ] Step 1 - Migrate table A, ... 1.1 [ ] Substep 1.1 1.2 [ ] Substep 1.2
2.  [ ] Step 2 - Translate code artifacts ... 2.1 [ ] Substep 2.1
3.  [ ] Step 3 - Validate entire pipeline in ... 3.1 [ ] Substep 3.1 3.2 [ ]
    Substep 3.2
