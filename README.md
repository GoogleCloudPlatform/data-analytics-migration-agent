# Data Cloud Agentic Migrations

Data Cloud Agentic Migrations is an open-source collection of Agent Skills and
companion Python packages that accelerate Databricks-to-Google Cloud migrations
across BigQuery, BigQuery Migration Service, Managed Service for Apache Spark
(Dataproc), Cloud Composer, and Lakehouse Catalog.

Describe a migration step in plain language inside your coding agent to discover
source catalog metadata and lineage, map schemas and storage paths, translate
SQL queries, PySpark scripts, notebooks, and job orchestrations, and validate
migrated tables against BigQuery.

## Prerequisites

-   A supported coding agent: **Claude Code**, **Antigravity**, **Cursor**,
    **Codex**, or another
    [Agent Plugins](https://github.com/agentplugins/agent-plugins-spec)–compatible
    client.
-   **Python 3.11+** and **[uv](https://docs.astral.sh/uv/)** for running the
    companion Python CLI packages.
-   **Google Cloud CLI (`gcloud`)**, installed and authenticated:

    -   [Install the gcloud CLI](https://cloud.google.com/sdk/docs/install).
    -   Sign in with your Google Cloud account:

    ```bash
    gcloud auth login
    ```

    -   Configure
        [Application Default Credentials (ADC)](https://cloud.google.com/docs/authentication/provide-credentials-adc):

    ```bash
    gcloud auth application-default login
    ```

## Installation

Install the full multi-harness plugin (all 21 skills and plugin hooks) into your
coding agent, or install individual skills via `npx skills add`.

<details>
<summary><b>Claude Code</b></summary>

```bash
claude plugin marketplace add https://github.com/GoogleCloudPlatform/data-analytics-migration-agent
claude plugin install data-analytics-migration-agent@data-analytics-migration-agent
```

</details>

<details>
<summary><b>Antigravity</b></summary>

```bash
agy plugin install https://github.com/GoogleCloudPlatform/data-analytics-migration-agent
```

</details>

<details>
<summary><b>Cursor</b></summary>

Add the plugin repository URL in Cursor's plugin configuration:

```text
https://github.com/GoogleCloudPlatform/data-analytics-migration-agent
```

Or install the skills directly into your workspace using `skills.sh`:

```bash
npx skills add GoogleCloudPlatform/data-analytics-migration-agent
```

</details>

<details>
<summary><b>Codex</b></summary>

```bash
codex plugin marketplace add GoogleCloudPlatform/data-analytics-migration-agent
codex plugin add data-analytics-migration-agent@data-analytics-migration-agent
```

</details>

<details>
<summary><b>skills.sh (npx skills add)</b></summary>

Install all skills or select individual skills from the repository:

```bash
npx skills add GoogleCloudPlatform/data-analytics-migration-agent
```

</details>

### Companion Python CLI Packages

Install the companion Apache-2.0 Python CLI tools from PyPI using `uv tool`:

```bash
uv tool install "gcp-dama-tools[cli,lineage]"
uv tool install dbx-dumper
uv tool install "gcp-spark-utils[cli]"
```

## Skills

This repository ships **21** modular Agent Skills under `skills/<skill-name>/`:

| Skill | Directory | Description |
| :-- | :-- | :-- |
| `databricks-migration` | `skills/databricks-migration/` | Guides Databricks-to-GCP discovery, lineage extraction, and account/workspace metadata collection. |
| `databricks-tools` | `skills/databricks-tools/` | Interacts with Databricks workspaces and CLI in development environments for notebooks, jobs, and SQL checks. |
| `gcp-am-action-ledger` | `skills/gcp-am-action-ledger/` | Records and recalls migration decisions, state transitions, and audit history in the local Action Ledger. |
| `gcp-am-deploy-dependencies-dataproc` | `skills/gcp-am-deploy-dependencies-dataproc/` | Packages and deploys `gcp-spark-utils` and Python runtime dependencies for Managed Service for Apache Spark batch jobs. |
| `gcp-am-generate-spark-fs-mappings` | `skills/gcp-am-generate-spark-fs-mappings/` | Generates Spark filesystem mapping configurations (RouterFileSystem or Hadoop ViewFS) from `fs-mappings.json`. |
| `gcp-am-map-proprietary-code-dbx` | `skills/gcp-am-map-proprietary-code-dbx/` | Translates Databricks runtime APIs (`dbutils.*`), notebook magics (`%run`, `%sql`, `%fs`), and catalog statements. |
| `gcp-am-map-tables` | `skills/gcp-am-map-tables/` | Compiles and resolves source-to-GCP table mappings (`tables.yaml`) via the Table Mapping CLI. |
| `gcp-am-migrate-dbx-jupyter-notebook` | `skills/gcp-am-migrate-dbx-jupyter-notebook/` | Migrates individual Databricks Jupyter Notebooks (`.ipynb`) to Google Cloud–compatible workloads. |
| `gcp-am-migrate-dbx-notebooks` | `skills/gcp-am-migrate-dbx-notebooks/` | Orchestrates batch migration of discovered Databricks notebooks and scripts from `workspace-objects.json`. |
| `gcp-am-migrate-dbx-python-file` | `skills/gcp-am-migrate-dbx-python-file/` | Migrates individual Databricks Python scripts (`.py`) to Google Cloud–compatible PySpark workloads. |
| `gcp-am-prepare-test-data` | `skills/gcp-am-prepare-test-data/` | Generates deterministic synthetic test datasets and seeds development environments for migration validation. |
| `gcp-am-translate-dbx-jobs` | `skills/gcp-am-translate-dbx-jobs/` | Translates Databricks job definitions and task dependencies into Cloud Composer Apache Airflow DAGs. |
| `gcp-am-translate-python-code-unit-dbx` | `skills/gcp-am-translate-python-code-unit-dbx/` | Translates individual PySpark code units, including Spark/Snowflake connectors, to Google Cloud PySpark. |
| `gcp-am-translate-sql` | `skills/gcp-am-translate-sql/` | Translates Databricks/Spark SQL and Snowflake SQL queries to BigQuery GoogleSQL or Dataproc Spark SQL. |
| `gcp-am-transpile-dbx-to-bq` | `skills/gcp-am-transpile-dbx-to-bq/` | Converts Databricks PySpark notebooks, scripts, and Spark SQL pipelines into BigQuery SQL and dbt models. |
| `gcp-bqms-validation` | `skills/gcp-bqms-validation/` | Validates migrated BigQuery and BigLake tables against Databricks or Snowflake source tables using BQMS Validation. |
| `gcp-da-composer` | `skills/gcp-da-composer/` | Configures, deploys, and smoke-tests Apache Airflow DAGs and notebook tasks on Cloud Composer. |
| `gcp-da-hosted-spark` | `skills/gcp-da-hosted-spark/` | Authors, deploys, and runs Python and Scala Spark workloads on Managed Service for Apache Spark. |
| `gcp-da-infrastructure` | `skills/gcp-da-infrastructure/` | Provisions Google Cloud Data Analytics environments for development, testing, and production. |
| `gcp-da-migration` | `skills/gcp-da-migration/` | Orchestrates end-to-end data analytics migrations from workspace setup through discovery, translation, and validation. |
| `gcp-da-migration-doctor` | `skills/gcp-da-migration-doctor/` | Verifies local prerequisites, CLI tools, and environment readiness before running migration workflows. |

## Packages

This repository includes **3** first-party Apache-2.0 Python packages under
`packages/`:

| Package | Directory | Purpose |
| :-- | :-- | :-- |
| **`gcp-spark-utils`** | `packages/gcp_spark_utils/` | Databricks `dbutils` emulation layer (`fs`, `widgets`, `notebook`, `jobs.taskValues`, `secrets`), URI mapping (`GcpUtilsMapper`), and Secret Manager integration for PySpark on Google Cloud. |
| **`gcp-dama-tools`** | `packages/gcp_dama_tools/` | Shared migration CLIs for Action Ledger tracking, metadata validation, table mapping (`tables.yaml`), Databricks/Unity Catalog and code-only lineage analysis, DAG skeleton generation, and cross-environment validation. |
| **`dbx-dumper`** | `packages/dbx_dumper/` | Standalone local extractor for Databricks account topology, workspace notebooks and scripts, Unity Catalog and Hive Metastore metadata, and job lineage. |

## Security

Coding agents can execute commands and invoke cloud APIs on your behalf. Apply
the principle of least privilege:

-   Use
    [service account impersonation](https://cloud.google.com/docs/authentication/use-service-account-impersonation)
    instead of broad end-user credentials where possible.
-   Grant service accounts only the
    [IAM roles they need](https://cloud.google.com/iam/docs/roles-overview).
-   Restrict automated test execution to dedicated development environments.

To report a security vulnerability, follow the [Security Policy](SECURITY.md)
and submit a report through
[Google's vulnerability intake portal](https://g.co/vulnz) (`g.co/vulnz`).

Eligibility for the
[Google Open Source Software Vulnerability Rewards Program](https://bughunters.google.com/open-source-security)
is determined by the
[Google Open Source Software Vulnerability Reward Program Rules](https://bughunters.google.com/about/rules/open-source/google-open-source-software-vulnerability-reward-program-rules).

### Operating assumptions

The security of these skills and packages depends on the following operating
assumptions:

-   **Credentials are the security boundary.** Approval steps and safety rules
    in the skills are instructions to your coding agent, not enforced security
    controls. The agent can skip them, or follow instructions hidden in the code
    and metadata that it reads. Keep your agent's command approval enabled, and
    give the agent workstation credentials only for dedicated development and
    pre-production Databricks, Snowflake, and Google Cloud environments. Promote
    generated artifacts to production through human-reviewed pull requests and
    your own CI/CD pipelines.
-   **Production discovery runs separately from the agent.** The Databricks
    discovery workflow currently runs `dbx-dump` from the agent session against
    the environment that you select, which is often your production account
    accessed with Databricks admin credentials. To keep production credentials
    away from the agent, have a Databricks administrator run `dbx-dump` against
    production outside the agent session, review the output, and then copy it
    into the migration project. A dedicated administrator-run discovery workflow
    is planned.
-   **Validation uses non-production test data.** Validate against synthetic
    data from the `gcp-am-prepare-test-data` skill or against isolated
    non-production copies, not against production or regulated data. In the
    `gcp-bqms-validation` configuration, set a short `resultTtlHours` value (for
    example, `resultTtlHours: 24`) so that per-run comparison and mismatch
    tables in BigQuery, which can contain sampled rows, expire automatically.
    This setting doesn't delete files staged in Cloud Storage or local
    validation output directories, so remove those separately.

## Support

See the [Support Policy](SUPPORT.md) for details on community support versus
Google Cloud Support and Professional Services Organization (PSO) eligibility,
as well as rules for handling private migration logs and schemas.

This open source solution is intended to enhance the Google customer experience.
For product support, please see support.google.com.

## Contributing and Community

-   This repository is not currently accepting external pull requests. See the
    [Contribution Guide](CONTRIBUTING.md) to report bugs, request features, or
    ask questions through GitHub Issues.
-   Participation in this project is governed by our
    [Code of Conduct](CODE_OF_CONDUCT.md).

## Terms of Service and License

The client-side skills, scripts, and Python packages in this repository are
licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for the
full license text.

Use of Google Cloud services orchestrated by these tools—including BigQuery,
BigQuery Migration Service, Managed Service for Apache Spark (Dataproc), Cloud
Composer, Lakehouse Catalog, Cloud Storage, and Secret Manager—is governed by
the [Google Cloud Terms of Service](https://cloud.google.com/terms) and the
applicable
[Service Specific Terms](https://cloud.google.com/terms/service-terms).
