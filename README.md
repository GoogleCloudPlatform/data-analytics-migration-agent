# Data Analytics Migration Agent

> **Note:** This plugin, its skills, and companion packages are in **Preview**.

The Data Analytics Migration Agent plugin is an open-source collection of Agent
Skills and companion Python packages that accelerate Databricks-to-Google Cloud
migrations across BigQuery, Managed Service for Apache Spark, Cloud Composer,
and Lakehouse Runtime Catalog.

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
coding agent using a harness command below or `npx plugins add`, or install
individual skills (without plugin metadata or hooks) via `npx skills add`. For
pinned release tags, commit SHAs, or internal mirrors across any harness below,
see
[Pinning and mirroring external downloads](#pinning-and-mirroring-external-downloads).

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

Or install the plugin using `npx plugins add`:

```bash
npx plugins add GoogleCloudPlatform/data-analytics-migration-agent --target cursor
```

For pinned release tags, commit SHAs, or internal mirrors, see
[Pinning and mirroring external downloads](#pinning-and-mirroring-external-downloads).

</details>

<details>
<summary><b>Codex</b></summary>

```bash
codex plugin marketplace add GoogleCloudPlatform/data-analytics-migration-agent
codex plugin add data-analytics-migration-agent@data-analytics-migration-agent
```

</details>

<details>
<summary><b>plugins CLI (npx plugins add)</b></summary>

Install the plugin using the third-party `plugins` npm CLI (defaults to all
auto-detected supported coding agents in user scope, or pass `--target <agent>`
to select one):

```bash
npx plugins add GoogleCloudPlatform/data-analytics-migration-agent
```

For pinned release tags, commit SHAs, or internal mirrors, see
[Pinning and mirroring external downloads](#pinning-and-mirroring-external-downloads).

</details>

<details>
<summary><b>skills.sh (npx skills add, skills only)</b></summary>

Install all skills or select individual skills from the repository without
plugin metadata or hooks:

```bash
npx skills add GoogleCloudPlatform/data-analytics-migration-agent
```

For pinned release tags, commit SHAs, or internal mirrors, see
[Pinning and mirroring external downloads](#pinning-and-mirroring-external-downloads).

</details>

<details>
<summary><b>Any Agent Plugins–compatible client</b></summary>

Point your client's plugin install command at this repository:

```text
https://github.com/GoogleCloudPlatform/data-analytics-migration-agent
```

See your agent's documentation for the exact command.

</details>

### Companion Python CLI Packages

Install the companion Apache-2.0 Python CLI tools from PyPI using `uv tool`:

```bash
uv tool install "gcp-dama-tools[cli,lineage]"
uv tool install dbx-dumper
uv tool install "gcp-spark-utils[cli]"
```

For exact version pins, lockfiles (`packages/*/uv.lock`), and internal PyPI
mirrors (`UV_INDEX_URL` / `UV_FIND_LINKS`), see
[Pinning and mirroring external downloads](#pinning-and-mirroring-external-downloads).

## Skills

This repository ships **21** modular Agent Skills under `skills/<skill-name>/`:

| Skill | Directory | Description |
| :-- | :-- | :-- |
| `databricks-migration` | `skills/databricks-migration/` | Guides Databricks-to-Google Cloud discovery, lineage extraction, and account/workspace metadata collection. |
| `databricks-tools` | `skills/databricks-tools/` | Interacts with Databricks workspaces and CLI in development environments for notebooks, jobs, and SQL checks. |
| `gcp-am-action-ledger` | `skills/gcp-am-action-ledger/` | Records and recalls migration decisions, state transitions, and audit history in the local Action Ledger. |
| `gcp-am-deploy-dependencies-dataproc` | `skills/gcp-am-deploy-dependencies-dataproc/` | Packages and deploys `gcp-spark-utils` and Python runtime dependencies for Managed Service for Apache Spark batch jobs. |
| `gcp-am-generate-spark-fs-mappings` | `skills/gcp-am-generate-spark-fs-mappings/` | Generates Spark filesystem mapping configurations (RouterFileSystem or Hadoop ViewFS) from `fs-mappings.json`. |
| `gcp-am-map-proprietary-code-dbx` | `skills/gcp-am-map-proprietary-code-dbx/` | Translates Databricks runtime APIs (`dbutils.*`), notebook magics (`%run`, `%sql`, `%fs`), and catalog statements. |
| `gcp-am-map-tables` | `skills/gcp-am-map-tables/` | Compiles and resolves source-to-Google Cloud table mappings (`tables.yaml`) via the Table Mapping CLI. |
| `gcp-am-migrate-dbx-jupyter-notebook` | `skills/gcp-am-migrate-dbx-jupyter-notebook/` | Migrates individual Databricks Jupyter Notebooks (`.ipynb`) to Google Cloud–compatible workloads. |
| `gcp-am-migrate-dbx-notebooks` | `skills/gcp-am-migrate-dbx-notebooks/` | Orchestrates batch migration of discovered Databricks notebooks and scripts from `workspace-objects.json`. |
| `gcp-am-migrate-dbx-python-file` | `skills/gcp-am-migrate-dbx-python-file/` | Migrates individual Databricks Python scripts (`.py`) to Google Cloud–compatible PySpark workloads. |
| `gcp-am-prepare-test-data` | `skills/gcp-am-prepare-test-data/` | Generates deterministic synthetic test datasets and seeds development environments for migration validation. |
| `gcp-am-translate-dbx-jobs` | `skills/gcp-am-translate-dbx-jobs/` | Translates Databricks job definitions and task dependencies into Cloud Composer Apache Airflow DAGs. |
| `gcp-am-translate-python-code-unit-dbx` | `skills/gcp-am-translate-python-code-unit-dbx/` | Translates individual PySpark code units, including Spark/Snowflake connectors, to Google Cloud PySpark. |
| `gcp-am-translate-sql` | `skills/gcp-am-translate-sql/` | Translates Databricks/Spark SQL and Snowflake SQL queries to BigQuery GoogleSQL or Spark SQL. |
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
    give the agent workstation credentials only for dedicated development or
    sandbox Databricks, Snowflake, and Google Cloud environments, never for QA,
    staging, or production. Promote generated artifacts to production through
    human-reviewed pull requests and your own CI/CD pipelines.
-   **Production discovery runs separately from the agent.** For production
    (`reference: true`) and other non-development Databricks accounts, the
    discovery workflow does not run `dbx-dump` or `gcp-dama-fetch-table-tags`
    from the agent session. Instead, a Databricks administrator runs `dbx-dump`
    on a separate host, reviews the output for hardcoded secrets or sensitive
    data, and copies it into the migration project. The agent then validates
    `databricks-account.json`, runs `gcp-dama-code-lineage run --account-file`
    offline (skipping unchanged files on incremental dump refreshes), and
    compiles table mappings. Direct agent-run `dbx-dump` is scoped to dedicated
    development environments (`development: true` and not `reference: true`).
-   **Validation uses non-production test data.** Validate against synthetic
    data from the `gcp-am-prepare-test-data` skill or against isolated
    non-production copies, not against production or regulated data. In the
    `gcp-bqms-validation` configuration, set a short `resultTtlHours` value (for
    example, `resultTtlHours: 24`) so that per-run comparison and mismatch
    tables in BigQuery, which can contain sampled rows, expire automatically.
    This setting doesn't delete files staged in Cloud Storage or local
    validation output directories, so remove those separately.

### Pinning and mirroring external downloads

For production, regulated, or egress-restricted environments, pin versions,
verify integrity digests, and mirror external artifacts instead of pulling
floating versions from public registries at runtime:

-   **Companion Python CLIs (`uv tool install` / `uvx`)**: Pinning only a
    top-level version (for example,
    `uv tool install "gcp-dama-tools[cli,lineage]==<version>"`) still leaves
    transitive dependencies unpinned. For exact transitive versions and SHA-256
    hashes, install from the checked-in lockfiles (`packages/*/uv.lock`) with
    `uv sync --frozen --all-extras` in each package directory (or
    `--extra cli --extra lineage` / `--extra cli` for only the CLI extras), then
    add each `packages/<package>/.venv/bin` directory to `PATH` or run the CLIs
    with `uv run --frozen`. `uv sync --frozen` downloads the exact files
    recorded in the lockfiles from PyPI, so for an enterprise PyPI mirror
    (`UV_INDEX_URL`) or an offline vetted wheelhouse (`UV_FIND_LINKS` with
    `--no-index`), export the hashed third-party dependencies with `uv export
    --frozen --all-extras --no-emit-project --no-emit-local --format
    requirements.txt`, install them with
    `uv pip install --require-hashes -r <requirements.txt>` (or
    `pip install --require-hashes -r <requirements.txt>`), and install locally
    built, checksum-verified first-party wheels separately with `--no-deps`.
-   **Standalone scripts (PEP 723)**:
    `packages/gcp_dama_tools/code_lineage/lineage.py` and the
    `gcp-am-prepare-test-data` scripts declare their dependencies inline and
    ship a `<script>.lock` next to each script. `uv run --locked <script>`
    installs the exact versions and SHA-256 hashes of that lock from PyPI, and
    stops instead of resolving new versions when the lock does not match the
    script. This needs `uv` 0.11.4 or later; older versions resolve floating
    versions when the lock is missing. The lock records direct
    `files.pythonhosted.org` URLs, so `UV_INDEX_URL`, `UV_DEFAULT_INDEX` and
    `UV_FIND_LINKS` (even with `--no-index`) do not redirect these downloads.
    For an enterprise PyPI mirror or an offline vetted wheelhouse
    (`UV_FIND_LINKS` with `--no-index`), export the hashed requirements with `uv
    export --frozen --script <script> --format requirements.txt -o
    <requirements.txt>`, install them into a virtual environment with
    `uv pip install --require-hashes -r <requirements.txt>`, and run the script
    with that environment's `python`. Ambient uv settings (a `uv.toml`, an
    enclosing `pyproject.toml`, or `UV_*` variables such as `UV_FROZEN=1`,
    `UV_CONFIG_FILE`, `exclude-newer`, `prerelease` or `resolution`) can make
    `uv run --locked` fail even when the lock matches; retry with
    `UV_NO_CONFIG=1` (plus `UV_SYSTEM_CERTS=1` if needed) and the conflicting
    `UV_*` variables unset, still with `--locked`.
-   **Plugin and skill installation (Claude Code, Antigravity, Cursor, Codex,
    `plugins` CLI, `skills.sh`)**: Avoid floating branch, `npx plugins add`, or
    `npx skills add` installs in locked-down environments. Instead, clone this
    repository (or an internal mirror) at a specific release tag or full
    40-character commit SHA (`git checkout <commit-sha>`) and install the plugin
    from that local checkout (or an internal marketplace mirror), or copy
    `skills/` directly into your agent harness's local skills directory without
    invoking `npx`.
-   **BQMS Validation CLI (`bqms-validation-standalone.zip`)**: Install a pinned
    version, verify its SHA-256 digest before unzipping against a value recorded
    during your own release vetting, and optionally mirror the verified archive
    internally; see `skills/gcp-bqms-validation/SKILL.md`.
-   **Delta Lake Spark packages (`io.delta:delta-spark_*`)**:
    `spark.jars.packages` downloads JARs from Maven Central at job startup
    without checksum verification. Pre-stage verified JARs in Cloud Storage, use
    a custom Spark container image, or configure an internal Maven mirror
    instead; see `skills/gcp-da-hosted-spark/SKILL.md`.
-   **RouterFileSystem JAR (`io.lakefs.routerfs.RouterFileSystem`)**: Generated
    Spark configurations need this third-party JAR for scheme-qualified source
    URIs (mount-path mappings use Hadoop's built-in `ViewFileSystem`). Build it
    from a pinned commit SHA, verify its SHA-256 checksum, and stage it in Cloud
    Storage; see `skills/gcp-am-generate-spark-fs-mappings/SKILL.md`.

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

Use of Google Cloud services orchestrated by these tools (including BigQuery,
BigQuery Migration Service, Managed Service for Apache Spark, Cloud Composer,
Lakehouse Runtime Catalog, Cloud Storage, and Secret Manager) is governed by the
[Google Cloud Terms of Service](https://cloud.google.com/terms) and the
applicable
[Service Specific Terms](https://cloud.google.com/terms/service-terms).
