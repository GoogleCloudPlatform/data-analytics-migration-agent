---
name: gcp-da-infrastructure
description: >-
  Create GCP Data Analytics infrastructure for development, testing and
  production.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# GCP Data Analytics Infrastructure

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Ground rules

1.  Always activate `gcp-da-migration` skill first.
2.  Never copy scripts from other agent skills to the migration project. Use
    them directly from the skill directory.
3.  Use new naming convention for GCP services introduced in 2026:
    -   Cloud Composer is now Hosted Airflow
    -   Dataproc is now Hosted Spark
    -   BigLake Iceberg REST Catalog is now Lakehouse Runtime Catalog *Very
        important*: keep this mapping in mind when working with terraform
        templates, documentation, examples, etc.
4.  Before using any of the scripts, make sure you are authenticated with GCP
    CLI (gcloud).
5.  Whenever possible use Terraform for provisioning resources. Use scripts only
    when Terraform is not available.
6.  When creating GCP resource names or other resource names, avoid adding
    suffixes that describe resource type, e.g. use `data-warehouse-prod` instead
    of `data-warehouse-prod-bucket` for GCS bucket.

## Introduction

This skills represents recommended GCP Data Analytics infrastructure setup for
development, testing and production.

It follows recommended practice to setup separate projects for development,
testing and production.

For each environment, it will assist user in creating all necessary resources
like

-   GCP Projects
-   Hosted Airflow environments
-   Cloud Storage buckets
-   IAM policies
-   Service Accounts
-   BigQuery
-   Lakehouse Runtime Catalogs

## Environments Overview

See `gcp-da-migration/references/environments.md` to learn more about
environments and their meaning in migration projects.

We'll be helping user create and manage resources for each environment. Ask the
user explicitly which environments they want to create from the available
environments.

You *have to* match environment names used in Terraform with the ones specified
in `source/environments.yaml` or `gcp/environments.yaml` file.

*Important* Before proceeding with any environment creation, read
`gcp/<ENVIRONMENT_NAME>/instructions.md` to understand the environment's purpose
and any specific setup requirements.

After finishing, update instructions.md with description of changes you made and
any extra information the user might need to know about the environment.

## General Terraform environments layout example

```text
gcp/infrastructure/
├── modules/                     # Reusable infrastructure blocks
│   ├── network/                 # e.g., VPCs, Subnets
│   │   ├── main.tf
│   │   ├── variables.tf
│   │   └── outputs.tf
│   └── airflow/                 # Hosted Airflow environments
│       ├── main.tf
│       ├── variables.tf
│       └── outputs.tf
│   └── ...
├── environments/                # Isolated environment configurations
│   ├── dev/
│   │   ├── backend.tf           # Points to the DEV state file
│   │   ├── main.tf              # Calls the modules with DEV variables
│   │   ├── variables.tf
│   │   └── terraform.tfvars     # DEV specific values (e.g., machine_type = "small")
│   ├── ...
│   └── prod/
│       ├── backend.tf           # Points to the PROD state file
│       ├── main.tf
│       ├── variables.tf
│       └── terraform.tfvars     # PROD specific values (e.g., machine_type = "large")
```

## Infrastructure setup steps

Follow steps below for creating any infrastructure setup.

### Infrastructure plan

1.  Analyze all the migration patterns under `migration/patterns/**.md` to learn
    more about scope of migration
2.  Analyze any tables translation configuration YAML file under
    `migration/*.yaml` to learn more about destinations for tables.
3.  Determine GCP regions to provision infrastructure in. Ask user for preferred
    regions. 3a. If source is Databricks, analyze regions where DataBricks
    workspaces are located based on
    `source/*/databricks/*/databricks-account.json` files. Suggest similar
    region for GCP environments as a starting proposition.
4.  Suggest appropriate GCP Data Analytics infrastructure setup, configurations
    and resource creation plan based on the result of this analysis.
5.  Ask user to confirm the plan or work through any changes.
6.  If user agrees, work step by step to deploy Terraform plan.

### Projects

-   Create at least one top level GCP project with Terraform. Activate necessary
    APIs.
-   Ask user if they want to use existing projects instead of creating new ones.
    If not ask them for:
    -   project name prefix that can be used to create new projects for each
        environment.

### Network

-   Use a dedicated, non default, data analytics VPC network for each
    environment unless instructed otherwise.
-   **MANDATORY**: ALWAYS perform a discovery of existing VPCs and Subnets in
    the target project using `gcloud compute networks list` and `gcloud compute
    networks subnets list --network <NETWORK_NAME>` before proposing any
    infrastructure or orchestration changes (like Airflow DAGs).
-   **NEVER** assume a `default` network exists. If the `default` network is
    missing or if multiple networks exist, you MUST explicitly ask the user
    which one to use and verify it has Private Google Access enabled.
-   Only create any resources in the VPC network, never expose any GCP resources
    to the public internet.
-   **Dataproc Internal Ingress Firewall Rule**: Dataproc Serverless requires
    internal communication between Spark driver and executor containers on the
    VPC subnet. Verify or create `allow-internal-dataproc` allowing
    `tcp:0-65535,udp:0-65535,icmp` for the subnet's CIDR range.

### Resource Naming and IDs

-   **Case Sensitivity**: Many GCP resource IDs (like Dataproc Batch IDs) only
    allow lowercase letters, numbers, and hyphens.
-   **Normalization**: When generating IDs from dynamic variables (e.g., Airflow
    `run_id` or `ts_nodash`), ALWAYS apply normalization:
    -   Use `.lower()` to ensure lowercase.
    -   Replace invalid characters (like `:`, `+`, `.`) with hyphens `-`.
    -   Example for Dataproc Batch ID: `batch-{{ run_id | lower | replace(":",
        "-") | replace("+", "-") }}`.

### IAM and Service Accounts

-   Whenever possible use dedicated service accounts for each service and each
    environment.
-   **Service Account Management**: To avoid creating too many service accounts,
    ALWAYS follow this process:
    1.  **Ask the user** if there is an existing Service Account (Service
        Principal) they want to use for the migration or specific job.
    2.  If the user provides an existing Service Account: a. Verify if it has
        the appropriate permissions for the task. b. If permissions are missing,
        attempt to add them to the existing Service Account. c. If you do not
        have sufficient permissions to add IAM roles, inform the user and ask
        them to add the required permissions manually. d. Once permissions are
        verified/added, proceed with the migration using this Service Account.
    3.  If the user does not specify a Service Account after being asked,
        proceed with creating a new dedicated Service Account with minimal
        required permissions.
-   Only grant minimal required permissions to each service account, add access
    only for resources that are required for the service to function, do not
    grant project level permissions or general grants unless required.
-   NEVER assume that some Service Account should be used without user
    confirmation.
-   **Migrated Job Identity**: Jobs migrated from Databricks should run under a
    GCP Service Account. This identity requires:
    -   `roles/dataproc.worker` for execution.
    -   `roles/bigquery.dataEditor` for writing to target datasets.
    -   `roles/bigquery.jobUser` for creating BigQuery jobs (required for data
        loading).
    -   `roles/storage.objectAdmin` on the **temporary GCS bucket** used for
        BigQuery `indirect` writes.
    -   **MANDATORY**: If this identity is also used by an orchestrator (like
        Cloud Composer) to launch jobs, it MUST have the
        `roles/iam.serviceAccountUser` role on itself (self-impersonation) or
        the orchestrator's service account must have this role on the job
        identity.
    -   Composer's Service Account must have `roles/iam.serviceAccountUser` on
        this identity.

### BigQuery

-   Enable BigQuery API in the project.
-   Try to maintain BigQuery dataset names same as soure system schemata names
    to minimmize any SQL changes. Ask user if they want to change anything.
-   **Generic Dataset Location Matching**: Inspect the location of pre-existing
    input datasets and set `dataset_location` in Terraform to match the same GCP
    region (e.g., `us-central1`). Avoid defaulting target datasets to
    multi-region `US` when source/input datasets reside in a single region.
-   Unless table is created as part of a pipeline, migrate it by writing its DDL
    file to `gcp/ddl/<dataset>/<table>.sql` as `CREATE TABLE IF NOT EXISTS` with
    the same schema and name, qualified as `<dataset>.<table>` only (no project)
    so that the same file works in every environment, and applying that file
    with `gcp-dama-tablemap apply-ddl --ddl-file gcp/ddl/<dataset>/<table>.sql`
    (never `bq query`), following **Applying DDL files** in
    `gcp-da-migration/references/migration_process.md` §4. Run this only in the
    development environment (`development: true` and not `reference: true`);
    every other environment is read-only for the agent and changes only through
    the customer's CI/CD (see `gcp-da-migration/references/environments.md`).
    For the other environments, hand the file over for CI/CD.
-   **Table labels**: if
    `gcp-dama-tablemap get <source_fqn> --technology databricks` (the full
    command is in the `gcp-am-map-tables` skill) returns `labels`, create the
    table with them in `OPTIONS (labels = [...])`. This applies to both
    `CREATE TABLE` and `CREATE OR REPLACE TABLE`.
-   **Column descriptions and metadata column tags**: declare every column that
    has `columns[].description` in the same output with that description, as the
    `gcp-am-translate-sql` skill's tags DDL pattern says (string-literal
    escaping, `CREATE OR REPLACE TABLE`, and tables that already exist). It
    carries the Databricks column comment and the column's non-governed tags,
    because BigQuery has no column labels.

### Lakehouse Runtime Catalog

-   If the destination data format is Iceberg, create a Lakehouse Runtime
    Catalog for each environment.
-   Use the following example:

```terraform
resource "google_storage_bucket" "bucket_for_my_iceberg_catalog" {
  name          = "my_iceberg_catalog"
  location      = "us-central1"
  force_destroy = true
  uniform_bucket_level_access = true
}

resource "google_biglake_iceberg_catalog" "my_iceberg_catalog" {
    name = google_storage_bucket.bucket_for_my_iceberg_catalog.name
    catalog_type = "CATALOG_TYPE_GCS_BUCKET"
    credential_mode = "CREDENTIAL_MODE_VENDED_CREDENTIALS"
    primary_location = "us-central1"
    depends_on = [
      google_storage_bucket.bucket_for_my_iceberg_catalog
    ]
}

# The BigLake service account needs Storage Object User on the catalog bucket.
# The `google_biglake_iceberg_catalog` resource does not automatically export
# this service account, so it must be passed in as a variable.
# Format: blirc-<PROJECT_NUMBER>-<ID>@gcp-sa-biglakerestcatalog.iam.gserviceaccount.com
resource "google_storage_bucket_iam_member" "biglake_catalog_sa_storage_user" {
  bucket = google_storage_bucket.bucket_for_my_iceberg_catalog.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${var.biglake_service_account}"
}
```

-   Make sure Dataproc compute service account
    (`<project-number>-compute@developer.gserviceaccount.com`) has the
    `roles/biglake.admin` IAM role to manage the catalog.
-   Note that before writing tables, you may need to explicitly create a
    namespace (e.g., `default`) in the catalog using `gcloud alpha biglake
    iceberg namespaces create default --catalog=...`.
-   Make sure BigQuery API and BigLake API are enabled in the project.

### Consistency checks

1.  **Service Principal (Service Account) Management**:
    -   **MANDATORY: ALWAYS ask the user** for the specific Service Account they
        want to use for the migration.
    -   **NEVER** assume an existing service account is suitable or intended for
        use just because it exists in the project.
    -   **NEVER** default to a service account without explicit confirmation
        from the user in the current session.
    -   If the user does not have a preference, you MUST propose a name and the
        specific list of permissions required, then wait for their approval
        before creating or using it.
    -   **MANDATORY IAM CHECK**: For Dataproc Serverless or
        Composer-orchestrated jobs, the Service Account MUST have the
        `roles/iam.serviceAccountUser` role granted to **itself**
        (self-impersonation). Without this, the job will fail with a 400 "User
        not authorized to act as service account" error.
    -   A migration implementation is considered "underspecified" until a
        service account is explicitly confirmed by the user.

### Hosted Airflow

-   Create one composer 3.x instance per environment.
-   Use dedicated composer service account.
-   Verify that the chosen Composer Service Account has all required
    permissions:
    -   `roles/bigquery.dataEditor` and `roles/bigquery.jobUser` for the target
        datasets.
    -   `roles/iam.serviceAccountUser` for the orchestrator to act as the
        execution identity.
-   Verify target networks, subnets, and buckets exist and are accessible by the
    Service Account.

## Environment Definitions

### Dev

This environment is used for development and developer testing of the migration
process. It should generally use small instances of resources and should be used
for testing purposes only.

### Test

This environment is used for testing of the migration process. It should
generally use medium instances of resources and should be used for testing
purposes only.

Developers should avoid having direct access to this environment, its resources
should only be provisioned and deployed to via CI/CD pipelines that are as
identical as possible to the production.

### Prod

This environment is used as production destination environment for the migration
process. It should generally use large instances of resources and should be used
for production purposes only. Developers should not have direct access to this
environment, it should only be provisioned and deployed to via CI/CD pipelines.
