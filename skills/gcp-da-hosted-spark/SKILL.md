---
name: gcp-da-hosted-spark
description: >-
  Important instructions how to write Spark code in Python or Scala and to
  deploy them and run on GCP Hosted Spark (formerly Dataproc).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Instructions for writing Spark code

1.  **Spark BigQuery Connector**:

    -   **AVOID Manual JARs**: When using Dataproc Serverless (Runtime 2.x+), do
        NOT manually add `spark-bigquery-with-dependencies` via
        `spark.jars.packages` or `jar_file_uris`. This often causes
        `ServiceConfigurationError` conflicts with the built-in connector. Rely
        on the cluster's default version.
    -   **GCS Staging and Table Layout**: Ensure a `temporaryGcsBucket` (bare
        bucket name without `gs://`) and
        `.option("enableListInference", "true")` (required for Parquet `ARRAY`
        columns to avoid `Schema mismatch ... list.element`, no-op otherwise;
        keep the default Parquet `intermediateFormat` on Dataproc Serverless
        2.3) are provided on indirect Spark writes to BigQuery. Within an
        Agentic Migrations project, derive `writeMethod`, `partitionField`,
        `partitionType` (or `partitionRange*`), and `clusteredFields` from the
        target table's `gcp-dama-tablemap get` payload per
        `gcp-am-translate-python-code-unit-dbx` so load jobs match `gcp/ddl/`.

    -   **Fresh Reads**: Pass `.option("enableReadSessionCaching", "false")` on
        Spark BigQuery table reads so repeated reads within the same JVM do not
        reuse stale cached Storage Read API sessions after writes.

2.  **SQL Sanitization**:

    -   GCP project IDs often contain dashes (e.g., `my-project-123`).
    -   **MANDATORY Context-Specific Escaping**:
        -   **Spark SQL Queries**: ALWAYS wrap project-qualified table names in
            backticks (e.g., `` `project-id`.dataset.table``) when writing raw
            SQL strings (e.g., `spark.sql("SELECT ...")`) to prevent
            `ParseException`.
        -   **BigQuery Connector API**: NEVER use backticks when providing table
            names to connector methods (e.g.,
            `.save("project-id.dataset.table")` or `.option("table",
            "project-id.dataset.table")`). The connector handles project IDs
            with dashes internally; adding backticks will cause an `Invalid
            resource name` error.

3.  **Dataproc Serverless Batch Submission Rules**:

    -   **Runtime Version & Batch Type (`--version`)**: Always pass `--version`
        explicitly (`--version=2.3`) when running
        `gcloud dataproc batches submit` (Runtime `2.3` ships `fsspec=2025.3`
        and `gcsfs=2025.3`, which is required by `gcp_spark_utils` for `gs://`
        URI handling). Note that `pyspark-notebook` batches are only supported
        on Dataproc Serverless runtime `3.0+`; migrated `.py` scripts must be
        submitted as standard `pyspark` batches
        (`gcloud dataproc batches submit pyspark ... --version=2.3`).
    -   **Staging & Dependencies Bucket Syntax**: When running `gcloud dataproc
        batches submit pyspark` with local files or scripts, you MUST specify
        both `--staging-bucket` and `--deps-bucket` flags (e.g.,
        `--staging-bucket=my-staging-bucket
        --deps-bucket=gs://my-staging-bucket`). The `--staging-bucket` argument
        expects a **raw bucket name** without `gs://` prefix, whereas
        `--deps-bucket` accepts `gs://` URIs. Omitting these flags causes
        submission to fail.
    -   **Internal Subnet Ingress Firewall Rule**: Dataproc Serverless Spark
        driver and executor nodes require internal communication across dynamic
        high ports (TCP, UDP, ICMP). Ensure the target VPC subnet has an
        internal ingress firewall rule (e.g., `allow-internal-dataproc`)
        allowing source ranges equal to the subnet's primary IP range
        (`ipCidrRange`).
    -   **Delta Lake Spark Packages**: When running workloads that read or write
        Delta Lake format tables on Dataproc Serverless, you MUST configure the
        Delta Spark extension and Delta Catalog in Spark properties (e.g., via
        `--properties` flag or `runtime_config.properties`) and provide the
        Delta Lake JARs: by default through `spark.jars.packages` (see the
        mapping below), or through a user-provided source (see **Pre-staged
        JARs, Custom Images & Internal Mirrors**).
        -   **Version & Scala Mapping**:
            -   **Dataproc Serverless 2.1** (Spark 3.4.x / Scala 2.12):
                `spark.jars.packages=io.delta:delta-spark_2.12:2.4.0`
            -   **Dataproc Serverless 2.2** (Spark 3.5.x / Scala 2.13):
                `spark.jars.packages=io.delta:delta-spark_2.13:3.2.0`
            -   **Dataproc Serverless 2.3** (Spark 3.5.x / Scala 2.13):
                `spark.jars.packages=io.delta:delta-spark_2.13:3.2.1`
        -   **Required Spark Extensions & Catalog**:
            -   `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`
            -   `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`
        -   **Pre-staged JARs, Custom Images & Internal Mirrors**:
            `spark.jars.packages` resolves `io.delta:delta-spark_*` and its
            transitive dependencies from Maven Central at job startup without
            hash verification. When the user or the project's environment
            configuration (for example `gcp/<env>/instructions.md` or
            `gcp/infrastructure/` in an Agentic Migrations project) provides
            pre-staged Delta Lake JAR Cloud Storage URIs, a custom Dataproc
            container image that includes Delta Lake, or a custom
            `spark.jars.ivySettings` file for an internal Maven mirror, use it
            and omit `spark.jars.packages`: pass the JAR URIs via `--jars` /
            `pyspark_batch.jar_file_uris`, the image via `--container-image` /
            `runtime_config.container_image`, or the Ivy settings via
            `spark.jars.ivySettings` (`spark.jars.repositories` alone neither
            disables the Maven Central fallback nor authenticates to a private
            Artifact Registry Maven repository). Otherwise keep the default
            `spark.jars.packages`, and suggest pre-staging verified JARs to the
            user for production or egress-restricted environments.
    -   **Lakehouse Runtime Catalog (formerly BigLake Iceberg REST Catalog)**
        (`targetFormat: iceberg`, Dataproc Serverless 2.3.10+):
        -   Set
            `dataproc.lakehouse.catalog.<catalog_name>=projects/<project>/catalogs/<catalog_id>`
            in `--properties` or `runtime_config.properties` (without a
            `dataproc:` prefix). Dataproc automatically resolves the REST
            catalog properties (including `vended-credentials` when enabled on
            the catalog) and loads `IcebergSparkSessionExtensions` by default.
        -   Do not add Iceberg `spark.jars.packages` or set
            `spark.sql.defaultCatalog` (which breaks 2-part `spark_catalog`
            references).
        -   Set `<catalog_name>` to the first segment of `targetName` from
            `gcp-dama-tablemap get`, and wrap `<catalog_name>` in backticks in
            Spark SQL and `spark.table(...)` whenever it contains hyphens.
        -   When the same batch also uses Delta Lake, set
            `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions`
            (Delta keeps `spark_catalog`), because setting
            `spark.sql.extensions` replaces the runtime default. When passing
            comma-joined values to `gcloud ... --properties`, use an alternate
            delimiter (for example
            `--properties="^#^dataproc.lakehouse.catalog.<catalog_name>=...#spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"`);
            Composer's `runtime_config.properties` dict needs no escaping.
    -   **Tables Created Inside the Job**: Tables the job creates and reads
        itself (scratch, staging, or checkpoint tables written with
        `saveAsTable`) are not in the table mapping; choose their location in
        the migration plan. If they stay in `spark_catalog`, pass
        `spark.sql.warehouse.dir=gs://<bucket>/<path>` in the batch Spark
        properties (`--properties` or `runtime_config.properties`); without it
        they land on the driver's local disk.
