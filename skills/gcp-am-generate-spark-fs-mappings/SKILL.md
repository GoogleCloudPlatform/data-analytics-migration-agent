---
name: gcp-am-generate-spark-fs-mappings
description: >-
  Generates Spark filesystem mapping configuration (RouterFileSystem or Hadoop ViewFS) from fs-mappings.json.
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# gcp-am-generate-spark-fs-mappings

This skill reads the `fs-mappings.json` file and generates a configuration file
for configuring either RouterFileSystem or Hadoop ViewFS for the Spark
orchestrator.

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Execution Context

This skill should be executed by the calling agent or a specialized subagent.

## Dependencies

*   `gcp-am-action-ledger`

## Inputs

*   `fs-mappings.json` file in the project root.
*   `OUTPUT_FORMAT`: Either `json` (default) or `conf`.

## Instructions

1.  **Check Prerequisites**:

    *   This skill requires the presence of `fs-mappings.json` in the project
        root.
    *   If the file is missing, fail the skill and instruct the user that
        filesystem mappings are required. Provide them with the following
        example to guide their creation:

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

    *   Explicitly instruct the user that they must copy this file to a GCP
        bucket so it is accessible from code running on Managed Spark (or offer
        to upload it to a bucket on their behalf).

2.  **Generate Configuration (`gcp-spark-utils-mapper-cli`)**:

    *   Verify the CLI options with `gcp-spark-utils-mapper-cli --help`. If
        `gcp-spark-utils-mapper-cli` returns `command not found`, follow the
        `## Tool Bootstrap` instructions in `gcp-da-migration-doctor` to install
        the migration CLIs (or run `gcp-da-migration-doctor` to diagnose missing
        prerequisites).
    *   Run `gcp-spark-utils-mapper-cli` to generate the configuration from
        `fs-mappings.json` in the desired output format (`json` or `conf`).
    *   Pass `--noenable_fallbacks` unless the user asks for
        `--enable_fallbacks`. Fallbacks send paths that no mapping covers to the
        local disk of the Spark driver and executors instead of failing, and
        earlier `gcp-spark-utils` releases turn them on by default.
    *   The CLI fails with a usage error if a mapping cannot be expressed safely
        in Hadoop/Spark configuration: an unsupported `source_uri` scheme such
        as `file:/` (Spark routing accepts only `abfs`, `abfss`, `adl`, `dbfs`,
        `s3`, `wasb`, and `wasbs`), a `source_mount` that is not a `/mnt/<name>`
        path of plain segments, or any mapping value containing `${`, a
        backslash, or a control character. Do **not** edit `fs-mappings.json` in
        place (which can break runtime `dbutils.fs` lookups); instead pass a
        filtered copy of `fs-mappings.json` omitting the incompatible mappings,
        and tell the user which paths Spark will not route.
    *   Write the resulting `spark-fs-mappings.json` or `spark-fs-mappings.conf`
        to the project root directory.
    *   **RouterFileSystem JAR**: The CLI routes `source_mount` mappings through
        Hadoop's built-in `ViewFileSystem` and scheme-qualified `source_uri`
        mappings through `io.lakefs.routerfs.RouterFileSystem`, which needs a
        third-party JAR on the Spark classpath. If the generated configuration
        sets `io.lakefs.routerfs.RouterFileSystem` (in any
        `spark.hadoop.fs.<scheme>.impl` key), ask the user for the Cloud Storage
        URI of a vetted `hadoop-router-fs` assembly JAR (built from a pinned
        commit SHA and checked against its SHA-256 digest), and report it with
        the output so the Spark job loads it via Dataproc `--jars` /
        `pyspark_batch.jar_file_uris`. Never search for, download, or build the
        JAR yourself.

3.  **Post-Action Logging**:

    *   Invoke `gcp-am-action-ledger` with command `log_action` to record
        `--category="configuration"`, `--action="generated"`, the source
        `--artifact="fs-mappings.json"`, a detailed `--state_change` narrative
        (e.g., generated Spark ViewFS/RouterFileSystem configuration from
        fs-mappings), and structured `--data` containing the output
        configuration path.

## Outcomes

*   `spark-fs-mappings.json` or `spark-fs-mappings.conf` file in the project
    root.
*   A recorded configuration transformation entry in the Action Ledger.
