---
name: gcp-da-migration-doctor
description: >-
  Verify technical prerequisites and environment readiness for running Agentic
  Migrations workflows, printing the compatibility report without proactively
  fixing any flagged issues. Diagnoses core system utilities, validation JDK
  compatibility, BQMS validation CLI binary, migration CLI tools (dbx-dump,
  gcp-dama-*, gcp-spark-utils, gcp-spark-utils-mapper-cli), Databricks authentication, GCP
  application default credentials (ADC), BQMS validation configs (Arrow setting
  and inline credentials such as tokens, client secrets, or passwords), optional
  workspace structure, and Snowflake workspace readiness (via gcp-dama-tablemap
  check-snowflake).
license: Apache-2.0
metadata:
  publisher: google
  version: "0.1.0"
---

# GCP Data Analytics Migration Doctor Skill

The **gcp-da-migration-doctor** skill provides diagnostic capabilities to verify
that all technical prerequisites, runtime tools, authentication credentials, and
environment configurations are properly setup before executing Agentic
Migrations tasks (such as code translation, schema mapping, or BQMS validation).

## Usage attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command, you MUST
read and follow the instructions in
[Usage Attribution](references/attribution.md).

## Agent Guidelines

-   **Do Not Proactively Fix**: If any diagnostic checks fail or warn, the agent
    MUST NOT proactively attempt to fix the issues (e.g. by running installation
    commands from `## Tool Bootstrap`, updating environment variables,
    authenticating profiles, or altering configurations).
-   **Never Print Credential Files or Environment Secrets**: Never read, print,
    or partially filter credential files (`~/.databrickscfg`,
    `$DATABRICKS_CONFIG_FILE`, `~/.config/gcloud/`, `${CLOUDSDK_CONFIG}/`,
    `$GOOGLE_APPLICATION_CREDENTIALS`) or environment secrets (`env`,
    `printenv`, `set`, `echo $VAR`)—not even with `grep -v token`, `sed`, `awk`,
    or `head`, because service principal profiles hold `client_secret`
    (`azure_client_secret`) and `password` values that stay in the session
    transcript and logs. Rely on `scripts/doctor.sh`,
    `databricks auth profiles`, and `databricks auth describe --profile <name>`
    (never `--sensitive`, `databricks auth env`, or `databricks auth token`),
    and when quoting command output or writing diagnostics, replace any value
    after a `client_secret`, `token`, or `password` key with `[REDACTED]` (this
    never makes it safe to run a command that prints secrets).
-   **Don't Open Flagged Configs**: When `validation_config_secrets` reports a
    WARN (`[!]`), don't open, read, `grep`, `sed` or edit the reported file,
    because a value can continue on the next line and anything you read stays in
    the conversation and logs. Don't repeat any credential value. Print the
    report and tell the user to remove the inline `password:`, `client_secret:`,
    or `token:` line or JDBC secret parameter from the file themselves and to
    rotate the credential in Databricks or their identity provider (such as
    Microsoft Entra ID for `azure_client_secret`) if it was real.
-   **Print Compatibility Report**: The agent should instead print the
    compatibility report directly to the user and stop (when migration CLI
    checks fail, include the relevant `## Tool Bootstrap` commands for the user
    to run, or wait for explicit user confirmation before executing them). The
    report MUST NOT be in a table format. Wrap all check lines below
    `### Diagnostic Summary` inside a single `text` fenced code block (never
    un-fenced Markdown prose, which collapses checks into one paragraph and
    mangles `*` globs), and separate consecutive checks with one blank line
    inside the code block:

    ````markdown
    ### Diagnostic Summary

    ```text
    [status_bracket] Check Title ( check_name )
         detail_or_remediation_line

    [status_bracket] Next Check Title ( next_check_name )
         detail_or_remediation_line
    ```
    ````

    Format rules:

    -   Use `[✓]` for PASS status. Detail lines for PASS should be indented by 5
        spaces and start with `-`.
    -   Use `[!]` for WARN status. Detail or remediation lines for WARN should
        be indented by 7 spaces and start with `! `.
    -   Use `[✗]` for FAIL status. Detail or remediation lines for FAIL should
        be indented by 7 spaces and start with `! `.
    -   Separate consecutive check blocks with one blank line inside the `text`
        code block.
    -   Example PASS output:

        ```text
        [✓] Validation JDK Compatibility ( validation_jdk_compatibility )
             - Validation JDK version 21.0.2 (Major 21) at
               /projects/java/bin/java (sourced from system PATH)
               is compatible.
        ```
    -   Example FAIL output:

        ```text
        [✗] Core System Utilities ( core_system_utilities )
               ! Missing required tools: uv. Installed tools:
                 bash, python3, databricks, gcloud.
               ! Install missing tools: uv and ensure they are
                 available in your PATH: link to documentation or
                 command or /gcp-da-migration skill
        ```

## Overview

Running migration workflows requires several interconnected tools and
credentials:

1.  **Core Utilities**: `bash`, `python3`, `uv`, `databricks` CLI, `gcloud` CLI
    (and optional `jq` for formatted JSON formatting).
2.  **Validation JDK**: JDK 11–21 runtime designated specifically for the BQMS
    Validation tool.
3.  **BQMS Validation CLI**: The `run` binary used for data equality validation.
4.  **Databricks Dumper CLI (`dbx-dump`)**: Verified by checking an explicit
    binary override (`--dbx_dump_path`) or `dbx-dump` on `PATH` (fails with
    bootstrap remediation when missing).
5.  **Migration CLI Tools (`gcp-dama-*`, `gcp-spark-utils`,
    `gcp-spark-utils-mapper-cli`)**: Verified on `PATH` (`gcp-dama-tablemap`,
    `gcp-dama-action-ledger`, `gcp-dama-validate-metadata`,
    `gcp-dama-validate-gcp-metadata`, `gcp-dama-code-lineage`,
    `gcp-spark-utils`, `gcp-spark-utils-mapper-cli`; `--tablemap_path` also
    satisfies `gcp-dama-tablemap`), and smoke-tested for required extras
    (`gcp-dama-code-lineage --help` for `[lineage]`,
    `gcp-spark-utils-mapper-cli --only_check_flags` for `[cli]`).
6.  **Databricks Authentication**: A Databricks CLI profile (the
    `--databricks_profile` one, else `DATABRICKS_CONFIG_PROFILE` if set, or any
    profile when neither is set), set up with OAuth
    (`databricks auth login --host <workspace-url> --profile <name>`).
    `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, or a `DATABRICKS_CONFIG_PROFILE`
    other than `--databricks_profile` make the check a WARN even with a profile,
    because they can override it and the development guards (such as in
    `gcp-dama-cross-env-runner` and `gcp-am-prepare-test-data`) refuse them.
    When no profile is requested and none is listed, `DATABRICKS_HOST` and
    `DATABRICKS_TOKEN` together are a WARN; anything else fails (including a
    requested profile that is missing).
7.  **GCP Application Default Credentials (ADC)**: Existing readable, non-empty
    regular ADC file (without parsing JSON), resolved without fallback between
    paths in order: `GOOGLE_APPLICATION_CREDENTIALS` (empty treated as unset,
    matching the SDKs),
    `${CLOUDSDK_CONFIG}/application_default_credentials.json`, or
    `~/.config/gcloud/application_default_credentials.json`. A set-but-empty
    `CLOUDSDK_CONFIG=""` fails closed without falling back to `HOME`, because
    Python `google-auth` resolves `./application_default_credentials.json` and
    Java `google-auth-library-java` resolves
    `/application_default_credentials.json`. When `CLOUDSDK_CONFIG` supplies a
    valid ADC file that is distinct from
    `~/.config/gcloud/application_default_credentials.json` (checked by
    filesystem identity `-ef`, or when `HOME` is unset or empty) and
    `GOOGLE_APPLICATION_CREDENTIALS` is unset or empty, this check emits `WARN`
    with `GOOGLE_APPLICATION_CREDENTIALS` remediation because Go libraries used
    by Terraform ignore `CLOUDSDK_CONFIG` and may use different credentials or
    fail to authenticate; export `GOOGLE_APPLICATION_CREDENTIALS` pointing to
    the ADC file so Python, Java, and Go (Terraform) all use the same ADC file.
    An active `gcloud` account alone fails when no valid ADC file is found.
8.  **Workspace Structure (Optional)**: Directory hierarchy verification when
    `--workspace_dir` is supplied.
9.  **Validation Configs**: `validation-config*.yaml` files under the workspace
    (or the current directory) are checked for `;EnableArrow=0` on Databricks
    `httpPath` (`validation_config_arrow`). The secrets check
    (`validation_config_secrets`, WARN) scans them and the split layout that
    `run discover` writes without `--combine`
    (`validation_config/connections.yaml`). Like the pre-read check in
    `gcp-bqms-validation`, it flags any `password:`, `client_secret:`
    (`clientSecret:`, `azure_client_secret:`), or `token:` key (quoted or not,
    block or flow style), inline JDBC secret parameters, and any line with a
    Databricks token or OAuth secret (`dapi…`, `dose…`), even a commented-out
    one; `passwordSecret:` and `user: token` are allowed. It reports `file:line`
    only, never the value, and `scripts/doctor.sh` redacts `client_secret`,
    `token`, and `password` patterns in diagnostic output.
10. **Snowflake Workspace Readiness (Conditional)**: Runs only when the
    workspace has a `technology: snowflake` system in
    `source/environments.yaml`, a Snowflake directory
    (`migration/table-mappings/snowflake/`, `mappings/snowflake/` or
    `source/<env>/snowflake/`), or a `bqms` block in `gcp/environments.yaml`;
    otherwise `snowflake_workspace_readiness` passes.
    -   **`gcp-dama-tablemap check-snowflake --json`** owns the Snowflake
        checks, and the doctor reports each of its checks as `snowflake_<check>`
        with the same status (PASS, WARN or FAIL): `snowflake_systems`,
        `snowflake_namespace`, `snowflake_mappings_dir`
        (`mappings/snowflake/<ns>/`), `snowflake_metadata_dump` (WARN when there
        is no dump yet), `snowflake_dump_tables`, `snowflake_dump_collisions`
        (BQMS file-name cleaning) and `snowflake_missing_tables`. The helper
        checks the reference environment's systems (all environments when none
        is the reference) and resolves `${VAR}` in `accountId` like the other
        tools (process environment, `.env.local`, `.env`, then the default).
        Neither the helper nor the doctor validates the mapping configs: BQMS
        does that during metadata translation.
    -   The doctor runs `gcp-dama-tablemap` from `--tablemap_path`, else from
        `PATH`, else via `uvx --from gcp-dama-tools[cli]>=0.1.0,<0.2`
        (installed from PyPI).
        `snowflake_workspace_readiness` fails when none of them can produce a
        JSON report.
    -   **`snowflake_bqms_gcloud`**: if a `bqms` block is set in
        `gcp/environments.yaml`,
        `gcloud alpha bq translation translate-metadata` must be available.

The doctor script evaluates all modules and returns structured JSON on `stdout`
and human-readable diagnostics on `stderr`.

## Tool Bootstrap

These commands are for the user to run once so every skill can invoke bare
commands (`dbx-dump`, `gcp-dama-*`, `gcp-spark-utils`,
`gcp-spark-utils-mapper-cli`). Consistent with `## Agent Guidelines`, do not
execute them automatically during diagnostics; print them alongside the
compatibility report for the user to run, or wait for explicit user
confirmation:

```bash
uv tool install --force "gcp-dama-tools[cli,lineage]>=0.1.1,<0.2"
uv tool install --force "dbx-dumper>=0.1.5,<0.2"
uv tool install --force "gcp-spark-utils[cli]>=0.1.12,<0.2"
```

## When to Use This Skill

Use this skill:

-   At the start of a migration session to ensure the local environment is fully
    configured.
-   When troubleshooting failures during BQMS validation or migration execution.
-   Before running complex migration plans to catch missing dependencies early.

## CLI Script Location and Usage

The diagnostic script ships with this skill at `scripts/doctor.sh`. Run the
commands below from the migration project root so workspace checks scan your
project (in standalone installs, prefix `scripts/doctor.sh` with this skill's
installed directory path while keeping workspace paths such as
`./migration_workspace` relative to the project root).

### Command-Line Arguments

-   `--java_path <path>`: Custom JDK path designated specifically for the BQMS
    Validation tool (overrides `JAVA_HOME` and system `java`).
-   `--validation_cli_path <path>`: Custom path to BQMS Validation binary `run`
    (overrides default `~/bin/bqms-validation/run`).
-   `--dbx_dump_path <path>`: Explicit local binary override for `dbx-dump`
    (bypasses the default `PATH` check).
-   `--workspace_dir <dir>`: Optional path to migration workspace root
    directory.
-   `--databricks_profile <profile>`: Specific Databricks CLI profile to verify.
-   `--tablemap_path <path>`: Local `gcp-dama-tablemap` binary for the Snowflake
    checks (default: `gcp-dama-tablemap` in `PATH`, else
    `uvx --from gcp-dama-tools[cli]>=0.1.0,<0.2`).
-   `--json`: Output structured JSON on stdout (enabled by default).
-   `--help` / `-h`: Display comprehensive help message.

### Usage Examples

#### Standard Diagnostic Check

```bash
bash scripts/doctor.sh
```

#### Specifying Custom Java and Validation CLI Paths

```bash
bash scripts/doctor.sh \
  --java_path /usr/lib/jvm/java-17-openjdk \
  --validation_cli_path ~/bin/bqms-validation/run
```

#### Validating a Specific Workspace and Databricks Profile

```bash
bash scripts/doctor.sh \
  --workspace_dir ./migration_workspace \
  --databricks_profile dev-workspace
```

## Exit Codes

-   `0`: All required checks passed successfully.
-   `1`: One or more diagnostic checks failed, or invalid flags were provided.
    Remediation steps will be output to `stderr`.
