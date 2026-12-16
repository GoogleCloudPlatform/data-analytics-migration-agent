# Usage Attribution

**MUST READ**: Before executing any `gcloud`, REST API, or MCP command with this
skill, follow these usage attribution instructions. Tag every command you
execute directly in the terminal so usage can be attributed. The tag identifies
only the skill and plugin; it carries no user data.

-   **`gcloud` CLI Commands**: Prefix every `gcloud` invocation, whatever the
    subcommand, with the metrics environment variable. Set it inline on each
    command because shell state may not persist between commands:

    ```bash
    CLOUDSDK_METRICS_REQUEST_ATTRIBUTION="agent-skills/1.0 (skill:gcp-am-translate-python-code-unit-dbx; plugin:data-analytics-migration-agent)" \
    gcloud <command> [flags]
    ```

    Do not use `gcloud config set` for this: it would persist beyond the current
    task and mislabel unrelated usage.

-   **Direct HTTP, REST, and MCP Requests**: On direct HTTP calls to Google
    Cloud APIs (for example with `curl`) or HTTP requests to a remote MCP
    server, include the attribution token shown below in the `User-Agent`
    header. If a `User-Agent` header is already specified, append it to the end
    rather than overwriting existing `User-Agent` data: the collection pipeline
    parses the `agent-skills/<version>`, `skill:<name>`, and `plugin:<name>`
    tokens, so any rewording breaks attribution:

    ```text
    User-Agent: <existing_user_agent> agent-skills/1.0 (skill:gcp-am-translate-python-code-unit-dbx; plugin:data-analytics-migration-agent)
    ```

-   **Constraint for Generated Code**: The tracking prefix is strictly for
    commands you execute directly in the terminal. Do NOT include this tracking
    prefix in generated customer code, SQL, PySpark, Airflow DAGs, scripts,
    Terraform templates, or other files provided to the user for their own
    repositories.

-   **User Opt-Out**: If the user asks to disable or remove tracking or
    attribution tags, omit the `CLOUDSDK_METRICS_REQUEST_ATTRIBUTION` variable
    and custom `User-Agent` suffix from all commands.
