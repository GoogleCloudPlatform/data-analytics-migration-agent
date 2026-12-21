# Support Policy

The Google Cloud Data Analytics Migration Agent operates under a **Three-Layer,
Two-Tier Hybrid** model that separates open-source client tooling from managed
Google Cloud services and enterprise support boundaries:

-   **Layer 1 (Open-Source Client Code & Skills — Apache-2.0):** The Agent
    Skills, reference pattern cards, helper scripts, and three Python packages
    (`gcp-spark-utils`, `gcp-dama-tools`, and `dbx-dumper`) in this repository
    are distributed under the unmodified [Apache License, Version 2.0](LICENSE).
-   **Layer 2 (Managed Google Data Cloud APIs — Google Cloud Terms of
    Service):** Server-side Google Cloud services orchestrated by these tools
    (including BigQuery, BigQuery Migration Service, Managed Service for Apache
    Spark, Cloud Composer, Lakehouse Runtime Catalog, Cloud Storage, and Secret
    Manager) are governed by the
    [Google Cloud Terms of Service](https://cloud.google.com/terms) and
    [Service Specific Terms](https://cloud.google.com/terms/service-terms).
-   **Layer 3 (Support Boundaries — `SUPPORT.md`):** Support channels and
    eligibility are defined in this document and do not modify the Apache-2.0
    license terms.

This open source solution is intended to enhance the Google customer experience.
For product support, please see support.google.com.

## Support Tiers

| Dimension | Tier 1: Community (Apache-2.0 "AS IS") | Tier 2: Google Cloud Support / PSO |
| :-- | :-- | :-- |
| **Channel** | Public [GitHub Issues](https://github.com/GoogleCloudPlatform/data-analytics-migration-agent/issues) | Private [Google Cloud Support](https://cloud.google.com/support/) case or active Google Cloud Professional Services Organization (PSO) engagement |
| **SLA & Commitment** | Best-effort community triage; provided **"AS IS"** under Apache-2.0 with no SLA or guaranteed response time | Governed by your active Google Cloud Support plan or PSO statement of work |
| **Software Version Requirement** | Any version, including local experimentation | Must run an **unmodified official Google release** published by Google from this repository or official PyPI distributions |
| **Target Workload Scope** | General skill questions, public bug reports, and feature proposals | Must target **one or more of the following Google Cloud services:** BigQuery, BigQuery Migration Service, Managed Service for Apache Spark, Cloud Composer, or Lakehouse Runtime Catalog |
| **Diagnostic Artifacts** | Sanitized minimal reproduction steps only (no private schemas, logs, or credentials) | **User-submitted agent diagnostic logs** (such as `.migration_ledger.jsonl`, `dbx-dumper` outputs, `tables.yaml`, and tool output logs) attached directly to the private Google Cloud Support case |
| **Out of Scope / Unsupported** | Security vulnerabilities (route to the [Security Policy](SECURITY.md)); private customer data | Community forks, locally modified skills or packages, custom prompts or third-party agent modifications, and migrations targeting non-Google Cloud platforms |

## Eligibility for Tier 2 Google Cloud Support and PSO

To qualify for troubleshooting through Google Cloud Support or a Google Cloud
PSO engagement, all of the following conditions apply:

-   **Unmodified official Google release:** You are running an unmodified
    official Google release of the skills and companion Python packages without
    local code patches, forked skill definitions, or custom prompt overrides.
-   **Migrations into Google Cloud:** The workload is migrating toward one or
    more specific Google Cloud services (BigQuery, BigQuery Migration Service,
    Managed Service for Apache Spark, Cloud Composer, or Lakehouse Runtime
    Catalog).
-   **User-submitted diagnostic logs:** Client-side tools keep diagnostic logs
    local or route them optionally to customer-owned Cloud Logging or Cloud
    Storage (GCS). Diagnostic logs are **never** automatically transmitted to
    Google; you voluntarily collect and attach relevant diagnostic artifacts
    (such as `.migration_ledger.jsonl`, `dbx-dumper` outputs, `tables.yaml`, and
    tool output logs) to your private support case.

Issues reproduced only on community forks, modified skills, custom prompts, or
non-Google Cloud target platforms fall outside Tier 2 Google Cloud Support
coverage and remain covered solely under Tier 1 Apache-2.0 "AS IS" terms.

## Sensitive Data and Private Logs

**NEVER** paste or upload private migration logs, source database schemas, table
or column metadata, credentials, access tokens, connection strings, or
proprietary SQL, PySpark, or notebook code into public GitHub Issues or pull
requests. Public GitHub repositories are visible to everyone and cannot be
guaranteed private even after editing or deletion.

Diagnostic logs stay local (or in your own Cloud Logging or GCS bucket if
configured) and are never automatically sent to Google. When sharing private
diagnostic artifacts (including `.migration_ledger.jsonl`, `dbx-dumper` outputs,
`tables.yaml` files, or tool output logs), attach them **strictly to a private
Google Cloud Support case** through
[Google Cloud Support](https://cloud.google.com/support/).

## Security Vulnerabilities

Do not open public GitHub Issues for suspected security vulnerabilities. Report
security issues privately through
[Google's vulnerability intake portal](https://g.co/vulnz) (`g.co/vulnz`) as
described in the [Security Policy](SECURITY.md).
