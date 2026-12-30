# Security Policy

To report a security issue, please use [g.co/vulnz](https://g.co/vulnz).

The Google Security Team will respond within 5 working days of your report on
g.co/vulnz.

We use g.co/vulnz for our intake, and do coordination and disclosure here using
GitHub Security Advisory to privately discuss and fix the issue.

## Dependency Vulnerability Monitoring

This repository monitors third-party Python package dependencies using:

-   **GitHub Dependabot Security Alerts (alerts-only):** Automated vulnerability
    notifications are enabled on GitHub without automated dependency-update pull
    request bots.
-   **OSV-Scanner CI:** Automated OSV-Scanner workflows scan
    `packages/*/uv.lock` for known vulnerabilities across all Python packages,
    and the `<script>.lock` files of the standalone PEP 723 scripts
    (`packages/gcp_dama_tools/code_lineage/lineage.py.lock` and the
    `skills/gcp-am-prepare-test-data` script locks).

Confirmed dependency updates and security fixes are landed through Google's
internal source of truth and synchronized back to this repository.

For pinning versions, verifying SHA-256 checksums, and configuring internal
mirrors across external runtime downloads (`uv`/PyPI, `plugins` CLI,
`skills.sh`, `bqms-validation-standalone.zip`, Delta Lake Maven JARs, and
`RouterFileSystem`), see
[Pinning and mirroring external downloads](README.md#pinning-and-mirroring-external-downloads).
