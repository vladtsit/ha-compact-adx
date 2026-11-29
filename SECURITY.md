# Security policy

Report vulnerabilities privately through GitHub Security Advisories.

The integration stores the ADX client secret in Home Assistant's config-entry
storage. Diagnostics redact tenant ID, client ID, and client secret.

Use an Entra application with only:

- Database Viewer
- Database Ingestor

Do not grant Database Admin, Database User, or Cluster Admin access. Never
include tokens, client secrets, config-entry backups, or queue databases in
issue reports.

The durable queue contains telemetry. Protect Home Assistant backups and
`/config/.storage` using the same controls as the original Home Assistant data.
