# CareBridge security, privacy and governance — Jyothsna Sree

This is a synthetic training project; real Azure subscription/resources are not provisioned. It is not healthcare compliance certification.

| Identity | Real Azure design and least privilege | Local simulated control |
|---|---|---|
| ADF ingestion managed identity | Read operational export landing, create immutable raw/Bronze batches, write metadata; no Gold or patient analytics grants | ingestion read landing/Bronze/restricted quarantine |
| Databricks transformation managed identity | Read Bronze/authorized restricted staging; write Silver/Gold/quality and apply CDC. Unity Catalog service principal owns controlled transformations; separate job identity from analyst group | transformation read Bronze/Silver/Gold |
| Analytics group (Entra ID) | Read-only safe Gold/SQL views; **no raw/Bronze/restricted patient columns**; no write or storage keys | analytics reads only allowlisted baseline patient projection |

Entra ID identifies users and managed identities. Assign appropriate Storage Blob Data roles at narrow container scope and use hierarchical ADLS Gen2 ACLs to grant traversal (execute) on required parent paths and read/write only on authorized directories. Broad RBAC grants can bypass path ACL checks; do not give analysts account-level or container-wide raw access. For Unity Catalog, grant USE CATALOG/SCHEMA and SELECT on safe reporting views only; grant underlying table permissions to job identities, avoid direct Storage credentials, and restrict external locations. SQL reporting user gets SELECT on views, without direct raw/sensitive table access. Use separate dev/test/prod identities and containers.

Sensitive fields: synthetic patients.full_name and date_of_birth classified as restricted; exclude from general reporting, retain patient_id only for synthetic linkage. No names, DOB, credentials or row values in normal audit logs. Local policy simulation denies analytics raw/Bronze access, restricts path traversal, and allows a reporting projection with a positive column allowlist. This demonstrates access decisions but cannot prevent a person using ordinary filesystem access; do **not** use real health data or claim OS ACLs/Unity Catalog are deployed. Restricted quarantine may contain original synthetic rejected data; never publish quarantine to analytics.

In production, store credentials/secrets in Azure Key Vault, use managed identity and short-lived tokens whenever possible, secret scopes/Key Vault references, rotation and separate environment access. Do not embed account keys, PATs or tokens in code, config, screenshots or Git. Use network/private endpoint controls and encryption at rest/in transit.

Proposed retention (not enforced by local code): raw/Bronze 90 days, quarantine 30 days, Silver/Gold 365 days, audit/run metadata 365 days; confirm legal/business policy and Delta time-travel retention before deletion. No automatic deletion performed. Record authorization decisions (time, role, zone, allowed/denied) and lineage (source identity, checksum, run ID, batch ID, Bronze path, downstream Silver/Gold IDs). Monitor failed batches, duration, retries, row mismatches, freshness and watermark lag; send alerts through Azure Monitor/Log Analytics in production. Review access periodically, audit grant/deletion changes and use least privilege.
