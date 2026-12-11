# Intellibold Billing Extraction Tools

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![SPDX](https://img.shields.io/badge/SPDX-Apache--2.0-blue.svg)](LICENSE)

Zero-`pip`, single-file **Customer**-facing control-plane scripts that extract up to 36 complete calendar months of **Invoice**-reconcilable **Billing Exports**, commitment economics, and pricing data across **AWS**, **Microsoft Azure**, and **Google Cloud Platform**, plus verified transfer tooling into **Intellibold**'s **ADLS Gen2 / Microsoft Fabric** infrastructure and an isolated operator bridge CLI (`bridge/`).

> **License:** Apache License 2.0  
> **SPDX-License-Identifier:** Apache-2.0

---

## End-to-End Walkthrough

Every **Engagement** follows four decoupled stages. Collectors stay strictly inside **Customer** infrastructure and never transmit data externally, mutate IAM, provision storage, or auto-delete staged files (`handoff.cleanup_not_performed: true`).

### 1. Prepare BYO Staging Storage (Read-Only Dry Run)

Create or choose a **Customer**-owned bucket/container (S3, Azure Blob, or GCS) and validate permissions with `--dry-run` (writes zero billing data):

```bash
# AWS (CloudShell or workstation)
bash scripts/aws_collect.sh --dry-run --dest s3://example-bucket/staging --months 36

# Azure (Cloud Shell or workstation)
bash scripts/azure_collect.sh --dry-run --dest "https://examplestaging.blob.core.windows.net/ico-exports"

# GCP (Cloud Shell or workstation)
bash scripts/gcp_collect.sh --dry-run --dest gs://example-staging-bucket/ico-export
```

Small read-only environments can run `--mode direct` strictly below hard Cloud Shell ceilings (`13m` / `100 MB` Azure, `500k rows` / `400 MB` GCP, `500 MB` + `2×` free disk AWS).

### 2. Extract into BYO Storage

Run the collector for your cloud (interactive guided `[1/5]`–`[5/5]` flow, or `--non-interactive --skip-disclaimer`). Server-side Parquet (Snappy) staging keeps Cloud Shell `$HOME` under `50 MB` and persists verified progress to remote `checkpoint.json` for `--resume <dest>/<run_id>`:

- **AWS:** [docs/aws.md](docs/aws.md) (`scripts/aws_collect.sh`)
- **Microsoft Azure:** [docs/azure.md](docs/azure.md) (`scripts/azure_collect.sh`)
- **Google Cloud Platform:** [docs/gcp.md](docs/gcp.md) (`scripts/gcp_collect.sh`)

Every completed run writes a self-describing `manifest.json` (`schema_version: "2.0"`) and a Step 5 `handoff.txt` pre-filled with your exact `<dest>/<run_id>`.

### 3. Transfer to Intellibold (Zero Static Keys)

Choose either model from your run's `handoff.txt` (full runbooks in [TRANSFER.md](TRANSFER.md)):

- **Option 1 — Customer-Initiated Push (`scripts/ico_push.sh`):** Run from Cloud Shell or a workstation using the engagement-scoped ADLS Gen2 User Delegation SAS provided by **Intellibold** (via `--target-sas-file`, `ICO_TARGET_SAS_URL`, or hidden TTY prompt — raw `?sig=` on CLI flags is refused with `exit 2`). Copies server-side (`Put Block From URL`) with automatic bounded-RAM streaming fallback and writes `transfer_receipt.json` (`schema_version: "1.0"`) strictly last.
- **Option 2 — Intellibold-Initiated Pull (`ico-bridge pull`):** Apply the copy-pasteable, prefix-scoped temporary read-only grant from `handoff.txt` (AWS cross-account IAM Role + `ExternalId`, Azure User Delegation SAS, or GCP CEL-conditioned `roles/storage.objectViewer`). **Intellibold** pulls directly into ADLS Gen2 or local disk and confirms receipt arrival.

### 4. Reconcile, Revoke & Clean Up

- **Intellibold operators** validate and reconcile runs via [bridge/README.md](bridge/README.md) (`ico-bridge`, isolated Python `3.11+` + DuckDB CLI under `< 2 GB` RAM, emitting `reconciliation_summary.json` and v1-compatible CSVs where needed).
- **Customers** revoke any temporary Pull grant immediately after `transfer_receipt.json` is confirmed and optionally delete staged BYO files using the manual cleanup commands in `handoff.txt` or [TRANSFER.md](TRANSFER.md#7-optional-manual-source-cleanup-after-receipt-confirmation).

---

## Module & Reference Index

| Module / Reference | Purpose | Entry Point |
|---|---|---|
| **AWS Collector** | CUR 2.0 / Legacy CUR snapshot, free `ListInvoiceSummaries`, RI/SP inventory | [docs/aws.md](docs/aws.md) · [`scripts/aws_collect.sh`](scripts/aws_collect.sh) |
| **Azure Collector** | 12-month Parquet Cost Management waves, `PriceSheet`, `--trigger-only` / `--resume` | [docs/azure.md](docs/azure.md) · [`scripts/azure_collect.sh`](scripts/azure_collect.sh) |
| **GCP Collector** | Paginated BigQuery REST discovery, `invoice.month` Parquet `EXPORT DATA`, `crc32c` | [docs/gcp.md](docs/gcp.md) · [`scripts/gcp_collect.sh`](scripts/gcp_collect.sh) |
| **Data Transfer** | `scripts/ico_push.sh`, `ico-bridge pull`, ADLS Gen2 / Fabric OneLake, `transfer_receipt.json` (`1.0`) | [TRANSFER.md](TRANSFER.md) · [`scripts/ico_push.sh`](scripts/ico_push.sh) |
| **Operator Bridge** | Isolated Python + DuckDB CLI (`ico-bridge` & `ico-bridge pull`) and sign-off pack | [bridge/README.md](bridge/README.md) · [`bridge/`](bridge/) |
| **Manifest Contract** | Public `manifest.json` (`schema_version: "2.0"`) schema & 20 canonical `schema_profile` IDs | [MANIFEST_SCHEMA.md](MANIFEST_SCHEMA.md) |
| **Limitations Guide** | All 33 canonical `<HYPERSCALER>_*` limitation codes, causes, and remediations | [LIMITATIONS.md](LIMITATIONS.md) |
| **Testing Guide** | Tier 1 automated check runner (`bash scripts/dev-check.sh`), test harness, Tier 2 live checklist | [TESTING.md](TESTING.md) |
| **Security & Standards** | Vulnerability reporting, secret handling, and reviewer hard-fail / checkpointing rules | [SECURITY.md](SECURITY.md) · [CODING_STANDARDS.md](CODING_STANDARDS.md) |

> **Zero-`pip` guarantee:** All customer-facing scripts in [`scripts/`](scripts/) are standalone `bash` + stdlib `python3` (`3.9+`) with zero `pip install` requirements and never import from [`bridge/`](bridge/).

---

## Legacy v1 Fallback (`v1.0.0`)

In-flight legacy v1 **Engagements** that require pre-v2 positional scripts (`scripts/azure_collect.sh` and `scripts/gcp_collect.sh`) can pin to the immutable annotated tag [`v1.0.0`](../../releases/tag/v1.0.0) (commit `72a1795`):

```bash
git clone --branch v1.0.0 --depth 1 https://github.com/radiare-innovation/ico-tools.git
```

---

## Customer Data, Security & License

These tools process commercially sensitive billing, spend, pricing, and account metadata. **Customers** are responsible for reviewing scripts before execution, supplying least-privilege temporary or federated credentials, validating output destinations, and redacting sensitive data before external sharing. **Intellibold** does not receive **Customer** billing data unless the **Customer** explicitly runs `scripts/ico_push.sh` or grants temporary Pull access.

- **Security & vulnerability reporting:** [SECURITY.md](SECURITY.md)
- **License:** Apache License 2.0 ([LICENSE](LICENSE)) · **Notices:** [NOTICE](NOTICE), [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)
- **Contributions & disclaimer:** [CONTRIBUTING.md](CONTRIBUTING.md) · [DISCLAIMER.md](DISCLAIMER.md) · **Trademarks:** Intellibold names, logos, and marks are trademarks of Intellibold or its affiliates.
