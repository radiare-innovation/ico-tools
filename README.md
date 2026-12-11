# Intellibold Billing Extraction Tools

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![SPDX](https://img.shields.io/badge/SPDX-Apache--2.0-blue.svg)](LICENSE)

Customer-facing tools and scripts used to extract cloud billing and usage data for FinOps, cloud cost optimization, and commercial analysis workflows.

> **License:** Apache License 2.0  
> **SPDX-License-Identifier:** Apache-2.0

## Overview

This repository contains zero-`pip`, single-file **Customer**-facing control-plane scripts that extract up to 36 complete calendar months of granular, **Invoice**-reconcilable **Billing Exports**, commitment economics, and pricing data across **Microsoft Azure**, **Google Cloud Platform**, and **Amazon Web Services**.

The tools are intended to be executed by the **Customer** in the **Customer**'s own cloud tenant, subscription, account, billing account, project, or Cloud Shell environment. Unless explicitly configured by the **Customer**, these tools do not transmit **Customer** billing data to Intellibold or to any third party.

### v2 Storage-First Architecture

`ico-tools` v2 standardizes all three **Hyperscaler** collectors on a storage-first Cloud Shell control plane:

- **Server-side Parquet (Snappy) staging:** Collectors orchestrate native server-side exports directly into **Customer**-owned BYO object storage (`<dest>/<run_id>/`), keeping Cloud Shell `$HOME` usage below `50 MB`. Verified months/periods and run configuration parameters are persisted in remote `checkpoint.json` so `bash scripts/<tool> --resume <dest>/<run_id>` restores window, scope, and cadence automatically (explicit CLI flags override saved values).
- **Minimal, auditable IAM footprint:** Zero bucket/container-creation code and zero automatic deletion of **Customer** billing data (`handoff.cleanup_not_performed: true`).
- **Pre-flight-guarded direct fallback:** Small read-only environments can run `--mode direct` strictly below hard Cloud Shell ceilings (`13m` / `100 MB` Azure, `500k rows` / `400 MB` GCP, `500 MB` + `2×` free disk AWS). Direct mode runs in a single pass and omits `checkpoint.json`.
- **Unified 5-step interactive & non-TTY CLI UX:** All three collectors share the same `[1/5]`–`[5/5]` flow (`Discovery & Scope` → `Pre-flight & Permissions` → `Billing & Usage Extraction` → `Commitments & Pricing Supplements` → `Manifest & Handoff Package`), single-line in-place TTY progress (and clean, ANSI-free timestamped logs in non-TTY / `--non-interactive`), `--verbose` per-month/diagnostic output, and graceful `Ctrl+C` (`exit 130`) handling.
- **Unified `manifest.json` (`schema_version: "2.0"`):** Every run emits a self-describing manifest with inline file inventories, zero-download cloud checksums, canonical `schema_profile` IDs, `coverage_gaps[]`, and `limitations[]`.
- **Explicit Channel Partner & legal safeguards:** Detecting non-contracted/pro-forma **Channel Partner** topologies requires explicit confirmation (or `--allow-channel-partner`), stamps `commercial_pricing_valid: false`, and emits a `critical` limitation. `--non-interactive` never implicitly waives `--skip-disclaimer`.

### Documentation

- [LIMITATIONS.md](LIMITATIONS.md) — **Customer**-facing reference for all 33 canonical `<HYPERSCALER>_*` limitation codes and 34 `doc_anchor` targets (why they occur and how to remediate or backfill).
- [MANIFEST_SCHEMA.md](MANIFEST_SCHEMA.md) — Public `manifest.json` (`schema_version: "2.0"`) contract and canonical 20-ID `schema_profile` registry.
- [TRANSFER.md](TRANSFER.md) — Customer & operator transfer guide (`scripts/ico_push.sh`, `ico-bridge pull`, ADLS Gen2 / Microsoft Fabric OneLake Shortcut architecture, and `transfer_receipt.json` `schema_version: "1.0"` reference).
- [TESTING.md](TESTING.md) — Tier 1 local/CI verification commands, shared test harness extension contract, and Tier 2 manual Cloud Shell verification checklist.

### Amazon Web Services (`scripts/aws_collect.sh`)

Extracts up to 36 complete calendar months of AWS **Billing Exports** (CUR 2.0 via `bcm-data-exports` or Legacy CUR) from AWS CloudShell or a local workstation with zero `pip` dependencies:

- **Control-plane pinning & topology detection:** Pins billing, Organizations, Data Exports, Invoicing, Savings Plans, and Cost Explorer calls to `us-east-1`; classifies `org_management`, `org_member`, `standalone_direct`, `billing_transfer`, and `channel_partner_pro_forma` (requiring confirmation or `--allow-channel-partner` on pro-forma **Channel Partner** views).
- **Manifest-first server-side snapshot:** Resolves files strictly from each period's active `*-Manifest.json` (excluding orphaned `CREATE_NEW_REPORT` objects), server-side copies `< 5 GB` objects via `aws s3api copy-object --checksum-algorithm SHA256` with unencoded Hive `BILLING_PERIOD=YYYY-MM` keys, branches `>= 5 GB` objects to multipart `aws s3 cp`, and supports `--resume` via remote `checkpoint.json`.
- **Zero-cost defaults & opt-in Cost Explorer:** Collects free 36-month `invoicing:ListInvoiceSummaries` (`control_totals`) and free global Savings Plans + enabled-region EC2/RDS RI inventories by default while making **zero paid Cost Explorer calls** unless `--fallback-cost-explorer` or `--include-ce-commitments` is explicitly passed.

```bash
# Dry-run discovery and BYO S3 pre-flight
bash scripts/aws_collect.sh --dry-run --dest s3://example-bucket/staging --months 36

# Non-interactive 36-month storage-mode snapshot
bash scripts/aws_collect.sh --dest s3://example-bucket/staging --months 36 \
  --non-interactive --skip-disclaimer --skip-acl-review

# Resume an interrupted run from remote checkpoint.json
bash scripts/aws_collect.sh --resume s3://example-bucket/staging/<run_id> \
  --non-interactive --skip-disclaimer --skip-acl-review
```

### Legacy v1 Fallback (`v1.0.0`)

In-flight legacy v1 **Engagements** that require the pre-v2 scripts (`scripts/azure_collect.sh` and `scripts/gcp_collect.sh` with legacy positional arguments) can pin to the immutable annotated tag [`v1.0.0`](../../releases/tag/v1.0.0) (commit `72a1795`):

```bash
git clone --branch v1.0.0 --depth 1 https://github.com/radiare-innovation/ico-tools.git
```

## Microsoft Azure Collector (`scripts/azure_collect.sh`)

`scripts/azure_collect.sh` (`v2.0.0`) is a zero-`pip`, single-file **Customer**-facing control-plane collector safe for Azure Cloud Shell (`5 GB` `$HOME`, 20-minute idle timeout, non-root).

### Prerequisites

- Authenticated Azure CLI (`az login` or Azure Cloud Shell) and `python3` (`3.9+`, stdlib only).
- **Storage mode (recommended for 36 months):** A **Customer**-owned, same-tenant BYO Azure Storage Account and container (`--dest`) with `Microsoft.CostManagementExports` registered on the destination subscription, `TLS1_2`, `allowBlobPublicAccess=false`, `bypass=AzureServices` (if firewalled), and `Storage Blob Data Contributor` on the executing identity. The collector never creates storage accounts or containers and never deletes staged billing data; run with `--dry-run` to print copy-pasteable least-privilege provisioning commands.
- **Direct fallback (`<= 13 months` / `<= 100 MB`):** Strictly read-only `generateCostDetailsReport` download into `--out`.

### Usage

```bash
# Check version
bash scripts/azure_collect.sh --version

# Read-only discovery and pre-flight check
bash scripts/azure_collect.sh --dest "https://examplestaging.blob.core.windows.net/ico-exports" --dry-run

# Guided interactive 36-month storage-mode extraction (ranks Azure-owning MCA Billing Profiles first)
bash scripts/azure_collect.sh --dest "https://examplestaging.blob.core.windows.net/ico-exports"

# Non-interactive storage-mode run (12-month concurrent waves, Parquet + Snappy, annual PriceSheet)
bash scripts/azure_collect.sh \
  --dest "https://examplestaging.blob.core.windows.net/ico-exports" \
  --months 36 \
  --customer-id acme-example \
  --non-interactive --skip-disclaimer --skip-acl-review

# Queue a wave and exit immediately, then collect later from remote checkpoint.json
bash scripts/azure_collect.sh \
  --dest "https://examplestaging.blob.core.windows.net/ico-exports" \
  --run-id run-20261210 --trigger-only \
  --non-interactive --skip-disclaimer --skip-acl-review
bash scripts/azure_collect.sh \
  --resume "https://examplestaging.blob.core.windows.net/ico-exports/run-20261210" \
  --non-interactive --skip-disclaimer --skip-acl-review
```

### Azure-Specific Options

- `--scope ARM_SCOPE` — Explicit Billing Account, Billing Profile, Invoice Section, or Subscription ARM scope (auto-discovered if omitted).
- `--price-sheet-months annual|latest|all|none` — `PriceSheet` snapshot cadence (default: `annual`, capturing latest + `-12m` on MCA or latest + `-12m`, `-24m` on EA).
- `--trigger-only` — Queue exports into remote `checkpoint.json` and exit `0` without polling.
- `--resume DEST/RUN_ID` — Resume polling and remaining waves from remote `checkpoint.json` without duplicate export triggers.
- `--keep-exports` — Retain temporary `Microsoft.CostManagement/exports` definitions after completion (default removes only the definitions while preserving all staged blobs).
- `--max-poll-seconds N` — Maximum poll timeout per 12-month wave in seconds (default: `1800`).
- `--allow-channel-partner` — Explicitly permit extraction on detected **Channel Partner** (CSP/MPA) scopes (`commercial_pricing_valid: false`, `critical` `AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY`).
- `--verbose` — Print verbose Azure REST diagnostics.

Legacy v1 positional arguments are rejected with exit code `2` and the exact translated v2 flag command. See [LIMITATIONS.md](LIMITATIONS.md#microsoft-azure) and [MANIFEST_SCHEMA.md](MANIFEST_SCHEMA.md#microsoft-azure-8) for canonical limitation codes and `schema_profile` IDs.

## Google Cloud Platform (`scripts/gcp_collect.sh`)

`scripts/gcp_collect.sh` (`v2.0.0`) is a single-file, zero-`pip` control-plane collector for GCP Cloud Shell and local terminals (`bash`, `python3` `3.9+` stdlib, authenticated `gcloud` + `bq` CLI).

### Key Capabilities

- **Direct paginated BigQuery REST discovery:** Uses `gcloud auth print-access-token` + paginated BigQuery REST (`pageToken`) to discover Detailed/Standard **Billing Export** tables, `cloud_pricing_export`, and Analytics Hub `LINKED` datasets (`cud_subscriptions_export`, native FOCUS) across 100–500+ datasets without looped `bq` subprocesses.
- **BYO GCS staging validation & server-side Parquet:** Enforces BigQuery-to-GCS location co-location, verifies uniform bucket-level access and public access prevention, fails fast on Bucket Retention Lock, warns on Soft Delete (`GCP_GCS_SOFT_DELETE_ENABLED`), and runs server-side `EXPORT DATA` (`PARQUET` + `SNAPPY`) preserving nested `STRUCT`/`ARRAY` fields and `DECIMAL(38,9)` `*_exact` columns.
- **Invoice-accurate SQL & 3-stage pre-flight:** Filters strictly by `invoice.month` across all `cost_type` values, prunes `_PARTITIONDATE` from observed Stage 2 `MIN/MAX(DATE(_PARTITIONTIME))` bounds (+ `OR _PARTITIONTIME IS NULL`), flags truncated closed months (`GCP_INCOMPLETE_MONTH_COVERAGE`), emits monthly `NUMERIC` `control_totals`, and indexes multi-shard `part-*.parquet` files with zero-download `crc32c` checksums.
- **Resumability & direct fallback:** Supports `--resume gs://<bucket>[/prefix]/<run_id>` via remote `checkpoint.json` and a pre-flight-guarded direct `.csv.gz` fallback (`<= 500,000 rows` and `<= 400 MB` uncompressed CSV).

### Quick Start

```bash
# Check version or help
bash scripts/gcp_collect.sh --version
bash scripts/gcp_collect.sh --help

# Guided interactive storage-mode run (36 complete calendar months)
bash scripts/gcp_collect.sh --dest gs://example-staging-bucket/ico-export

# Non-interactive dry-run pre-flight check (writes no billing data)
bash scripts/gcp_collect.sh \
  --dry-run --non-interactive --skip-disclaimer \
  --project example-billing-project \
  --billing-account 012345-6789AB-CDEF01 \
  --dataset billing_export \
  --dest gs://example-staging-bucket/ico-export \
  --out ./gcp_dry_run.json

# Resume an interrupted Cloud Shell run from remote checkpoint.json
bash scripts/gcp_collect.sh --resume gs://example-staging-bucket/ico-export/<run_id>
```

### GCP-Specific Flags

- `--billing-account ID` — Billing Account ID (`XXXXXX-XXXXXX-XXXXXX`; auto-discovered).
- `--project ID` — BigQuery hosting project ID (auto-discovered from active `gcloud` config).
- `--dataset NAME` — Primary BigQuery billing dataset ID (rejects table names with exit `2`).
- `--location LOC` — Override auto-detected BigQuery dataset location.
- `--extra-tables PROJ.DS.TBL,...` — Additional historical BigQuery billing tables stitched via `UNION ALL`.
- `--pricing-months monthly|latest|none` — `cloud_pricing_export` snapshot cadence (default: `monthly`).
- `--skip-compute-commitments` — Skip best-effort `gcloud compute commitments list` inventory.
- `--verbose` — Print per-month progress and BigQuery REST diagnostic detail to the terminal (also supported by `azure_collect.sh` and `aws_collect.sh`).

---

## Optional Operator-Side Bridge CLI (`bridge/` — Strictly Separated from Zero-`pip` Collectors)

> **Zero-`pip` collector guarantee:** The **Customer**-facing collectors in `scripts/` remain 100% standalone `bash` + stdlib `python3` scripts with **zero `pip install` requirements** and never import or depend on `bridge/`.

`bridge/` provides an isolated, optional Python `3.11+` + DuckDB operator-side CLI (`ico-bridge`) for **Intellibold** delivery engineers running on local workstations or CI runners to convert downloaded v2 Parquet + `manifest.json` outputs into drop-in legacy v1 CSVs and generate a local **Reconciliation Sign-Off Pack** verification summary (`reconciliation_summary.json`) under a strict `< 2 GB` RAM ceiling:

- **Microsoft Azure:** Emits `ActualCost`-only 63-column `03_azure_ingestion` CSV by default (`--include-amortized` writes a separate amortized CSV), handles `INT96` timestamps and `0001-01-01` date fallbacks, casts string exchange rates to `DECIMAL(18,10)`, and alias-coalesces mixed-case 65→63 columns.
- **Google Cloud Platform:** Emits `invoice.month`-filtered v1-compatible CSV backed strictly by `DECIMAL(38,9)` `*_exact` columns, gates `cost_brl` strictly to `currency = 'BRL'` with a loud non-BRL warning, reconciles exploded `credits[].amount` against `total_credits_exact` and monthly `manifest.control_totals` (`0.00` diff), and surfaces `GCP_INCOMPLETE_MONTH_COVERAGE` months explicitly (excluded from pass/fail tie-out).
- **Amazon Web Services:** Validates CUR 2.0 / Legacy CUR Parquet without materializing a legacy CSV, explicitly casts all 5 `String`-typed rate columns, RI unit/count fields, and `savings_plan_amortized_upfront_commitment_for_billing_period` to `DECIMAL(38,9)` and all 4 `String`-typed RI/SP dates to `TIMESTAMP`, enforces unblended vs. net-unblended and commitment anti-double-counting checks, ties out `(billing_period, bill_invoice_id)` against `invoice_summaries` (`<= 0.01%` or `<= $0.05 / R$ 0.10`), warns on `AWS_CUR_MANUAL_DISCOUNT_COMPAT`, and isolates directional Cost Explorer runs (`aws.ce.monthly_fallback.v2`) from **Invoice** tie-out.
- **Reconciliation Sign-Off Pack Summary:** Writes `reconciliation_summary.json` surfacing tie-out deltas, `limitations[]`, `coverage_gaps[]`, and **Channel Partner** warnings verbatim across Azure, GCP, and AWS.

See [bridge/README.md](bridge/README.md) for installation (`pip install -e ./bridge`), usage (`ico-bridge` and `ico-bridge pull`), and `pytest` verification instructions, and [TRANSFER.md](TRANSFER.md) for end-to-end transfer runbooks (`scripts/ico_push.sh`, zero-static-key pull grants, and `transfer_receipt.json` `schema_version: "1.0"`).

## Customer data and privacy position

These tools may process commercially sensitive information, including cloud spend, resource usage, billing account metadata, invoice data, pricing data, discounts, commitments, reservation usage, savings plan usage, account identifiers, subscription identifiers, project identifiers, and resource metadata.

Customers are responsible for:

- Reviewing the scripts, queries, and configuration before execution.
- Running the tools only in approved environments.
- Supplying credentials with the minimum permissions required.
- Validating where output files are written.
- Removing or redacting sensitive data before sharing outputs externally.
- Confirming that use complies with internal policies, cloud provider agreements, and applicable laws.

Intellibold does not receive customer billing data unless the customer explicitly chooses to share generated output files or configures the tools to transmit data to an Intellibold-managed destination.

## Security guidance

Before running any script or query in this repository:

1. Review the source code.
2. Confirm the requested cloud permissions.
3. Use least-privilege credentials.
4. Prefer temporary or federated credentials over long-lived secrets.
5. Store output files securely.
6. Do not commit credentials, tokens, billing exports, invoices, or customer data.
7. Do not publish screenshots that reveal customer account identifiers or billing data.

For vulnerability reporting, see [SECURITY.md](SECURITY.md).

## License

This project is licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).

The Apache License 2.0 allows use, modification, distribution, private use, and commercial use, subject to the conditions in the license. It also includes an express patent license from contributors.

## Notices

See [NOTICE](NOTICE) for attribution and project notices.

## Third-party dependencies

Third-party libraries, SDKs, tools, cloud provider samples, and generated artifacts may be subject to their own licenses. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

## Contributions

Contributions are welcome under the terms described in [CONTRIBUTING.md](CONTRIBUTING.md). By submitting a contribution, you agree that your contribution is provided under the Apache License 2.0 unless Intellibold has agreed otherwise in writing.

## Disclaimer

These tools are provided as-is, without warranties or service-level commitments. See [DISCLAIMER.md](DISCLAIMER.md).

## Trademark notice

Intellibold names, logos, product names, service names, and related marks are trademarks or trade names of Intellibold or its affiliates. The Apache License 2.0 does not grant trademark rights.
