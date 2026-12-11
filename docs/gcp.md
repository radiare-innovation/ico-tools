<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# Google Cloud Platform Collector (`scripts/gcp_collect.sh`)

`scripts/gcp_collect.sh` (`2.0.0`) extracts up to 36 complete calendar months of GCP BigQuery **Billing Exports**, `cloud_pricing_export`, Analytics Hub `LINKED` datasets (`cud_subscriptions_export`, native FOCUS), and Compute Engine commitment inventories into **Customer**-owned BYO Cloud Storage (GCS).

Zero `pip` dependencies (`bash`, `python3` `3.9+` stdlib, authenticated `gcloud` + `bq` CLI). Safe for GCP Cloud Shell (`5 GB` `$HOME`).

---

## Prerequisites

- Authenticated `gcloud` and `bq` CLIs (GCP Cloud Shell or local workstation) and `python3` `3.9+`.
- **Storage mode (recommended for 36 months):** A **Customer**-owned BYO GCS bucket (`--dest gs://<bucket>[/prefix]`) that is:
  - Co-located with the BigQuery billing dataset location
  - Configured with Uniform Bucket-Level Access (`UBLA`) and `enforced` Public Access Prevention (`PAP`)
  - Free of Bucket Retention Lock (Soft Delete triggers a warning: `GCP_GCS_SOFT_DELETE_ENABLED`)
  - The collector never creates buckets and never deletes staged files (`handoff.cleanup_not_performed: true`).
- **Direct fallback (`--mode direct`):** Pre-flight-guarded `.csv.gz` download strictly below `500,000 rows` and `400 MB` uncompressed CSV (override on local workstations with `--force-direct`).

---

## Quick Start

```bash
# Check version or help
bash scripts/gcp_collect.sh --version
bash scripts/gcp_collect.sh --help

# 1. Guided interactive 36-month storage-mode run
bash scripts/gcp_collect.sh --dest gs://example-staging-bucket/ico-export

# 2. Non-interactive dry-run pre-flight check (writes no billing data)
bash scripts/gcp_collect.sh \
  --dry-run --non-interactive --skip-disclaimer \
  --project example-billing-project \
  --billing-account 012345-6789AB-CDEF01 \
  --dataset billing_export \
  --dest gs://example-staging-bucket/ico-export \
  --out ./gcp_dry_run.json

# 3. Resume an interrupted Cloud Shell run from remote checkpoint.json
bash scripts/gcp_collect.sh --resume gs://example-staging-bucket/ico-export/<run_id>
```

---

## How It Works

- **Direct paginated BigQuery REST discovery:** Uses `gcloud auth print-access-token` + paginated BigQuery REST (`pageToken`) to discover Detailed/Standard **Billing Export** tables, `cloud_pricing_export`, and Analytics Hub `LINKED` datasets across 100–500+ datasets without looped `bq` subprocesses.
- **Invoice-accurate SQL & 3-stage pre-flight:** Filters strictly by `invoice.month` across all `cost_type` values, prunes `_PARTITIONDATE` from observed Stage 2 `MIN/MAX(DATE(_PARTITIONTIME))` bounds (`+ OR _PARTITIONTIME IS NULL`), flags truncated closed months (`GCP_INCOMPLETE_MONTH_COVERAGE`), and emits monthly `NUMERIC` `control_totals`.
- **Server-side Parquet & zero-download checksums:** Runs BigQuery `EXPORT DATA` (`PARQUET` + `SNAPPY`) preserving nested `STRUCT`/`ARRAY` fields and `DECIMAL(38,9)` `*_exact` columns, and indexes multi-shard `part-*.parquet` files with zero-download `crc32c` checksums.
- **Verified checkpointing:** Stores verified months and run parameters in remote `checkpoint.json` for `--resume`.

---

## CLI Options

### Window

| Flag | Default | Description |
|---|---|---|
| `--months N` | `36` | Complete calendar months to export |
| `--start-month YYYY-MM` | *(derived)* | Explicit inclusive start month |
| `--end-month YYYY-MM` | *(derived)* | Explicit inclusive end month |
| `--include-current-month` | `false` | Include the current open (partial) calendar month |

### Destination & Mode

| Flag | Default | Description |
|---|---|---|
| `--mode auto\|storage\|direct` | `auto` | Execution mode |
| `--dest GS_URI` | *(none)* | BYO GCS destination (`gs://<bucket>[/prefix]`, co-located with BigQuery) |
| `--billing-account ID` | *(auto)* | Billing Account ID (`XXXXXX-XXXXXX-XXXXXX`) |
| `--project ID` | *(auto)* | BigQuery hosting project ID |
| `--dataset NAME` | *(auto)* | Primary BigQuery billing dataset ID (rejects table names with exit `2`) |
| `--location LOC` | *(auto)* | Override auto-detected BigQuery dataset location |
| `--extra-tables SPECS` | *(none)* | Comma-separated extra BigQuery tables (`proj.ds.tbl,...`) stitched via `UNION ALL` |
| `--run-id ID` | UTC timestamp | Explicit run identifier |
| `--resume GS_URI` | *(none)* | Resume an interrupted run from `<dest>/<run_id>/checkpoint.json` |
| `--force-direct` | `false` | Override Cloud Shell row/size gate on local workstations |
| `--out PATH` | *(none)* | Local output directory (direct mode) or dry-run JSON report path |

### Control & Governance

| Flag | Default | Description |
|---|---|---|
| `--customer-id ID` | `customer` | Customer identifier recorded in `manifest.json` |
| `--dry-run` | `false` | Read-only discovery and 3-stage pre-flight (writes no billing data) |
| `--non-interactive` | `false` | Disable prompts (still requires explicit `--skip-disclaimer`) |
| `--skip-disclaimer` | `false` | Acknowledge Intellibold services-contract disclaimer |
| `--skip-acl-review` | `false` | Skip printing/confirming current identity IAM roles |
| `--allow-channel-partner` | `false` | Allow proceeding on detected Channel Partner / Reseller topology |
| `--strict` | `false` | Exit `2` if any coverage gap or non-complete status occurs |
| `--pricing-months MODE` | `monthly` | `cloud_pricing_export` snapshot cadence: `monthly`, `latest`, or `none` |
| `--skip-compute-commitments` | `false` | Skip best-effort `gcloud compute commitments list` inventory |
| `--verbose` | `false` | Emit per-month and BigQuery REST diagnostic detail |
| `--version` | — | Print tool name and version (`2.0.0`) and exit |

**Exit codes:** `0` success (complete, partial, or dry-run ready unless `--strict`), `1` runtime/auth/prerequisite error, `2` invalid CLI usage, legacy positional args, disclaimer/Channel Partner/direct gate, or `--strict` violation, `130` interrupted (`Ctrl+C`).

---

## Next Steps & Related Docs

- **Transfer the staged run to Intellibold:** Follow Step 5 `handoff.txt` or [TRANSFER.md](../TRANSFER.md) (`scripts/ico_push.sh` keyless `--gcs-sign-sa` server-side copy / `gcloud storage cat` streaming fallback, or CEL-scoped `ico-bridge pull`).
- **GCP limitation codes & remediation:** [LIMITATIONS.md — Google Cloud Platform](../LIMITATIONS.md#google-cloud-platform)
- **GCP `schema_profile` IDs:** [MANIFEST_SCHEMA.md — Google Cloud Platform](../MANIFEST_SCHEMA.md#google-cloud-platform-6)
- **Back to overview:** [README.md](../README.md)
