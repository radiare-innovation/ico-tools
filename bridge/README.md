<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# `ico-bridge` — Operator-Side v2 Streaming Bridge CLI

Optional, strictly isolated Python + DuckDB operator-side CLI that reads `ico-tools` v2 `manifest.json` (`schema_version: "2.0"`) and monthly-partitioned Parquet/CSV/JSONL exports across **Azure**, **GCP**, and **AWS**, validates integrity and **Channel Partner** gates, emits drop-in legacy v1 CSVs where applicable, and writes a structured **Reconciliation Sign-Off Pack** verification summary (`reconciliation_summary.json`) under a strict `< 2 GB` RAM ceiling.

> **Zero-`pip` collector guarantee:** The **Customer**-facing collectors in `../scripts/` never import or depend on `bridge/`. Install `ico-bridge` only on operator workstations or CI runners.

## Hyperscaler Capabilities

- **Azure (`azure.export.actual_cost.2021_10_01`, `azure.export.amortized_cost.2021_10_01`, `azure.direct.*`):** Emits `ActualCost`-only 63-column `03_azure_ingestion` CSV (`azure_usage_actual_v1_compat.csv`) by default; requires explicit `--include-amortized` to write a separate `azure_usage_amortized_v1_compat.csv`.
- **GCP (`gcp.billing.detailed.v2`, `gcp.billing.standard.v2`):** Emits `invoice.month`-filtered drop-in legacy v1 `gcp_usage_v1_compat.csv` (strictly the 31 legacy `gcp_collect.sh` columns in legacy order) backed by `DECIMAL(38,9)` `*_exact` columns, writes a row-aligned sidecar `gcp_usage_v1_exact_sidecar.csv` next to it (keyed by 1-based `row_index`, containing `invoice_month`, `cost_exact`, `total_credits_exact`, `net_cost_exact`, `cost_at_list_exact`, and `is_month_complete`), gates `cost_brl` strictly to `currency = 'BRL'` with a loud non-BRL warning, reconciles exploded `credits[].amount` and monthly `manifest.control_totals` (`0.00` diff), and surfaces `GCP_INCOMPLETE_MONTH_COVERAGE` months explicitly (excluded from pass/fail tie-out).
- **AWS (`aws.cur2.v1`, `aws.cur_legacy.v1`, `aws.invoicing.summaries.v2`, `aws.ce.monthly_fallback.v2`):** Validates CUR 2.0 Parquet without materializing a legacy CSV, casts all 5 `String`-typed rate columns, RI unit/count fields, and `savings_plan_amortized_upfront_commitment_for_billing_period` to `DECIMAL(38,9)` and all 4 `String`-typed RI/SP dates to `TIMESTAMP`, enforces anti-double-counting checks, ties out `(billing_period, bill_invoice_id)` against `invoice_summaries` (`<= 0.01%` or `<= $0.05 / R$ 0.10`), warns on `AWS_CUR_MANUAL_DISCOUNT_COMPAT`, and isolates `aws.ce.monthly_fallback.v2` (`invoice_reconcilable: false`) from **Invoice** tie-out.

## Install

Requires Python `3.11+` (matching DuckDB's supported Python versions).

```bash
pip install -e ./bridge
# With test dependencies (pytest + pyarrow for synthetic Parquet fixtures):
pip install -e "./bridge[dev]"
```

## Usage

### Reconcile a Local Run (`ico-bridge`)

```bash
ico-bridge \
  --manifest /path/to/run/manifest.json \
  --output-dir /path/to/output \
  [--include-amortized] \
  [--allow-channel-partner] \
  [--memory-limit 1536MB]
```

### Pull a Verified Run (`ico-bridge pull`)

Pull a verified `ico-tools` v2 run from temporary read-only **AWS S3** (cross-account IAM Role + `sts:ExternalId`), **GCP GCS** (SA impersonation or ADC), or **Azure Blob** (User Delegation SAS via `--source-sas-file` or `ICO_SOURCE_SAS_URL`) either to local disk (`--dest-dir`) or directly into **Intellibold**'s **ADLS Gen2** landing zone (`--target-sas-file` / `ICO_TARGET_SAS_URL`), emitting `transfer_receipt.json` (`schema_version: "1.0"`) strictly last:

```bash
# Pull to local directory for immediate reconciliation
ico-bridge pull \
  --source "s3://<YOUR-BUCKET>/ico-exports/<run_id>" \
  --aws-role-arn "arn:aws:iam::123456789012:role/ico-pull-<run_id>" \
  --aws-external-id "<ENGAGEMENT_EXTERNAL_ID>" \
  --dest-dir ./pulled-run

# Pull directly into ADLS Gen2 landing zone (server-side Put Block From URL + streaming fallback)
ico-bridge pull \
  --source "gs://<YOUR-BUCKET>/ico-export/<run_id>" \
  --gcp-impersonate-service-account "<INTELLIBOLD_PULL_SA>" \
  --target-sas-file /path/to/intellibold_target_sas.txt \
  --receipt-out ./transfer_receipt.json
```

Raw SAS signatures (`?sig=`) on the command line are refused with exit code `2`. See [../TRANSFER.md](../TRANSFER.md) for full `ico-bridge pull` flags, zero-static-key grant/revocation templates, and the `transfer_receipt.json` (`schema_version: "1.0"`) contract.
