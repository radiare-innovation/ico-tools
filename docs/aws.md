<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# AWS Collector (`scripts/aws_collect.sh`)

`scripts/aws_collect.sh` (`2.0.0`) extracts up to 36 complete calendar months of AWS **Billing Exports** (CUR 2.0 via `bcm-data-exports` or Legacy CUR), free `invoicing:ListInvoiceSummaries` control totals, and global Savings Plans + enabled-region EC2/RDS RI inventories into **Customer**-owned BYO S3 storage.

Zero `pip` dependencies (`bash`, `python3` `3.9+` stdlib, authenticated `aws` CLI). Safe for AWS CloudShell (`1 GB` `$HOME`).

---

## Prerequisites

- Authenticated `aws` CLI (AWS CloudShell or local STS/SSO session) and `python3` `3.9+`.
- **Storage mode (recommended for 36 months):** A **Customer**-owned BYO S3 bucket/prefix (`--dest s3://<bucket>[/prefix]`) with read access to the CUR source bucket and write access to the destination prefix. The collector never creates buckets and never deletes staged files (`handoff.cleanup_not_performed: true`).
- **Direct fallback (`--mode direct`):** Local download strictly guarded below the `500 MB` + `2×` free-disk CloudShell ceiling (override on local workstations with `--force-direct`).

---

## Quick Start

```bash
# Check version or help
bash scripts/aws_collect.sh --version
bash scripts/aws_collect.sh --help

# 1. Read-only discovery and BYO S3 pre-flight (writes no billing data)
bash scripts/aws_collect.sh --dry-run --dest s3://example-bucket/staging --months 36

# 2. Guided interactive 36-month storage-mode snapshot
bash scripts/aws_collect.sh --dest s3://example-bucket/staging --months 36

# 3. Non-interactive 36-month storage-mode snapshot
bash scripts/aws_collect.sh --dest s3://example-bucket/staging --months 36 \
  --non-interactive --skip-disclaimer --skip-acl-review

# 4. Resume an interrupted run from remote checkpoint.json
bash scripts/aws_collect.sh --resume s3://example-bucket/staging/<run_id> \
  --non-interactive --skip-disclaimer --skip-acl-review
```

---

## How It Works

- **Control-plane pinning & topology detection:** Pins billing, Organizations, Data Exports, Invoicing, Savings Plans, and Cost Explorer calls to `us-east-1`. Classifies `org_management`, `org_member`, `standalone_direct`, `billing_transfer`, and `channel_partner_pro_forma` (requiring confirmation or `--allow-channel-partner` on pro-forma **Channel Partner** views).
- **Manifest-first server-side snapshot:** Resolves files strictly from each period's active `*-Manifest.json` (excluding orphaned `CREATE_NEW_REPORT` objects), server-side copies `< 5 GB` objects via `aws s3api copy-object --checksum-algorithm SHA256` with unencoded Hive `BILLING_PERIOD=YYYY-MM` keys, and branches `>= 5 GB` objects to multipart `aws s3 cp`.
- **Verified checkpointing:** Persists verified periods and run parameters in remote `checkpoint.json` so `--resume` skips only verified periods without duplicating exports.
- **Zero-cost defaults:** Collects free 36-month `invoicing:ListInvoiceSummaries` (`control_totals`) and free global Savings Plans + enabled-region EC2/RDS RI inventories by default. Makes **zero paid Cost Explorer calls** unless `--fallback-cost-explorer` or `--include-ce-commitments` is explicitly passed.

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
| `--dest S3_URI` | *(none)* | BYO S3 destination (`s3://<bucket>[/prefix]`) |
| `--export-name NAME` | *(auto)* | Explicit CUR 2.0 export name or Legacy CUR report name |
| `--export-kind cur2\|legacy_cur` | *(auto)* | Explicit export kind |
| `--run-id ID` | UTC timestamp | Explicit run identifier |
| `--resume S3_URI` | *(none)* | Resume an interrupted run from `<dest>/<run_id>/checkpoint.json` |
| `--force-direct` | `false` | Override `500 MB` CloudShell size gate on local workstations |
| `--out PATH` | *(none)* | Local output directory (direct mode) or dry-run JSON path |
| `--profile NAME` | *(active STS)* | Optional AWS CLI profile name |

### Control, Supplements & Governance

| Flag | Default | Description |
|---|---|---|
| `--customer-id ID` | `customer` | Customer identifier recorded in `manifest.json` |
| `--dry-run` | `false` | Read-only discovery and pre-flight (writes no billing data) |
| `--non-interactive` | `false` | Disable prompts (still requires explicit `--skip-disclaimer`) |
| `--skip-disclaimer` | `false` | Acknowledge Intellibold services-contract disclaimer |
| `--skip-acl-review` | `false` | Skip printing/confirming current IAM identity & policies |
| `--allow-channel-partner` | `false` | Allow proceeding on Billing Conductor / Channel Partner topology |
| `--strict` | `false` | Exit `2` if any coverage gap or non-complete status occurs |
| `--fallback-cost-explorer` | `false` | Opt in to paid Cost Explorer (`$0.01`/page) directional fallback |
| `--include-ce-commitments` | `false` | Opt in to paid Cost Explorer 13-month RI/SP utilization/coverage APIs |
| `--ce-max-pages N` | `200` | Hard safety cap on paid Cost Explorer API pages |
| `--skip-regional-ri` | `false` | Skip regional EC2/RDS `DescribeReserved*` inventory loop |
| `--regions CSV` | *(enabled)* | Restrict regional RI inventory loop to specific regions |
| `--skip-invoice-summaries` | `false` | Skip free 36-month `invoicing:ListInvoiceSummaries` control totals |
| `--verbose` | `false` | Emit per-period and diagnostic detail to terminal |
| `--version` | — | Print collector version (`2.0.0`) and exit |

**Exit codes:** `0` success (complete, partial, or dry-run ready unless `--strict`), `1` runtime/auth/prerequisite error, `2` invalid CLI usage, disclaimer/Channel Partner/direct gate, or `--strict` violation, `130` interrupted (`Ctrl+C`).

---

## Next Steps & Related Docs

- **Transfer the staged run to Intellibold:** Follow Step 5 `handoff.txt` or [TRANSFER.md](../TRANSFER.md) (`scripts/ico_push.sh` server-side S3 copy or zero-static-key cross-account `ico-bridge pull`).
- **AWS limitation codes & remediation:** [LIMITATIONS.md — Amazon Web Services](../LIMITATIONS.md#amazon-web-services)
- **AWS `schema_profile` IDs:** [MANIFEST_SCHEMA.md — Amazon Web Services](../MANIFEST_SCHEMA.md#amazon-web-services-6)
- **Back to overview:** [README.md](../README.md)
