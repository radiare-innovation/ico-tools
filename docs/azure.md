<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# Microsoft Azure Collector (`scripts/azure_collect.sh`)

`scripts/azure_collect.sh` (`2.0.0`) extracts up to 36 complete calendar months of Azure Cost Management **Billing Exports** (`ActualCost`, `AmortizedCost`, `PriceSheet`, `ReservationTransactions`) plus commitment inventories and utilization into **Customer**-owned BYO Azure Blob Storage.

Zero `pip` dependencies (`bash`, `python3` `3.9+` stdlib, authenticated `az` CLI). Safe for Azure Cloud Shell (`5 GB` `$HOME`, 20-minute idle timeout, non-root).

---

## Prerequisites

- Authenticated Azure CLI (`az login` or Azure Cloud Shell) and `python3` `3.9+`.
- **Storage mode (recommended for 36 months):** A **Customer**-owned, same-tenant BYO Azure Storage Account and container (`--dest`) with:
  - `Microsoft.CostManagementExports` registered on the destination subscription
  - `TLS1_2`, `allowBlobPublicAccess=false`, and `bypass=AzureServices` (if firewalled)
  - `Storage Blob Data Contributor` on the executing identity
  - The collector never creates storage accounts or containers and never deletes staged billing data (`handoff.cleanup_not_performed: true`). Run with `--dry-run` to print copy-pasteable least-privilege setup commands.
- **Direct fallback (`<= 13 months` / `<= 100 MB`):** Strictly read-only `generateCostDetailsReport` download into `--out`.

---

## Quick Start

```bash
# Check version or help
bash scripts/azure_collect.sh --version
bash scripts/azure_collect.sh --help

# 1. Read-only discovery and BYO storage pre-flight (writes no billing data)
bash scripts/azure_collect.sh \
  --dest "https://examplestaging.blob.core.windows.net/ico-exports" \
  --dry-run

# 2. Guided interactive 36-month storage-mode extraction (ranks Azure-owning MCA Billing Profiles first)
bash scripts/azure_collect.sh \
  --dest "https://examplestaging.blob.core.windows.net/ico-exports"

# 3. Non-interactive 36-month storage-mode run (12-month waves, Parquet + Snappy, annual PriceSheet)
bash scripts/azure_collect.sh \
  --dest "https://examplestaging.blob.core.windows.net/ico-exports" \
  --months 36 \
  --customer-id acme-example \
  --non-interactive --skip-disclaimer --skip-acl-review

# 4. Queue exports immediately and collect later from remote checkpoint.json
bash scripts/azure_collect.sh \
  --dest "https://examplestaging.blob.core.windows.net/ico-exports" \
  --run-id run-20261210 --trigger-only \
  --non-interactive --skip-disclaimer --skip-acl-review
bash scripts/azure_collect.sh \
  --resume "https://examplestaging.blob.core.windows.net/ico-exports/run-20261210" \
  --non-interactive --skip-disclaimer --skip-acl-review
```

---

## How It Works

- **Server-side Parquet waves:** Triggers temporary monthly `Microsoft.CostManagement/exports` definitions in concurrent 12-month waves, writing Parquet (Snappy) directly from Azure Cost Management into your BYO container (keeping Cloud Shell `$HOME` under `50 MB`). Temporary export definitions are cleaned up on completion unless `--keep-exports` is passed; staged blobs are never deleted.
- **Verified checkpointing & `--trigger-only`:** Records verified completed months and run parameters in remote `checkpoint.json` so `--resume` survives Azure Cloud Shell's 20-minute idle timeout with zero duplicate triggers.
- **Channel Partner gating:** Detects CSP/MPA topologies (`commercial_pricing_valid: false`, `critical` `AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY`) and requires interactive confirmation or `--allow-channel-partner`.
- **Legacy v1 guard:** Legacy v1 positional arguments are rejected with exit code `2` and the exact translated v2 command.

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
| `--dest URI` | *(none)* | BYO Azure Blob destination (`https://<acct>.blob.core.windows.net/<container>[/prefix]` or `<acct>:<container>[/prefix]`) |
| `--scope ARM_SCOPE` | *(auto)* | Explicit Billing Account, Billing Profile, Invoice Section, or Subscription ARM scope |
| `--run-id ID` | UTC timestamp | Explicit run identifier |
| `--resume DEST/RUN_ID` | *(none)* | Resume polling and remaining waves from remote `checkpoint.json` |
| `--force-direct` | `false` | Override Cloud Shell size gate on local workstations (`<= 13m` still enforced) |
| `--out PATH` | *(none)* | Local output directory (direct mode) or dry-run report path |

### Control & Governance

| Flag | Default | Description |
|---|---|---|
| `--customer-id ID` | `customer` | Customer identifier recorded in `manifest.json` |
| `--dry-run` | `false` | Read-only discovery and pre-flight checks (writes no billing data) |
| `--non-interactive` | `false` | Disable prompts (still requires explicit `--skip-disclaimer`) |
| `--skip-disclaimer` | `false` | Acknowledge Intellibold services-contract disclaimer |
| `--skip-acl-review` | `false` | Skip printing/confirming current identity role assignments |
| `--allow-channel-partner` | `false` | Allow proceeding on detected Channel Partner (CSP/MPA) topology |
| `--strict` | `false` | Exit `2` if any coverage gap or non-complete status occurs |
| `--keep-exports` | `false` | Retain temporary `Microsoft.CostManagement/exports` definitions after completion |
| `--price-sheet-months MODE` | `annual` | `PriceSheet` cadence: `annual` (latest + `-12m` MCA / `-12m,-24m` EA), `latest`, `all`, or `none` |
| `--trigger-only` | `false` | Queue monthly exports into `checkpoint.json` and exit immediately |
| `--max-poll-seconds N` | `1800` | Maximum poll timeout in seconds per wave |
| `--verbose` | `false` | Print verbose Azure REST diagnostic details |
| `--version` | — | Print tool name and version (`2.0.0`) and exit |

**Exit codes:** `0` success (complete, partial, or dry-run ready unless `--strict`), `1` runtime/auth/prerequisite error, `2` invalid CLI usage, legacy positional args, disclaimer/Channel Partner/direct gate, or `--strict` violation, `130` interrupted (`Ctrl+C`).

---

## Next Steps & Related Docs

- **Transfer the staged run to Intellibold:** Follow Step 5 `handoff.txt` or [TRANSFER.md](../TRANSFER.md) (`scripts/ico_push.sh` server-side Blob copy via User Delegation SAS or `ico-bridge pull`).
- **Azure limitation codes & remediation:** [LIMITATIONS.md — Microsoft Azure](../LIMITATIONS.md#microsoft-azure)
- **Azure `schema_profile` IDs:** [MANIFEST_SCHEMA.md — Microsoft Azure](../MANIFEST_SCHEMA.md#microsoft-azure-8)
- **Back to overview:** [README.md](../README.md)
