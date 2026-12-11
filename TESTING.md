<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# Testing Guide

`ico-tools` uses a two-tier verification model:

- **Tier 1 (Automated, PR-blocking CI):** Zero-`pip`, stdlib-only unit and contract tests running in `< 5 seconds` on Python `3.9` and `3.12`, plus `bash -n`, `shellcheck`, `LIMITATIONS.md` anchor parity, and privacy linting.
- **Tier 2 (Manual Pre-Release Live Runbook):** One-time live Cloud Shell and scale verification executed against private validation accounts (`< $1`, `~2 hours`) before cutting a release or upstreaming PRs.

---

## Tier 1: Local & CI Execution

### Prerequisites

- Python `3.9+` (stdlib only for collectors and `tests/`).
- `bash` and `shellcheck` (locally you can install `shellcheck-py` into an external throwaway virtualenv outside the repo).

### Commands

Run the full local Tier 1 check suite with one command (uses `uv`, installing it via its official installer if absent, to run `bash -n`, `shellcheck`, stdlib tests + privacy lint on Python `3.9` and `3.12`, and the bridge `pytest` suite on Python `3.12`):

```bash
bash scripts/dev-check.sh
```

To run individual checks directly (matching CI jobs):

```bash
# 1. Bash syntax check on all collector scripts
for f in scripts/*.sh; do bash -n "$f"; done

# 2. ShellCheck static analysis
shellcheck scripts/*.sh

# 3. Full stdlib test suite (harness self-checks, repo contracts, collector seam tests)
python3 -m unittest discover -s tests -v

# 4. Standalone privacy regex lint (also covered inside tests/test_repo_contracts.py)
python3 -m tests.privacy_lint .
```

> **Note on legacy v1 scripts:** `scripts/azure_collect.sh` and `scripts/gcp_collect.sh` currently pass `bash -n` and `shellcheck`. `tests/harness/privacy.py` skips the legacy v1 `scripts/gcp_collect.sh` only while it lacks `# --- BEGIN EMBEDDED PYTHON ---` (due to an upstream v1.0.0 comment placeholder); once replaced by the v2 collector, privacy linting enforces it automatically.

---

## Shared Harness Extension Contract

Later tickets extend the test suite without editing shared foundation files:

### Collector Tickets (Azure, GCP, AWS)

Each collector is a single-file `bash` + embedded Python (`3.9+`) script under `scripts/<hyperscaler>_collect.sh` containing:

```python
# --- BEGIN EMBEDDED PYTHON ---
def main(argv, runtime=None):
    ...

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
# --- END EMBEDDED PYTHON ---
```

Drop in `tests/test_<hyperscaler>_*.py` and import from `tests.harness`:

- **`load_embedded_python(Path("scripts/<hyperscaler>_collect.sh"))`**: loads the embedded Python block into memory without executing `if __name__ == "__main__":`, returning a module exposing `main(argv, runtime)`.
- **`FakeRuntime(...)`**, **`CmdResult`**, **`HttpResponse`**: deterministic in-memory adapter covering the six runtime side effects (`run_cmd`, `http_request`, `now`/`utc_now`/`sleep`, `is_tty`/`prompt`, `env`/`getenv`, `disk_free`) with full call recording (`cmd_calls`, `http_calls`, `sleep_calls`, `prompts`).
- **`assert_valid_manifest_v2(manifest)`** / **`validate_manifest_v2(manifest)`**: validates every emitted `manifest.json` against `schema_version: "2.0"` and canonical registries.
- **`SCHEMA_PROFILES`**, **`SCHEMA_PROFILES_BY_HYPERSCALER`**, **`LIMITATION_REGISTRY`**, **`ALL_DOC_ANCHORS`**: single source of truth for canonical IDs, severities, and anchors.

### Operator Bridge CLI Ticket (`bridge/`)

The optional Python + DuckDB operator bridge lives in an isolated `bridge/` directory with its own dependency metadata and `pytest` suite (`bridge/tests/`). CI can add a dedicated `bridge` job without introducing any `pip` dependency into the zero-`pip` collector tests.

---

## Tier 2: Pre-Release Manual Cloud Shell Verification Checklist

Execute once against private validation accounts after collector PRs merge and before upstream release (never commit any **Customer** or sandbox identifiers):

### Certified Scale Envelope

- `36` complete calendar months
- Up to `2 TB` total raw volume per **Hyperscaler**
- Up to `50 GB` / `500` shards per monthly partition (including AWS CUR objects `>= 5 GB`)
- Up to `500` GCP BigQuery datasets
- `< 50 MB` peak Cloud Shell `$HOME` disk footprint
- `< 2 GB` RAM operator bridge streaming

### Per-Hyperscaler Live Checks

- [ ] **Microsoft Azure**
  - Run a full 36-month storage-mode wave export (`72+` monthly runs + multi-part `PriceSheet`) in a real browser Azure Cloud Shell.
  - Force-disconnect the browser session mid-wave, reconnect, and verify `--resume <dest>/<run_id>` completes with zero duplicate exports.
  - Confirm peak `$HOME` usage stays `< 50 MB` and `manifest.json` passes `validate_manifest_v2`.
- [ ] **Google Cloud Platform**
  - Run a one-off BigQuery SQL multi-shard (`> 1 GB`) `EXPORT DATA` check (drop temporary table immediately after) to verify multi-shard wildcard indexing and `#<generation>` stripping.
  - Run a storage-mode export in a real browser GCP Cloud Shell, force-disconnect mid-run, and verify `--resume <dest>/<run_id>` completes cleanly with `< 50 MB` peak `$HOME` usage.
- [ ] **Amazon Web Services**
  - Stage a temporary `5.1 GB` test object to verify `>= 5 GB` multipart `aws s3 cp` branching and `sha256_composite` / `etag` recording (delete temporary object immediately after).
  - Stage a temporary `550 MB` object to verify the direct-mode `500 MB` + `2×` disk hard gate exits `2` cleanly (delete temporary object immediately after).
  - Run a storage-mode CUR snapshot in a real browser AWS CloudShell, force-disconnect mid-run, and verify `--resume <dest>/<run_id>` completes cleanly with `< 50 MB` peak `$HOME` usage and zero paid Cost Explorer API calls.

### Transfer & ADLS Gen2 / Fabric OneLake Live Checks

See [TRANSFER.md](TRANSFER.md) for full runbooks and `transfer_receipt.json` (`schema_version: "1.0"`) verification rules:

- [ ] **AWS CloudShell S3 → ADLS Gen2 (`scripts/ico_push.sh`)**
  - Push a multi-part S3 run via `--require-server-side` and `--target-sas-file`, confirming zero CloudShell `$HOME` disk usage and `transport: "put_block_from_url"` in `transfer_receipt.json`.
  - Interrupt mid-run and re-run with an `rcw` target SAS to confirm skip-verified resume (`skipped_verified_files > 0`).
- [ ] **Azure Cloud Shell Blob → ADLS Gen2 (`scripts/ico_push.sh`)**
  - Push a staged Azure Blob run using `az storage container generate-sas --as-user --auth-mode login` (no static keys), verifying `cw` graceful degrade and `rcw` resume.
- [ ] **GCP Cloud Shell GCS → ADLS Gen2 (`scripts/ico_push.sh`)**
  - Verify keyless server-side copy with `--gcs-sign-sa "<GCS_SIGNING_SA>"` (`transport: "put_block_from_url"`) and automatic bounded-RAM streaming fallback (`gcloud storage cat`) when `--gcs-sign-sa` is omitted.
- [ ] **Local Direct Mode → ADLS Gen2 (`scripts/ico_push.sh`)**
  - Push a local `--mode direct` directory and verify `transfer_receipt.json` (`direction: "customer_push"`, `source_cleanup_not_performed: true`).
- [ ] **ADLS Gen2 + Microsoft Fabric OneLake Shortcut Arrival & Grant Revocation (`ico-bridge pull`)**
  - Run `ico-bridge pull` into both `--dest-dir` (followed by `ico-bridge` reconciliation) and the private ADLS Gen2 landing container mounted as a **Microsoft Fabric OneLake Shortcut**.
  - Confirm `transfer_receipt.json` (`schema_version: "1.0"`) arrives strictly last, triggers the downstream Fabric ingestion check, and all temporary Customer pull grants (`aws iam delete-role`, `az storage account revoke-delegation-keys`, `gcloud storage buckets remove-iam-policy-binding`) are revoked immediately after.
