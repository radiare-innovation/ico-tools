<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# Customer-to-Intellibold Transfer Guide

This guide covers moving completed `ico-tools` v2 extraction runs (`manifest.json` `schema_version: "2.0"`) from **Customer**-owned BYO object storage (or direct-mode local directories) into **Intellibold**'s **Azure Data Lake Storage Gen2 (ADLS Gen2)** landing zone—or to an operator's local workstation via `ico-bridge pull`—with zero static cloud keys, verified integrity, resumability, and an atomic completion receipt (`transfer_receipt.json`, `schema_version: "1.0"`).

---

## 1. Architecture & Microsoft Fabric Integration

`ico-tools` decouples **extraction** (`scripts/*_collect.sh`) from **transfer** (`scripts/ico_push.sh` and `ico-bridge pull`):

- Collectors stage data strictly inside **Customer**-owned storage (or a small local `--out` directory in `--mode direct`) and set `handoff.cleanup_not_performed: true` in `manifest.json`.
- **Two supported transfer models:**
  1. **Option 1 — Customer-Initiated Push (`scripts/ico_push.sh`):** Zero-`pip`, single-file `bash` + stdlib Python `3.9+` script executed by the **Customer** in Cloud Shell or a workstation. Uses Azure Blob **server-side copy (`Put Block From URL`)** whenever source signed URLs are available (zero Cloud Shell disk or network bytes), with automatic **bounded-RAM in-memory streaming (`Put Block`)** fallback.
  2. **Option 2 — Intellibold-Initiated Pull (`ico-bridge pull`):** Operator-side CLI executed by **Intellibold** using temporary, prefix-scoped, zero-static-key read-only grants from the **Customer**, pulling either to local disk (`--dest-dir`) for immediate reconciliation or directly into **Intellibold**'s ADLS Gen2 landing zone (`--target-sas-file` / `ICO_TARGET_SAS_URL`).

### ADLS Gen2 Landing Zone & Microsoft Fabric OneLake

**Intellibold** provisions a dedicated **ADLS Gen2** landing container (`https://<ACCOUNT>.blob.core.windows.net/<CONTAINER>/<prefix>`) scoped per engagement via a short-lived **User Delegation SAS** (up to 7 days lifetime, `rcw` or `cw` permissions).

> **Why ADLS Gen2 instead of direct Microsoft Fabric OneLake SAS?**  
> Microsoft Fabric OneLake SAS tokens are capped at a **1-hour** maximum lifetime, which is shorter than multi-gigabyte 36-month transfers and asynchronous customer handoffs. Instead, **Intellibold** mounts the ADLS Gen2 landing container into **Microsoft Fabric** via a **OneLake Shortcut** or **Fabric Pipeline**. Downstream Fabric ingestion pipelines trigger on the atomic arrival of `transfer_receipt.json` (`schema_version: "1.0"`).

Target layout inside the ADLS Gen2 container:

```text
<target_prefix>/<hyperscaler>/<run_id>/
  datasets/<dataset_name>/...    # Phase 1: Dataset data files
  handoff.txt                    # Phase 2: Auxiliary handoff/log/checklist files
  export.log                     # Phase 2
  backfill_checklist.txt         # Phase 2 (when present)
  manifest.json                  # Phase 3: Validated v2.0 manifest (unchanged)
  transfer_receipt.json          # Phase 4: Atomic completion receipt (strictly last)
```

---

## 2. Security & Credential Handling Rules

1. **No raw SAS signatures on CLI:** Both `scripts/ico_push.sh` and `ico-bridge pull` **refuse with exit code `2`** if any CLI argument contains `?sig=`, `&sig=`, `x-amz-signature=`, or `x-goog-signature=` (preventing secret leakage in shell history and `ps` listings).
2. **Approved SAS input channels (precedence order):**
   - `--target-sas-file <path>` (or `-` for stdin; note: `--target-sas-file -` and `--source-sas-file -` cannot both use stdin)
   - `--target-sas-env <VAR>` (`ico-bridge pull`) or `ICO_TARGET_SAS_URL` environment variable
   - Hidden interactive TTY prompt (`getpass`) when not `--non-interactive`
   - For Azure Blob read-only sources: `--source-sas-file <path|->`, `ICO_SOURCE_SAS_URL` (configurable via `--source-sas-env` in `ico-bridge pull`), or in `ico_push.sh` an active Azure CLI User Delegation SAS (`--as-user --auth-mode login`) / hidden TTY prompt.
3. **Log & receipt redaction:** All SAS query strings (`?sig=...`), AWS presigned signatures, and GCP signed URL parameters are redacted from stdout, stderr, error messages, and `transfer_receipt.json`.
4. **Target SAS permissions (`rcw` vs `cw`):**
   - **`rcw` (Read, Create, Write — recommended):** Enables `HEAD` pre-checks for **skip-verified resumability** (comparing remote `Content-Length` and `Content-MD5` / source checksums before skipping; never skips on existence alone) and post-upload `HEAD` verification.
   - **`cw` (Create, Write — write-only):** Supported cleanly. `ico_push.sh` and `ico-bridge pull` probe `HEAD` once; on `403`, they gracefully degrade to `cw` mode (`target_sas_permissions_mode: "cw"`), relying on pre-commit checksum verification + `Put Block List` `x-ms-blob-content-md5` without `HEAD` resume.
5. **Cloud Shell `> 5 GiB` streaming guard (`ico_push.sh`):** When `ico_push.sh` detects a Cloud Shell environment (`AWS_EXECUTION_ENV=CloudShell`, `ACC_CLOUD`, or `CLOUD_SHELL=true`) and total bytes routed to **in-memory streaming** exceed **5 GiB** (`5 * 1024^3` bytes), it warns and requires interactive TTY confirmation (or exits `2` in `--non-interactive` mode). Use server-side copy (`--gcs-sign-sa` on GCP, `aws s3 presign` on AWS, or User Delegation SAS on Azure) or run from a non-Cloud-Shell VM.

---

## 3. Policy Gates & Manifest Validation

Before any transfer begins, both `scripts/ico_push.sh` and `ico-bridge pull` validate `manifest.json` (`schema_version: "2.0"`) and enforce hard-fail gates (**exit code `2`**):

- **Invalid manifest / path traversal:** Missing required fields, unsupported `schema_version`, invalid `datasets/<name>/...` relative paths, `..` segments, or `transfer_receipt.json` listed in `manifest.handoff.artifacts` → **hard-fail (`exit 2`)**.
- **`status: "blocked"` or `"dry_run"`:** Always refused (**`exit 2`**); cannot be overridden.
- **`status: "partial"`:** Refused (**`exit 2`**) unless `--allow-partial` is explicitly passed or confirmed interactively (`y/N`) in a TTY (always refused with `exit 2` in `--non-interactive` or non-TTY mode).
- **`scope.commercial_pricing_valid: false` (Channel Partner / pro-forma):** Refused (**`exit 2`**) unless `--allow-channel-partner` is explicitly passed or confirmed interactively (`y/N`) in a TTY (always refused with `exit 2` in `--non-interactive` or non-TTY mode).

---

## 4. Option 1: Customer-Initiated Push (`scripts/ico_push.sh`)

`scripts/ico_push.sh` (`2.0.0`) requires only `bash` and `python3` (`3.9+`, stdlib only) plus the cloud CLI matching the source (`aws`, `az`, or `gcloud`).

### CLI Reference

| Flag | Default | Description |
|---|---|---|
| `--source <URI\|DIR>` | *(required)* | Local direct-mode directory, `s3://<bucket>/<prefix>`, `gs://<bucket>/<prefix>`, or Azure Blob `https://<account>.blob.core.windows.net/<container>/<prefix>` |
| `--target-sas-file <PATH\|->` | `ICO_TARGET_SAS_URL` / TTY | File containing target ADLS Gen2 SAS URL, or `-` for stdin |
| `--source-sas-file <PATH\|->` | `ICO_SOURCE_SAS_URL` / CLI / TTY | File containing read-only Azure Blob source SAS URL/token, or `-` for stdin |
| `--dry-run` | `false` | Validate manifest, policy gates, source files, and target connectivity without uploading data or writing `transfer_receipt.json` |
| `--require-server-side` | `false` | Hard-fail (`exit 2`) if server-side `Put Block From URL` is unavailable, blocked, or cannot verify a declared `sha256` checksum via source metadata (note: runs containing small collector-uploaded `sha256` supplements without `sha256_full_object` metadata naturally use default `mixed` mode—server-side copy for bulk exports plus streaming SHA-256 for those supplements) |
| `--allow-partial` | `false` | Allow transferring a run with `manifest.status == "partial"` |
| `--allow-channel-partner` | `false` | Allow transferring a run with `commercial_pricing_valid: false` |
| `--non-interactive` | `false` | Disable interactive prompts; fail fast (`exit 2`) when confirmation or input is required |
| `--receipt-out <PATH>` | *(none)* | Write a local copy of the verified `transfer_receipt.json` after completion |
| `--block-size-mb <1-100>` | `8` | Streaming `Put Block` chunk size in MiB |
| `--copy-block-size-mb <1-4000>` | `100` | Server-side `Put Block From URL` chunk size in MiB |
| `--source-url-expiry-minutes <5-720>` | `60` | Expiry in minutes for minted read-only source URLs |
| `--aws-profile <NAME>` | *(active STS)* | Optional AWS CLI profile for `s3://` sources |
| `--aws-region <REGION>` | *(CLI default)* | Optional AWS region for `s3://` sources |
| `--gcs-sign-sa <EMAIL>` | *(none)* | Optional GCP service account (`<GCS_SIGNING_SA>`) for keyless V4 signed GET URLs (`gcloud storage sign-url --impersonate-service-account`) enabling server-side copy; when omitted, streams via `gcloud storage cat` |
| `--max-retries <N>` | `4` | Maximum transient HTTP retry attempts per request |
| `--version` | — | Print `ico_push.sh 2.0.0` and exit `0` |

**Exit codes:** `0` success, `1` transfer/integrity/runtime error (no `transfer_receipt.json` written), `2` CLI usage/security/policy gate refusal, `130` interrupted (`Ctrl+C`, no `transfer_receipt.json` written).

### Per-Cloud Push Runbooks

#### AWS S3 (`s3://`) — Server-Side Copy
Uses `aws s3 presign` to mint short-lived GET URLs and copies directly from S3 to ADLS Gen2 via `Put Block From URL` (zero CloudShell disk):

```bash
# 1. Dry-run validation
bash scripts/ico_push.sh \
  --source "s3://<YOUR-BUCKET>/ico-exports/<run_id>" \
  --target-sas-file /path/to/intellibold_target_sas.txt \
  --dry-run

# 2. Execute transfer (require server-side copy; save local receipt copy)
bash scripts/ico_push.sh \
  --source "s3://<YOUR-BUCKET>/ico-exports/<run_id>" \
  --target-sas-file /path/to/intellibold_target_sas.txt \
  --require-server-side \
  --receipt-out ./transfer_receipt.json
```

#### Microsoft Azure Blob (`https://<ACCOUNT>.blob.core.windows.net/...`) — Server-Side Copy
Mints a short-lived read-only User Delegation SAS via `az storage container generate-sas --as-user --auth-mode login` (or reads `--source-sas-file` / `ICO_SOURCE_SAS_URL`) and copies server-side via `Put Block From URL`:

```bash
bash scripts/ico_push.sh \
  --source "https://<ACCOUNT>.blob.core.windows.net/<CONTAINER>/<prefix>/<run_id>" \
  --target-sas-file /path/to/intellibold_target_sas.txt \
  --receipt-out ./transfer_receipt.json
```

#### Google Cloud Storage (`gs://`) — Keyless Server-Side Copy or Streaming Fallback
- **Keyless server-side copy (recommended for runs `> 5 GiB`):** Pass `--gcs-sign-sa "<GCS_SIGNING_SA>"` (uses `gcloud storage sign-url --impersonate-service-account`; zero JSON key files; caller needs `roles/iam.serviceAccountTokenCreator` on `<GCS_SIGNING_SA>` and `<GCS_SIGNING_SA>` needs `roles/storage.objectViewer` on the bucket/prefix).
- **Automatic streaming fallback:** Omit `--gcs-sign-sa` (or if `Put Block From URL` is blocked by network/firewall) to stream in-memory via `gcloud storage cat` (zero Cloud Shell disk).

```bash
# Option A: Keyless server-side copy (zero JSON keys)
bash scripts/ico_push.sh \
  --source "gs://<YOUR-BUCKET>/ico-export/<run_id>" \
  --gcs-sign-sa "<GCS_SIGNING_SA>" \
  --target-sas-file /path/to/intellibold_target_sas.txt \
  --receipt-out ./transfer_receipt.json

# Option B: Bounded-RAM streaming fallback (no signing SA required)
bash scripts/ico_push.sh \
  --source "gs://<YOUR-BUCKET>/ico-export/<run_id>" \
  --target-sas-file /path/to/intellibold_target_sas.txt \
  --receipt-out ./transfer_receipt.json
```

#### Local Direct Mode (`./out_dir`)
Streams local files in bounded-RAM `Put Block` chunks while computing SHA-256 and Content-MD5 on the fly:

```bash
bash scripts/ico_push.sh \
  --source ./ico-direct-output \
  --target-sas-file /path/to/intellibold_target_sas.txt \
  --receipt-out ./transfer_receipt.json
```

---

## 5. Option 2: Intellibold-Initiated Pull (`ico-bridge pull`)

When enterprise policy prefers **Intellibold** to pull from **Customer** storage, the **Customer** creates a temporary, prefix-scoped, **zero-static-key** read-only grant, shares the coordinates, and revokes the grant immediately once `transfer_receipt.json` is confirmed.

### Zero-Static-Key Customer Grant & Revocation Templates

> **Never** create static AWS IAM user access keys, Azure Storage Account shared keys, or GCP service account JSON key files.

#### AWS S3 (Cross-Account IAM Role + `sts:ExternalId`)
```bash
# 1. Grant temporary prefix-scoped read-only role
cat > /tmp/ico-pull-trust.json <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {"AWS": "arn:aws:iam::<INTELLIBOLD_AWS_ACCOUNT_ID>:root"},
    "Action": "sts:AssumeRole",
    "Condition": {"StringEquals": {"sts:ExternalId": "<ENGAGEMENT_EXTERNAL_ID>"}}
  }]
}
EOF
aws iam create-role --role-name "ico-pull-<run_id>" --assume-role-policy-document file:///tmp/ico-pull-trust.json

cat > /tmp/ico-pull-s3.json <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::<YOUR-BUCKET>",
      "Condition": {"StringLike": {"s3:prefix": ["<run_prefix>/*"]}}
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::<YOUR-BUCKET>/<run_prefix>/*"
    }
  ]
}
EOF
aws iam put-role-policy --role-name "ico-pull-<run_id>" --policy-name "ico-pull-readonly" --policy-document file:///tmp/ico-pull-s3.json

# 2. Revoke immediately after transfer_receipt.json is confirmed
aws iam delete-role-policy --role-name "ico-pull-<run_id>" --policy-name "ico-pull-readonly"
aws iam delete-role --role-name "ico-pull-<run_id>"
rm -f /tmp/ico-pull-trust.json /tmp/ico-pull-s3.json
```

#### Microsoft Azure Blob (User Delegation SAS)
```bash
# 1. Mint temporary read-only User Delegation SAS (rl)
EXPIRY=$(date -u -d '+72 hours' '+%Y-%m-%dT%H:%MZ' 2>/dev/null || date -u -v+72H '+%Y-%m-%dT%H:%MZ')
az storage container generate-sas --account-name <ACCOUNT> --name <CONTAINER> \
  --permissions rl --expiry "$EXPIRY" --https-only --auth-mode login --as-user -o tsv

# 2. Revoke all User Delegation Keys immediately after transfer_receipt.json is confirmed
az storage account revoke-delegation-keys --name <ACCOUNT> --resource-group <RESOURCE_GROUP>
```

#### Google Cloud Storage (CEL Prefix-Conditioned IAM Binding)
```bash
# 1. Grant temporary prefix-conditioned roles/storage.objectViewer
gcloud storage buckets add-iam-policy-binding "gs://<YOUR-BUCKET>" \
  --member="serviceAccount:<INTELLIBOLD_PULL_SA>" \
  --role="roles/storage.objectViewer" \
  --condition='expression=resource.name.startsWith("projects/_/buckets/<YOUR-BUCKET>/objects/<run_prefix>/"),title=ico-pull-<run_id>,description=Temporary read-only ICO pull grant'

# 2. Revoke immediately after transfer_receipt.json is confirmed
gcloud storage buckets remove-iam-policy-binding "gs://<YOUR-BUCKET>" \
  --member="serviceAccount:<INTELLIBOLD_PULL_SA>" \
  --role="roles/storage.objectViewer" \
  --condition='expression=resource.name.startsWith("projects/_/buckets/<YOUR-BUCKET>/objects/<run_prefix>/"),title=ico-pull-<run_id>,description=Temporary read-only ICO pull grant'
```

### `ico-bridge pull` CLI Reference & Examples

`ico-bridge pull` supports two mutually exclusive destinations:
- **Local directory (`--dest-dir <PATH>`):** Pulls verified files + `manifest.json` + `transfer_receipt.json` to local disk for immediate `ico-bridge --manifest <PATH>/manifest.json --output-dir ...` reconciliation.
- **Direct ADLS Gen2 landing zone (`--target-sas-file <PATH|->` / `--target-sas-env <VAR>` / `ICO_TARGET_SAS_URL`):** Pulls directly from Customer storage into ADLS Gen2 using `Put Block From URL` (with automatic `stream_put_block` fallback unless `--require-server-side` is set).

Key `ico-bridge pull` flags (run `ico-bridge pull --help` for full details):
- Source: `--source <URI>`
- Destination: `--dest-dir <PATH>` **or** `--target-sas-file <PATH|->` / `--target-sas-env <VAR>` (default `ICO_TARGET_SAS_URL`)
- AWS source auth: `--aws-role-arn <ARN>`, `--aws-external-id <ID>`, `--aws-profile <NAME>`, `--aws-region <REGION>`, `--aws-session-name <NAME>` (default `ico-bridge-pull`)
- GCP source auth: `--gcp-impersonate-service-account <EMAIL>`, `--gcp-project <ID>`
- Azure source auth: `--source-sas-file <PATH|->`, `--source-sas-env <VAR>` (default `ICO_SOURCE_SAS_URL`)
- Transfer & gates: `--dry-run`, `--require-server-side`, `--non-interactive`, `--block-size-mb <1-100>` (default `8`), `--max-retries <N>` (default `4`), `--allow-partial`, `--allow-channel-partner`, `--receipt-out <PATH>`

```bash
# Pull from AWS S3 (cross-account role + ExternalId) directly into ADLS Gen2
ico-bridge pull \
  --source "s3://<YOUR-BUCKET>/ico-exports/<run_id>" \
  --aws-role-arn "arn:aws:iam::123456789012:role/ico-pull-<run_id>" \
  --aws-external-id "<ENGAGEMENT_EXTERNAL_ID>" \
  --target-sas-file /path/to/intellibold_target_sas.txt \
  --receipt-out ./transfer_receipt.json

# Pull from GCP GCS to local directory for immediate reconciliation
ico-bridge pull \
  --source "gs://<YOUR-BUCKET>/ico-export/<run_id>" \
  --gcp-impersonate-service-account "<INTELLIBOLD_PULL_SA>" \
  --dest-dir ./pulled-run

# Pull from Azure Blob (SAS via file) directly into ADLS Gen2
ico-bridge pull \
  --source "https://<ACCOUNT>.blob.core.windows.net/<CONTAINER>/<run_id>" \
  --source-sas-file /path/to/customer_ro_sas.txt \
  --target-sas-file /path/to/intellibold_target_sas.txt
```

---

## 6. `transfer_receipt.json` (`schema_version: "1.0"`) Contract

Downstream **Microsoft Fabric** ingestion pipelines must trigger **only** on the arrival of `transfer_receipt.json` inside `<target_prefix>/<hyperscaler>/<run_id>/`.

### Atomic 4-Phase Upload Order

Both `scripts/ico_push.sh` and `ico-bridge pull` enforce the same strict ordering:

1. **Phase 1 — Dataset files:** All `datasets[].files[]` objects are transferred/skip-verified and checksum-verified.
2. **Phase 2 — Auxiliary artifacts:** Non-manifest artifacts in `manifest.handoff.artifacts` (`handoff.txt`, `export.log`, `backfill_checklist.txt`, etc.) are streamed and SHA-256 verified (`computed_sha256` populated on upload).
3. **Phase 3 — `manifest.json`:** The validated `manifest.json` (`schema_version: "2.0"`) is uploaded unchanged and verified.
4. **Phase 4 — `transfer_receipt.json`:** Written **strictly last** via atomic single-request `Put Blob` (or atomic local temp-file rename). Any failure or `Ctrl+C` in Phases 1–3 exits non-zero (`1` or `130`) **without writing `transfer_receipt.json`**.

### Top-Level Fields

| Field | Type / Values | Description |
|---|---|---|
| `schema_version` | `"1.0"` | Receipt contract version |
| `status` | `"complete"` | Always `"complete"` when written |
| `transfer_id` | `string` | Unique transfer ID (`tx-<UTC>-<run_id>` for push, `pull-<run_id>-<sha12>` for pull) |
| `direction` | `"customer_push"` \| `"operator_pull"` | Transfer direction |
| `transport` | `"put_block_from_url"` \| `"stream_put_block"` \| `"mixed"` \| `"local_pull"` | Overall transfer transport across dataset files |
| `tool` | `{name, version, started_at, completed_at}` | Tool name (`"ico_push.sh"` or `"ico-bridge pull"`), version, and ISO-8601 UTC timestamps |
| `run` | `{manifest_schema_version, manifest_sha256, customer_id, hyperscaler, run_id, manifest_status, source_mode, commercial_pricing_valid, acknowledged_gates}` | Copied run identity, `manifest.json` SHA-256, and `{allow_partial, allow_channel_partner}` |
| `endpoints` | `object` | Redacted source/target URIs (never contains `?sig=` or signed query params): ADLS targets emit `{source_uri, target_base_uri, target_run_uri, target_sas_permissions_mode}` (`"rcw"` \| `"cw"`); local pull emits `{source_uri, dest_dir}` |
| `totals` | `{dataset_files, auxiliary_files, manifest_files, total_files, transferred_files, skipped_verified_files, transferred_bytes, skipped_verified_bytes, verified_bytes}` | File and byte accounting across transferred and skip-verified files |
| `files[]` | `array<object>` | Per-file entries: `path`, `role` (`"dataset"` \| `"auxiliary"` \| `"manifest"`), `dataset` (`string \| null`), `bytes`, `transport` (`"put_block_from_url"` \| `"stream_put_block"` \| `"put_blob_empty"` \| `"skipped_verified"` \| `"local_pull"`), `manifest_checksum`, `target_content_md5`, `computed_sha256`, `verification_method`, `verified: true` (plus `skipped_verified: bool` in `ico-bridge pull`) |
| `source_cleanup_not_performed` | `true` | Always `true`; source files are never auto-deleted |

### Integrity Verification Matrix

| Scenario | Pre-Commit / Source Check | Target Check (`rcw` vs `cw`) |
|---|---|---|
| **Server-side copy (`put_block_from_url`)** | Source `content_md5` / `sha256_full_object` / `sha256_composite` / `etag` / `crc32c` / `bytes` | `rcw`: `HEAD` confirms `Content-Length` and `Content-MD5` (when available); `cw`: `Put Block List` sets `x-ms-blob-content-md5` when source `content_md5` is known |
| **Streaming upload (`stream_put_block`)** | Computes SHA-256 & MD5 in-memory while streaming and verifies against `manifest_checksum` **before** `Put Block List` | `rcw`: `HEAD` confirms `Content-Length` & `Content-MD5`; `cw`: `Put Block List` sets `x-ms-blob-content-md5` |
| **Skip-verified resume (`skipped_verified`)** | Requires `rcw` (`HEAD` allowed) and matching `bytes` + `Content-MD5` (or verified `x-ms-meta-ico_*` + `x-ms-meta-ico_checksum_verified: true` metadata for non-MD5 checksums) | Never skips on blob existence or size alone |
| **Zero-byte files (`put_blob_empty`)** | Verifies `0` bytes + empty checksum against manifest | Single atomic `Put Blob` (`0` bytes) |

---

## 7. Optional Manual Source Cleanup (After Receipt Confirmation)

`ico-tools` **never** deletes **Customer** source files automatically (`cleanup_not_performed: true` in `manifest.json`, `source_cleanup_not_performed: true` in `transfer_receipt.json`). Only **after** `transfer_receipt.json` is confirmed at the target:

- **AWS S3:** `aws s3 rm --recursive "s3://<YOUR-BUCKET>/<run_prefix>" --region <REGION>`
- **Azure Blob:** `az storage blob delete-batch --account-name <ACCOUNT> --source <CONTAINER> --pattern "<run_prefix>/*" --auth-mode login`
- **GCP GCS:** `gcloud storage rm -r "gs://<YOUR-BUCKET>/<run_prefix>"`
- **Local direct mode:** `rm -rf "<local_out_dir>"`
