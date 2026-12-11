<!-- SPDX-License-Identifier: Apache-2.0 -->
# Agent Navigation

- `TESTING.md` — local/CI verification (`bash scripts/dev-check.sh`) and collector harness extension contract.
- `tests/harness/registries.py` — single source of truth for `schema_profile` IDs, limitation codes, and anchors.
- `MANIFEST_SCHEMA.md` — `manifest.json` (`schema_version: "2.0"`) schema, layout, and `datasets/<name>/` paths.
- `TRANSFER.md` — Customer Push (`scripts/ico_push.sh`), Operator Pull (`ico-bridge pull`), ADLS Gen2 / Microsoft Fabric OneLake Shortcut architecture, and `transfer_receipt.json` (`schema_version: "1.0"`) contract.
- `docs/{aws,azure,gcp}.md` — Per-cloud collector module guides linked from the `README.md` walkthrough and index.
- `LIMITATIONS.md` — canonical limitation descriptions, doc anchors, and remediation steps.
- `CODING_STANDARDS.md` — reviewer judgement rules (hard-fail gates, verified checkpointing) and check index.
- `bridge/README.md` — isolated Python/DuckDB operator bridge CLI, reconciliation rules, and test setup.

## Agent skills

### Issue tracker

GitHub Issues in `radiare-innovation/ico-tools` (via `gh`). See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Complexity labels

Independent `intelligence` (`low`–`ultra-high`) and `reasoning` (`low`–`high`) axes with `ico-tools`-specific anchors and family dispatch table. See `docs/agents/complexity-labels.md`.

### Domain docs

Single-context (`GLOSSARY.md` + `docs/adr/` at repo root, created lazily). See `docs/agents/domain.md`.
