# Security Policy

## Reporting a vulnerability

If you believe you have found a security vulnerability in this repository, please report it privately instead of opening a public issue.

Recommended report contents:

- Affected file, script, query, workflow, or component.
- Description of the issue.
- Steps to reproduce, if safe to share.
- Potential impact.
- Suggested mitigation, if known.

Send the report to:

- security@intellibold.com

If Intellibold uses a different security contact for this repository, replace the address above before publishing.

## Sensitive data handling

Do not submit any of the following in issues, pull requests, commits, discussions, examples, tests, or screenshots:

- Cloud credentials, tokens, API keys, certificates, private keys, or secrets.
- Customer billing exports.
- Invoices or pricing files containing customer-specific data.
- Subscription, tenant, billing account, project, payer, linked account, or resource identifiers unless fully redacted.
- Customer names, negotiated prices, discounts, contracts, account numbers, or commercial terms unless explicitly approved for public disclosure.

## Least privilege

Scripts should request the minimum permissions required for the extraction scenario. Contributors should document required permissions in the relevant script README or usage notes.

For post-extraction data transfer (`scripts/ico_push.sh` and `ico-bridge pull`), see [TRANSFER.md](TRANSFER.md) for zero-static-key grant/revocation rules, approved SAS input channels (raw `?sig=` on CLI is refused with exit `2`), and credential redaction invariants.

## Dependency security

When adding or updating dependencies:

- Prefer actively maintained packages.
- Pin versions where practical.
- Avoid dependencies with unclear or incompatible licenses.
- Review dependency permissions and transitive dependencies.
- Update THIRD_PARTY_NOTICES.md when required.

## Supported versions

Security support applies to the current default branch unless a separate support policy is published for a specific release.
