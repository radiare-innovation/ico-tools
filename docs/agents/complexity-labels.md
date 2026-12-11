<!-- SPDX-License-Identifier: Apache-2.0 -->
# Complexity Labels

Two label families that answer one question: **how much model does this issue need?** `/triage` and `/to-tickets` apply them; whoever dispatches the work reads them and picks a model and an effort level before spawning an agent.

They are a separate vocabulary from the triage state roles. State says whether an issue is actionable, complexity says who should take it. Don't collapse them.

| Canonical axis | Label strings                                                                                  |
| -------------- | ---------------------------------------------------------------------------------------------- |
| intelligence   | `intelligence: low` · `intelligence: medium` · `intelligence: high` · `intelligence: ultra-high` |
| reasoning      | `reasoning: low` · `reasoning: medium` · `reasoning: high`                                     |

Edit the label strings to match whatever vocabulary your tracker already uses.

## The two axes are not the same thing

**Intelligence** is how much capability the change needs: how subtle the area is, how much of the system has to be held at once, how bad a plausible-looking wrong answer would be.

**Reasoning** is how much has to be worked out before the code is right. It tracks deliberation, not volume. A mechanical rename across forty files is `reasoning: low`. A five-line fix to an ordering bug is `reasoning: high`.

They come apart constantly. A tricky pure function in an isolated module is `intelligence: low` with `reasoning: high`. A cross-package rename with an obvious mechanical shape is `intelligence: high` with `reasoning: low`.

## Intelligence

**`intelligence: ultra-high`.** The strongest model is worth its price because the design itself is the open question, and a wrong design is expensive to back out of:

- a new architecture or protocol with no pattern in the repo to copy
- the design of a security or data-integrity mechanism, rather than a change inside one
- a ticket a `high` run already attempted and got subtly wrong

It is rare by construction. If more than a handful of open issues carry it, the bar has slipped back down to `high`.

**`intelligence: high`.** The change can be wrong in a way CI won't catch:

- **Silent gate, security, or privacy failures:** softening any spec *enforce* / *fail* / *refuse* gate into a warning or default-pass (`CODING_STANDARDS.md` rule #1), leaking SAS/bearer tokens in CLI args, logs, or receipts, or failing to gate Channel Partner (`commercial_pricing_valid: false`) runs
- **Silent data loss in resumable extraction or transfer:** writing unverified months, periods, or objects to `checkpoint.json` or emitting an atomic completion receipt before verifying outputs (`CODING_STANDARDS.md` rule #2)
- **Financial and reconciliation accuracy:** mixing `ActualCost` and `AmortizedCost` rows, losing `DECIMAL(38,9)` / `DECIMAL(18,10)` precision, currency gating (`BRL` vs non-`BRL`), or breaking invoice tie-out semantics in `bridge/` and `mapping_spec.v1.json`
- **Stable cross-system contracts:** changing `manifest.json` (`schema_version: "2.0"`), canonical `schema_profile` IDs, `LIMITATIONS.md` codes/anchors, `datasets/<name>/` path invariants, or `transfer_receipt.json` schemas consumed by downstream Microsoft Fabric or `ico-bridge` pipelines
- **Multi-hyperscaler or unsettled design work:** changes spanning all three collectors (`scripts/{aws,azure,gcp}_collect.sh`) and `bridge/`, or design decisions that may need an ADR

**`intelligence: medium`.** The default. One module, an existing pattern to copy, a doc that describes the subsystem, and a failure that shows up in the test suite or contract checks.

**`intelligence: low`.** Mechanical and locally verifiable. A user-facing string, a doc table row, a single-file fix whose test already exists or writes itself.

## Reasoning

**`reasoning: high`.** The correct behaviour has to be derived rather than read off the ticket. Signals: several constraints interact; anything concurrent, ordered, retried, or idempotent; a bug whose reproduction nobody has pinned down; a fix that could plausibly land in three places where the wrong choice is expensive.

**`reasoning: medium`.** The goal is clear and the implementation still has real choices to make.

**`reasoning: low`.** The ticket states the change and there is one obvious place for it.

## Judging the pair

- **Judge the axes separately.** Deciding one first and letting it drag the other is how everything ends up `high` / `high`.
- **Round intelligence up to `high` when the failure is silent.** Paying for a bigger model is cheaper than finding out in prod. `ultra-high` is never reached by rounding: it needs its own justification against the definition above.
- **Round reasoning down when the brief is tight.** This is the payoff of triage: a well-specified ticket genuinely needs less deliberation than the raw issue did. Re-derive the pair after a grilling session, since grilling usually drops reasoning a level and leaves intelligence alone.
- **`high` / `high` on a fresh slice is a split signal**, and so is any `ultra-high`. In `/to-tickets`, try cutting the slice smaller before accepting the pair: the open design question often fits in its own ticket, leaving the rest at `high` or below.
- **Default to `medium` / `medium` when genuinely unsure**, and say so in the justification. Never leave the pair off an issue that is `ready-for-agent`. An unlabelled issue is unroutable, so whoever dispatches it will guess.
- **Justify in one line** on the issue, so a human can override without re-reading the thread.

## Dispatching

Each level names a model **family**, not a version, so a new release in that family moves dispatch along with no edit here. Where a harness resolves family aliases (such as Claude Code's `opus`), pass the alias; otherwise pick the newest release in that family. Edit this table only to move a level to a different family. Pin a full model id only when a version has to be held, such as during an eval comparison or while working around a regression, and unpin it after.

| Label                      | Tier     | Claude            | Gemini   |
| -------------------------- | -------- | ----------------- | -------- |
| `intelligence: ultra-high` | Frontier | Fable (`fable`)   | Carbon   |
| `intelligence: high`       | Flagship | Opus (`opus`)     | Neon     |
| `intelligence: medium`     | Balanced | Sonnet (`sonnet`) | Neon     |
| `intelligence: low`        | Light    | Haiku (`haiku`)   | Hydrogen |

The labels are deliberately abstract, so even a family swap or provider switch costs one doc edit instead of a relabel of the whole backlog.

| Label               | Effort   |
| ------------------- | -------- |
| `reasoning: high`   | `xhigh`  |
| `reasoning: medium` | `high`   |
| `reasoning: low`    | `medium` |

The effort names don't line up one-to-one with the label names on purpose. Effort's low end is tuned for chat and classification; `xhigh` is the setting most coding and agentic work wants, so the usable range for issue work starts around `medium`. `max` stays a manual escalation for a ticket that already failed at `xhigh`, not a label value.

For an AFK agent that is a Claude Code session, both knobs are flags:

```sh
claude --model opus --effort xhigh
```

## Lifecycle

The pair travels with `ready-for-agent`. Moving an issue off that state makes the pair stale, so drop it or re-derive it as part of the transition. An issue in `ready-for-human` carries no complexity pair; the reason a human has it is in the brief.
