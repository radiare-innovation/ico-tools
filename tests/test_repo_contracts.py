# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Static repository contract tests enforced on every PR in CI."""

import ast
import re
import unittest
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from tests.harness import (
    SCHEMA_PROFILES,
    extract_embedded_python,
    lint_repo_privacy,
    validate_limitations_doc,
)
from tests.harness.loader import BEGIN_EMBEDDED_PYTHON, END_EMBEDDED_PYTHON

REPO_ROOT = Path(__file__).resolve().parent.parent

# Regexes matching mutating IAM or storage-provisioning commands that collectors
# must NEVER execute (BYO staging + least-privilege read-only contract).
# Such strings may appear only in printed guidance text for a Customer admin.
_BANNED_CMD_REGEXES: Tuple[Tuple[str, re.Pattern], ...] = (
    ("az role assignment create", re.compile(r"\baz\s+role\s+assignment\s+create\b")),
    ("add-iam-policy-binding", re.compile(r"\badd-iam-policy-binding\b")),
    ("set-iam-policy", re.compile(r"\bset-iam-policy\b")),
    ("gsutil mb", re.compile(r"\bgsutil\s+mb\b")),
    ("gcloud storage buckets create", re.compile(r"\bgcloud\s+storage\s+buckets\s+create\b")),
    ("aws s3 mb", re.compile(r"\baws\s+s3\s+mb\b")),
    ("aws s3api create-bucket", re.compile(r"\baws\s+s3api\s+create-bucket\b")),
    ("aws iam put-/attach-/create-", re.compile(r"\baws\s+iam\s+(?:put|attach|create)-[a-z0-9-]+\b")),
    ("az storage account create", re.compile(r"\baz\s+storage\s+account\s+create\b")),
)

# Binary-less subcommand sequences caught when embedded Python constructs argv
# lists/tuples for CLI wrappers (e.g., ctx.az_json(["role", "assignment", "create"])
# or self.run_aws_with_backoff(["s3api", "create-bucket", ...])).
_BANNED_TOKEN_SEQUENCES: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("az role assignment create", ("role", "assignment", "create")),
    ("az storage account create", ("storage", "account", "create")),
    ("gcloud storage buckets create", ("storage", "buckets", "create")),
    ("gsutil mb", ("gsutil", "mb")),
    ("aws s3 mb", ("s3", "mb")),
    ("aws s3api create-bucket", ("s3api", "create-bucket")),
    ("add-iam-policy-binding", ("add-iam-policy-binding",)),
    ("set-iam-policy", ("set-iam-policy",)),
)

_BANNED_AWS_IAM_VERB_RE = re.compile(r"^(?:put|attach|create)-[a-z0-9-]+$")

# Function / method names treated as command-execution sinks in Python AST.
_EXEC_CALL_NAMES = frozenset(
    {
        "run_cmd",
        "system",
        "popen",
        "run",
        "Popen",
        "call",
        "check_call",
        "check_output",
        "az_json",
        "az_raw",
        "az_cmd",
        "run_aws",
        "run_aws_with_backoff",
        "run_gcloud",
        "run_gsutil",
        "run_bq",
        "split",  # shlex.split
    }
)
_EXEC_CALL_PREFIXES = ("exec", "spawn", "run_aws", "run_gcloud", "run_gsutil", "run_bq", "az_")
_SHELL_PRINT_RE = re.compile(r"^\s*(?:echo|printf)\b")
_HEREDOC_PRINT_RE = re.compile(r"^\s*cat\b.*<<-?\s*['\"]?([A-Za-z_][A-Za-z0-9_]*)['\"]?")


def _const_str(node: ast.AST) -> Optional[str]:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _flatten_str_expr(node: ast.AST, env: Dict[str, str]) -> str:
    """Best-effort static string extraction for expressions passed to exec sinks."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name):
        return env.get(node.id, "")
    if isinstance(node, ast.JoinedStr):
        return "".join(_flatten_str_expr(v, env) for v in node.values)
    if isinstance(node, ast.FormattedValue):
        return _flatten_str_expr(node.value, env) or "<var>"
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _flatten_str_expr(node.left, env) + " " + _flatten_str_expr(node.right, env)
    if isinstance(node, (ast.List, ast.Tuple)):
        return " ".join(_flatten_str_expr(e, env) for e in node.elts)
    return ""


def _extract_cli_tokens(node: ast.AST) -> List[str]:
    """Extract single-token string elements from a list/tuple (or + concatenation).

    Printed guidance blocks (e.g., ``handoff_lines = ["  gcloud storage buckets ..."]``)
    store full multi-word lines in each list element, whereas executed CLI argument
    vectors pass one CLI token per element (``["role", "assignment", "create", ...]``).
    Ignoring elements containing whitespace cleanly separates argv vectors from prose.
    """
    if isinstance(node, (ast.List, ast.Tuple)):
        tokens: List[str] = []
        for elt in node.elts:
            val = _const_str(elt)
            if val is not None and val and not any(ch.isspace() for ch in val):
                tokens.append(val)
            else:
                # Break contiguity across dynamic/prose elements
                tokens.append("\x00")
        return tokens
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _extract_cli_tokens(node.left) + _extract_cli_tokens(node.right)
    return []


def _check_token_sequence(tokens: Sequence[str]) -> List[str]:
    hits: List[str] = []
    n = len(tokens)
    for label, seq in _BANNED_TOKEN_SEQUENCES:
        k = len(seq)
        for i in range(0, n - k + 1):
            if tuple(tokens[i : i + k]) == seq:
                hits.append(label)
                break
    for i in range(0, n - 1):
        if tokens[i] == "iam" and _BANNED_AWS_IAM_VERB_RE.match(tokens[i + 1]):
            hits.append(f"aws iam {tokens[i + 1]}")
            break
    return hits


def _is_exec_call(node: ast.Call) -> bool:
    func = node.func
    if isinstance(func, ast.Name):
        name = func.id
    elif isinstance(func, ast.Attribute):
        name = func.attr
        # Only treat .split() as command parsing when called on shlex
        if name == "split":
            return isinstance(func.value, ast.Name) and func.value.id == "shlex"
    else:
        return False
    if name in _EXEC_CALL_NAMES:
        return True
    return any(name.startswith(prefix) for prefix in _EXEC_CALL_PREFIXES)


def _scan_python_for_banned_mutations(source: str, source_label: str) -> List[str]:
    """Scan Python source via AST to catch executed IAM/storage mutations.

    Distinguishes executed commands from Customer-admin guidance text in two ways:
    1. Any list/tuple of single-word CLI tokens (e.g. ``["role", "assignment", "create"]``)
       is matched against banned subcommand token sequences, catching CLI wrappers
       that prepend ``az``/``aws``/``gcloud`` while ignoring multi-word guidance lines.
    2. Any call to a command-execution sink (``run_cmd``, ``subprocess.*``, ``os.system``,
       ``shlex.split``, ``az_*``, ``run_aws*``, ``run_gcloud*``, etc.) has its arguments
       (including local string/list bindings in the enclosing scope) matched against
       banned command regexes.
    Strings only passed to ``log()``/``print()`` or returned as guidance text are allowed.
    """
    tree = ast.parse(source, filename=source_label)
    findings: List[str] = []

    # Track simple local string/list variable bindings per scope for sink resolution.
    def _walk_scope(stmts: Sequence[ast.stmt], outer_env: Dict[str, str]) -> None:
        env = dict(outer_env)
        for stmt in stmts:
            if isinstance(stmt, ast.Assign):
                val_text = _flatten_str_expr(stmt.value, env)
                for target in stmt.targets:
                    if isinstance(target, ast.Name) and val_text:
                        env[target.id] = val_text
            elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
                val_text = _flatten_str_expr(stmt.value, env)
                if val_text:
                    env[stmt.target.id] = val_text

            # Check subexpressions in this statement (skipping nested function/class bodies
            # which are walked in their own scopes below).
            for node in _iter_non_nested_nodes(stmt):
                if isinstance(node, (ast.List, ast.Tuple, ast.BinOp)):
                    tokens = _extract_cli_tokens(node)
                    for hit in _check_token_sequence(tokens):
                        findings.append(
                            f"{source_label}:{getattr(node, 'lineno', 0)}: "
                            f"banned CLI token sequence ({hit})"
                        )
                elif isinstance(node, ast.Call) and _is_exec_call(node):
                    combined = " ".join(
                        _flatten_str_expr(arg, env) for arg in list(node.args) + [kw.value for kw in node.keywords]
                    )
                    for label, pattern in _BANNED_CMD_REGEXES:
                        if pattern.search(combined):
                            findings.append(
                                f"{source_label}:{getattr(node, 'lineno', 0)}: "
                                f"banned command passed to execution call ({label})"
                            )

            # Recurse into child statement blocks.
            for child_block in _child_stmt_blocks(stmt):
                _walk_scope(child_block, env)

    _walk_scope(tree.body, {})
    return sorted(set(findings))


def _iter_non_nested_nodes(stmt: ast.AST) -> List[ast.AST]:
    result: List[ast.AST] = []
    stack: List[ast.AST] = [stmt]
    while stack:
        cur = stack.pop()
        result.append(cur)
        for child in ast.iter_child_nodes(cur):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                continue
            if isinstance(child, ast.stmt) and child is not stmt:
                continue
            stack.append(child)
    return result


def _child_stmt_blocks(stmt: ast.AST) -> List[List[ast.stmt]]:
    blocks: List[List[ast.stmt]] = []
    for attr in ("body", "orelse", "finalbody"):
        val = getattr(stmt, attr, None)
        if isinstance(val, list) and val and isinstance(val[0], ast.stmt):
            blocks.append(val)
    if isinstance(stmt, ast.Try):
        for handler in stmt.handlers:
            if handler.body:
                blocks.append(handler.body)
    return blocks


def _scan_shell_for_banned_mutations(lines: Sequence[str], source_label: str) -> List[str]:
    """Scan non-Python shell lines for executed IAM/storage mutations.

    Skips comments, ``echo``/``printf`` guidance lines, and ``cat <<EOF`` text heredocs.
    """
    findings: List[str] = []
    in_embedded_python = False
    skip_heredoc_delim: Optional[str] = None

    for lineno, raw_line in enumerate(lines, start=1):
        stripped = raw_line.strip()
        if stripped == BEGIN_EMBEDDED_PYTHON:
            in_embedded_python = True
            continue
        if stripped == END_EMBEDDED_PYTHON:
            in_embedded_python = False
            continue
        if in_embedded_python:
            continue

        if skip_heredoc_delim is not None:
            if stripped == skip_heredoc_delim:
                skip_heredoc_delim = None
            continue

        if not stripped or stripped.startswith("#"):
            continue
        heredoc_match = _HEREDOC_PRINT_RE.match(raw_line)
        if heredoc_match:
            skip_heredoc_delim = heredoc_match.group(1)
            continue
        if _SHELL_PRINT_RE.match(raw_line):
            continue

        # Strip trailing shell comments outside single/double quotes (simple heuristic).
        code_part = raw_line.split(" #", 1)[0]
        for label, pattern in _BANNED_CMD_REGEXES:
            if pattern.search(code_part):
                findings.append(f"{source_label}:{lineno}: banned shell command ({label})")

    return findings


def scan_script_for_banned_mutations(script_path: Path) -> List[str]:
    """Return findings if script_path executes any banned IAM or storage-provisioning command."""
    text = script_path.read_text(encoding="utf-8")
    rel = script_path.as_posix()
    findings: List[str] = []

    if script_path.suffix == ".py":
        findings.extend(_scan_python_for_banned_mutations(text, rel))
        return findings

    lines = text.splitlines()
    findings.extend(_scan_shell_for_banned_mutations(lines, rel))
    if BEGIN_EMBEDDED_PYTHON in text and END_EMBEDDED_PYTHON in text:
        py_src = extract_embedded_python(script_path)
        findings.extend(_scan_python_for_banned_mutations(py_src, f"{rel}[embedded-python]"))
    return findings


class RepoContractsTest(unittest.TestCase):
    def test_limitations_doc_matches_canonical_registry(self) -> None:
        limitations_path = REPO_ROOT / "LIMITATIONS.md"
        self.assertTrue(limitations_path.is_file(), "LIMITATIONS.md must exist at repository root")
        errors = validate_limitations_doc(limitations_path)
        self.assertEqual(errors, [], "LIMITATIONS.md contract violations:\n- " + "\n- ".join(errors))

    def test_repo_passes_privacy_lint(self) -> None:
        findings = lint_repo_privacy(REPO_ROOT)
        self.assertEqual(findings, [], "Privacy lint findings:\n- " + "\n- ".join(findings))

    def test_manifest_schema_doc_covers_all_20_schema_profiles(self) -> None:
        path = REPO_ROOT / "MANIFEST_SCHEMA.md"
        self.assertTrue(path.is_file(), "MANIFEST_SCHEMA.md must exist at repository root")
        text = path.read_text(encoding="utf-8")
        self.assertIn("SPDX-License-Identifier: Apache-2.0", text)
        self.assertIn('"2.0"', text)
        missing = sorted(p for p in SCHEMA_PROFILES if p not in text)
        self.assertEqual(missing, [], f"MANIFEST_SCHEMA.md missing schema_profile IDs: {missing}")

    def test_testing_doc_covers_tier1_tier2_and_extension_contract(self) -> None:
        path = REPO_ROOT / "TESTING.md"
        self.assertTrue(path.is_file(), "TESTING.md must exist at repository root")
        text = path.read_text(encoding="utf-8")
        self.assertIn("SPDX-License-Identifier: Apache-2.0", text)
        for required in ("Tier 1", "Tier 2", "FakeRuntime", "load_embedded_python", "bridge/"):
            self.assertIn(required, text, f"TESTING.md must document {required!r}")

    def test_readme_documents_v1_fallback_tag_and_v2_storage_first(self) -> None:
        text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn("v1.0.0", text)
        for required in (
            "docs/aws.md",
            "docs/azure.md",
            "docs/gcp.md",
            "LIMITATIONS.md",
            "MANIFEST_SCHEMA.md",
            "TRANSFER.md",
            "TESTING.md",
            "bridge/README.md",
        ):
            self.assertIn(required, text, f"README.md must link to {required!r}")

    def test_markdown_internal_links_and_anchors_resolve(self) -> None:
        docs = [
            REPO_ROOT / "README.md",
            REPO_ROOT / "docs" / "aws.md",
            REPO_ROOT / "docs" / "azure.md",
            REPO_ROOT / "docs" / "gcp.md",
            REPO_ROOT / "TRANSFER.md",
            REPO_ROOT / "bridge" / "README.md",
            REPO_ROOT / "TESTING.md",
            REPO_ROOT / "SECURITY.md",
            REPO_ROOT / "MANIFEST_SCHEMA.md",
        ]
        heading_re = re.compile(r"^#{1,6}\s+(.+?)\s*$")
        link_re = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+)\)")

        def _github_anchor(heading_text: str) -> str:
            cleaned = re.sub(r"`([^`]*)`", r"\1", heading_text)
            cleaned = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", cleaned)
            cleaned = cleaned.strip().lower()
            cleaned = re.sub(r"[^\w\s-]", "", cleaned)
            return re.sub(r"\s+", "-", cleaned)

        def _anchors_for(md_path: Path) -> set:
            anchors: set = set()
            seen: Dict[str, int] = {}
            in_fence = False
            for line in md_path.read_text(encoding="utf-8").splitlines():
                if line.strip().startswith("```"):
                    in_fence = not in_fence
                    continue
                if in_fence:
                    continue
                m = heading_re.match(line)
                if not m:
                    continue
                base = _github_anchor(m.group(1))
                count = seen.get(base, 0)
                seen[base] = count + 1
                anchors.add(base if count == 0 else f"{base}-{count}")
            return anchors

        anchor_cache: Dict[Path, set] = {}
        broken: List[str] = []
        for doc in docs:
            self.assertTrue(doc.is_file(), f"Expected documentation file: {doc}")
            in_fence = False
            for lineno, line in enumerate(doc.read_text(encoding="utf-8").splitlines(), start=1):
                if line.strip().startswith("```"):
                    in_fence = not in_fence
                    continue
                if in_fence:
                    continue
                for match in link_re.finditer(line):
                    raw_target = match.group(1).strip()
                    if (
                        not raw_target
                        or raw_target.startswith(("http://", "https://", "mailto:"))
                        or raw_target.startswith("../../releases/")
                    ):
                        continue
                    rel_part, _, frag = raw_target.partition("#")
                    target_path = (doc.parent / rel_part).resolve() if rel_part else doc.resolve()
                    if not target_path.exists():
                        broken.append(f"{doc.relative_to(REPO_ROOT)}:{lineno}: missing target {raw_target!r}")
                        continue
                    if frag and target_path.is_file() and target_path.suffix == ".md":
                        if target_path not in anchor_cache:
                            anchor_cache[target_path] = _anchors_for(target_path)
                        if frag not in anchor_cache[target_path]:
                            broken.append(
                                f"{doc.relative_to(REPO_ROOT)}:{lineno}: missing anchor #{frag} in "
                                f"{target_path.relative_to(REPO_ROOT)}"
                            )
        self.assertEqual(broken, [], "Broken internal documentation links:\n- " + "\n- ".join(broken))

    def test_transfer_doc_and_navigation_cross_links(self) -> None:
        transfer_path = REPO_ROOT / "TRANSFER.md"
        self.assertTrue(transfer_path.is_file(), "TRANSFER.md must exist at repository root")
        transfer_text = transfer_path.read_text(encoding="utf-8")
        self.assertIn("SPDX-License-Identifier: Apache-2.0", transfer_text)
        for required in (
            "scripts/ico_push.sh",
            "ico-bridge pull",
            "transfer_receipt.json",
            '"1.0"',
            "ADLS Gen2",
            "OneLake",
            "source_cleanup_not_performed",
            "--gcs-sign-sa",
            "--require-server-side",
            "--allow-partial",
            "--allow-channel-partner",
            "ICO_TARGET_SAS_URL",
        ):
            self.assertIn(required, transfer_text, f"TRANSFER.md must document {required!r}")

        for rel_path in ("bridge/README.md", "SECURITY.md", "AGENTS.md", "TESTING.md"):
            doc_text = (REPO_ROOT / rel_path).read_text(encoding="utf-8")
            self.assertIn("TRANSFER.md", doc_text, f"{rel_path} must link to TRANSFER.md")

        bridge_readme = (REPO_ROOT / "bridge" / "README.md").read_text(encoding="utf-8")
        self.assertIn("ico-bridge pull", bridge_readme)

        testing_text = (REPO_ROOT / "TESTING.md").read_text(encoding="utf-8")
        self.assertIn("OneLake", testing_text)
        self.assertIn("ico-bridge pull", testing_text)

    def test_scripts_never_execute_mutating_iam_or_storage_provisioning(self) -> None:
        scripts_dir = REPO_ROOT / "scripts"
        script_files = sorted(p for p in scripts_dir.rglob("*") if p.is_file())
        self.assertTrue(script_files, "Expected at least one script under scripts/")
        findings: List[str] = []
        for script_path in script_files:
            findings.extend(scan_script_for_banned_mutations(script_path))
        self.assertEqual(
            findings,
            [],
            "Mutating IAM / storage-provisioning execution detected in scripts/:\n- "
            + "\n- ".join(findings),
        )


class BannedMutationsScannerTest(unittest.TestCase):
    def test_allows_printed_admin_guidance_text(self) -> None:
        py_guidance = (
            "def show_help(ctx):\n"
            "    ctx.log('az role assignment create --role Contributor')\n"
            "    print('gcloud storage buckets create gs://example-bucket')\n"
            "    print('gcloud projects add-iam-policy-binding p --member=u')\n"
            "    print('aws s3api create-bucket --bucket example-bucket')\n"
            "    lines = [\n"
            "        'az storage account create --name sa',\n"
            "        'aws iam attach-role-policy --role-name r --policy-arn arn',\n"
            "        'gsutil mb gs://example-bucket',\n"
            "    ]\n"
            "    return '\\n'.join(lines)\n"
        )
        self.assertEqual(_scan_python_for_banned_mutations(py_guidance, "guidance.py"), [])

        shell_guidance = [
            "#!/usr/bin/env bash",
            "# az role assignment create --role Reader",
            "echo 'Run: aws s3 mb s3://example-bucket'",
            "cat <<'EOF'",
            "gcloud storage buckets create gs://example-bucket",
            "EOF",
        ]
        self.assertEqual(_scan_shell_for_banned_mutations(shell_guidance, "guidance.sh"), [])

    def test_catches_all_banned_mutating_commands_when_executed(self) -> None:
        python_cases = [
            'ctx.az_json(["role", "assignment", "create", "--role", "Reader"])',
            'rt.run_cmd(["az", "storage", "account", "create", "--name", "sa"])',
            'rt.run_cmd(["gcloud", "projects", "add-iam-policy-binding", "p"])',
            'rt.run_cmd(["gcloud", "projects", "set-iam-policy", "p", "policy.json"])',
            'rt.run_cmd(["gsutil", "mb", "gs://example-bucket"])',
            'rt.run_cmd(["gcloud", "storage", "buckets", "create", "gs://example-bucket"])',
            'rt.run_cmd(["aws", "s3", "mb", "s3://example-bucket"])',
            'self.run_aws_with_backoff(["s3api", "create-bucket", "--bucket", "b"])',
            'rt.run_cmd(["aws", "iam", "put-role-policy", "--role-name", "r"])',
            'rt.run_cmd(["aws", "iam", "attach-user-policy", "--user-name", "u"])',
            'rt.run_cmd(["aws", "iam", "create-policy", "--policy-name", "p"])',
            'cmd = "aws s3 mb s3://example-bucket"\nsubprocess.run(cmd, shell=True)',
            'subprocess.run(["bash", "-c", "az role assignment create --role Reader"])',
        ]
        for snippet in python_cases:
            with self.subTest(python_snippet=snippet):
                findings = _scan_python_for_banned_mutations(snippet, "bad.py")
                self.assertTrue(findings, f"Expected scanner to catch: {snippet}")

        shell_cases = [
            "az role assignment create --role Reader",
            "gcloud projects add-iam-policy-binding p --member=u --role=r",
            "gcloud projects set-iam-policy p policy.json",
            "gsutil mb gs://example-bucket",
            "gcloud storage buckets create gs://example-bucket",
            "aws s3 mb s3://example-bucket",
            "aws s3api create-bucket --bucket example-bucket",
            "aws iam put-role-policy --role-name r --policy-name p",
            "aws iam attach-role-policy --role-name r --policy-arn a",
            "aws iam create-access-key --user-name u",
            "az storage account create --name sa --resource-group rg",
        ]
        for line in shell_cases:
            with self.subTest(shell_line=line):
                findings = _scan_shell_for_banned_mutations(["#!/usr/bin/env bash", line], "bad.sh")
                self.assertTrue(findings, f"Expected scanner to catch shell line: {line}")


if __name__ == "__main__":
    unittest.main()
