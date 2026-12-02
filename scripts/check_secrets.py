#!/usr/bin/env python3
"""Block commits and pushes that contain key-like strings.

Modes:
  check_secrets.py --staged     scan files staged for commit (pre-commit hook)
  check_secrets.py --tree       scan every tracked and untracked, non-ignored file
  check_secrets.py --history    scan every blob in the full git history

Detection: well-known token formats, generic ``key = "long value"``
assignments, and the literal values of the API-key environment variables, if
they are set in the environment running the scan. Matches are reported by
file, line and pattern name only; the matched text is never printed.

Exit code 1 when anything is found.
"""
from __future__ import annotations

import os
import re
import subprocess
import sys

ENV_VARS = ["FAL_KEY", "ANTHROPIC_API_KEY", "OPENAI_API_KEY", "GITHUB_TOKEN"]

PATTERNS = {
    "fal-key": r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}:[0-9a-f]{32}\b",
    "fal-key-sk": r"\bfal_sk_[0-9a-f]{16,}:[0-9a-f]{16,}",
    "anthropic": r"sk-ant-[A-Za-z0-9_\-]{20,}",
    "openai-style": r"\bsk-[A-Za-z0-9_\-]{20,}",
    "github": r"\b(?:ghp|gho|ghs|ghu|github_pat)_[A-Za-z0-9_]{20,}",
    "aws-access-key": r"\bAKIA[0-9A-Z]{16}\b",
    "private-key": r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----",
    "bearer-literal": r"(?i)authorization['\"]?\s*[:=]\s*['\"](?:bearer|api-key|key)\s+[A-Za-z0-9_\-\.]{20,}['\"]",
    "assigned-secret": r"(?i)\b(?:api[_-]?key|secret|token|password)\b['\"]?\s*[:=]\s*['\"][A-Za-z0-9_\-\.\/+]{24,}['\"]",
}
COMPILED = {k: re.compile(v) for k, v in PATTERNS.items()}
ALLOW_MARK = "secret-scan: allow"  # for test fixtures that must contain a fake key
SKIP_SUFFIXES = (".png", ".jpg", ".jpeg", ".gif", ".webp", ".mp4", ".sqlite", ".db", ".ico")


def env_values() -> dict[str, str]:
    """Values of this repo's key variables, plus any names listed in
    SECRET_SCAN_EXTRA_ENV (comma-separated) for keys used elsewhere."""
    extra = [n.strip() for n in os.environ.get("SECRET_SCAN_EXTRA_ENV", "").split(",") if n.strip()]
    return {k: v for k in [*ENV_VARS, *extra] if (v := os.environ.get(k, "")) and len(v) >= 8}


def scan_text(name: str, text: str, values: dict[str, str]) -> list[str]:
    hits = []
    for lineno, line in enumerate(text.splitlines(), 1):
        if ALLOW_MARK in line:
            continue
        for label, rx in COMPILED.items():
            if rx.search(line):
                hits.append(f"{name}:{lineno}: matches {label}")
        for var, val in values.items():
            if val in line:
                hits.append(f"{name}:{lineno}: contains the value of ${var}")
    return hits


def git(*args: str) -> bytes:
    return subprocess.run(["git", *args], capture_output=True, check=True).stdout


def staged_files() -> list[tuple[str, str]]:
    names = git("diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z").split(b"\0")
    out = []
    for n in filter(None, names):
        name = n.decode()
        if name.endswith(SKIP_SUFFIXES):
            continue
        out.append((name, git("show", f":{name}").decode("utf-8", "replace")))
    return out


def tree_files() -> list[tuple[str, str]]:
    names = git("ls-files", "-z", "--cached", "--others", "--exclude-standard").split(b"\0")
    out = []
    for n in filter(None, names):
        name = n.decode()
        if name.endswith(SKIP_SUFFIXES) or not os.path.isfile(name):
            continue
        with open(name, encoding="utf-8", errors="replace") as fh:
            out.append((name, fh.read()))
    return out


def history_blobs() -> list[tuple[str, str]]:
    out, seen = [], set()
    for line in git("rev-list", "--objects", "--all").decode().splitlines():
        sha, _, path = line.partition(" ")
        if not path or sha in seen or path.endswith(SKIP_SUFFIXES):
            continue
        if git("cat-file", "-t", sha).strip() != b"blob":
            continue
        seen.add(sha)
        out.append((f"{path}@{sha[:8]}", git("cat-file", "-p", sha).decode("utf-8", "replace")))
    for msg_line in git("log", "--all", "--format=%H %B").decode("utf-8", "replace").split("\n"):
        out.append(("commit-message", msg_line))
    return out


def main(argv: list[str]) -> int:
    mode = argv[1] if len(argv) > 1 else "--staged"
    files = {"--staged": staged_files, "--tree": tree_files, "--history": history_blobs}[mode]()
    values = env_values()
    hits = [h for name, text in files for h in scan_text(name, text, values)]
    for h in hits:
        print(h, file=sys.stderr)
    print(f"secret scan ({mode}): {len(files)} items, {len(hits)} findings", file=sys.stderr)
    return 1 if hits else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
