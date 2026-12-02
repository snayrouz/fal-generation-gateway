"""Append-only JSONL store: one record per request or job.

Every record gets ``run_id``, ``ts`` (unix seconds, float), ``target`` and
``git_commit`` (when the working tree is a git checkout). Writes are opened in
append mode and flushed per record, so a crash loses at most the line being
written; readers skip a truncated trailing line instead of failing.
"""
from __future__ import annotations

import glob
import json
import os
import subprocess
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Iterable, Iterator

_GIT_COMMIT: str | None | bool = False  # False = not looked up yet


def git_commit(cwd: str | os.PathLike | None = None) -> str | None:
    """Short commit hash of the checkout, or None outside a git repo."""
    global _GIT_COMMIT
    if _GIT_COMMIT is not False and cwd is None:
        return _GIT_COMMIT  # type: ignore[return-value]
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=cwd, capture_output=True, text=True, timeout=5,
        )
        value = out.stdout.strip() if out.returncode == 0 else None
    except (OSError, subprocess.SubprocessError):
        value = None
    if cwd is None:
        _GIT_COMMIT = value
    return value


def new_run_id(prefix: str = "run") -> str:
    return f"{prefix}-{time.strftime('%Y%m%dT%H%M%S', time.gmtime())}-{uuid.uuid4().hex[:6]}"


class JsonlStore:
    """Append-only JSONL writer bound to one run."""

    def __init__(self, path: str | os.PathLike, run_id: str | None = None,
                 target: str | None = None) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id or new_run_id()
        self.target = target
        self._commit = git_commit()
        self._lock = threading.Lock()

    def append(self, record: dict[str, Any], target: str | None = None) -> dict[str, Any]:
        full = {
            "run_id": self.run_id,
            "ts": time.time(),
            "target": target if target is not None else self.target,
            "git_commit": self._commit,
            **record,
        }
        line = json.dumps(full, separators=(",", ":"), default=str)
        data = (line + "\n").encode("utf-8")
        with self._lock:
            with open(self.path, "ab+") as fh:
                # If a previous writer crashed mid-line, start on a fresh line so
                # this record is not glued onto the truncated one.
                fh.seek(0, os.SEEK_END)
                if fh.tell() > 0:
                    fh.seek(-1, os.SEEK_END)
                    if fh.read(1) != b"\n":
                        data = b"\n" + data
                fh.write(data)
                fh.flush()
        return full


def _expand(paths: str | os.PathLike | Iterable[str | os.PathLike]) -> list[Path]:
    if isinstance(paths, (str, os.PathLike)):
        paths = [paths]
    out: list[Path] = []
    for p in paths:
        s = str(p)
        if any(ch in s for ch in "*?["):
            out.extend(Path(m) for m in sorted(glob.glob(s)))
        else:
            out.append(Path(s))
    return out


def read_jsonl(paths: str | os.PathLike | Iterable[str | os.PathLike],
               strict: bool = False) -> Iterator[dict[str, Any]]:
    """Yield records from one or more JSONL files (globs allowed).

    A line that fails to parse is skipped (a crash mid-write leaves one), unless
    ``strict`` is set.
    """
    for path in _expand(paths):
        with open(path, encoding="utf-8") as fh:
            for lineno, line in enumerate(fh, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    if strict:
                        raise ValueError(f"{path}:{lineno}: invalid JSON")
