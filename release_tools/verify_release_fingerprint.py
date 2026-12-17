"""Bounded independent verifier for the SCEX RC2 canonical fingerprint manifest."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path, PurePosixPath
from typing import Any


class FingerprintError(ValueError):
    pass


def _normalized_path(value: str) -> str:
    path = str(PurePosixPath(str(value).replace("\\", "/")))
    if path.startswith("/") or path in {"", "."} or ".." in PurePosixPath(path).parts:
        raise FingerprintError("Invalid manifest path.")
    return path


def canonical_lines(entries: list[dict[str, Any]]) -> bytes:
    """UTF-8, ordinal case-sensitive path sort, LF, including final LF."""
    normalized: list[tuple[str, str, int]] = []
    seen: set[str] = set()
    for entry in entries:
        path = _normalized_path(entry["path"])
        if path in seen:
            raise FingerprintError(f"Duplicate normalized path: {path}")
        seen.add(path)
        digest = str(entry["sha256"]).upper()
        if len(digest) != 64 or any(char not in "0123456789ABCDEF" for char in digest):
            raise FingerprintError(f"Invalid SHA-256 for {path}")
        size = int(entry["bytes"])
        if size < 0:
            raise FingerprintError(f"Invalid size for {path}")
        normalized.append((path, digest, size))
    normalized.sort(key=lambda item: item[0].encode("utf-8"))
    return "".join(f"{path}|{digest}|{size}\n" for path, digest, size in normalized).encode("utf-8")


def inventory(root: Path, excluded: set[str]) -> list[dict[str, Any]]:
    entries = []
    for path in sorted((item for item in root.rglob("*") if item.is_file()), key=lambda item: item.relative_to(root).as_posix().encode("utf-8")):
        relative = path.relative_to(root).as_posix()
        if relative in excluded:
            continue
        payload = path.read_bytes()
        entries.append({"path": relative, "bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest().upper()})
    return entries


def verify(root: Path, manifest_path: Path) -> dict[str, Any]:
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    excluded = set(manifest["excluded_files"])
    actual = inventory(root, excluded)
    expected = manifest["files"]
    if actual != expected:
        raise FingerprintError("File inventory, content hash, size, missing file, or unexpected file mismatch.")
    aggregate = hashlib.sha256(canonical_lines(actual)).hexdigest().upper()
    if aggregate != str(manifest["aggregate_sha256"]).upper():
        raise FingerprintError("Aggregate fingerprint mismatch.")
    return {"file_count": len(actual), "aggregate_sha256": aggregate}
