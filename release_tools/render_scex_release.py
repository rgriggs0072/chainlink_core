"""Offline-only deterministic renderer for the phased SCEX RC2 release."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
from typing import Any


IDENTIFIER = re.compile(r"[A-Z_][A-Z0-9_$]*\Z")
TENANT_ID = re.compile(r"[0-9]{1,18}\Z")
SHA256 = re.compile(r"[0-9A-F]{64}\Z")
PLACEHOLDER = re.compile(r"\{\{([A-Z0-9_]+)\}\}")


class ReleaseRenderError(ValueError):
    """Raised when target evidence cannot safely render installation phases."""


def _identifier(value: Any, label: str) -> str:
    candidate = str(value or "").strip().upper()
    if not IDENTIFIER.fullmatch(candidate):
        raise ReleaseRenderError(f"Invalid {label} identifier.")
    return candidate


def _sha(value: Any, label: str) -> str:
    candidate = str(value or "").strip().upper()
    if not SHA256.fullmatch(candidate):
        raise ReleaseRenderError(f"Invalid {label} SHA-256.")
    return candidate


def _evidence(value: Any, label: str) -> str:
    candidate = str(value or "").strip()
    if not candidate or not re.fullmatch(r"[A-Za-z0-9._:-]{3,128}", candidate):
        raise ReleaseRenderError(f"Invalid {label} evidence identifier.")
    return candidate


@dataclass(frozen=True)
class ReleaseTarget:
    values: dict[str, str]

    @classmethod
    def from_mapping(cls, raw: dict[str, Any]) -> "ReleaseTarget":
        tenant = str(raw.get("tenant_id", "")).strip()
        if not TENANT_ID.fullmatch(tenant):
            raise ReleaseRenderError("Tenant ID must be a numeric configured identifier.")
        organization = _identifier(raw.get("organization"), "organization")
        account = _identifier(raw.get("account_name"), "account")
        qualified = str(raw.get("qualified_account", "")).strip().upper()
        if qualified != f"{organization}-{account}":
            raise ReleaseRenderError("Qualified account does not match organization/account.")
        if raw.get("exclusive_materialization") is not True:
            raise ReleaseRenderError("Approved exclusive materialization evidence is required.")
        installation_version = _evidence(raw.get("installation_version"), "installation version")
        values = {
            "ORGANIZATION": organization,
            "ACCOUNT_NAME": account,
            "QUALIFIED_ACCOUNT": qualified,
            "DATABASE": _identifier(raw.get("database"), "database"),
            "SCHEMA": _identifier(raw.get("schema"), "schema"),
            "TENANT_ID": tenant,
            "SERVICE_USER": _identifier(raw.get("service_user"), "service user"),
            "RUNTIME_ROLE": _identifier(raw.get("runtime_role"), "runtime role"),
            "SUPPORT_ROLE": _identifier(raw.get("support_role"), "support role"),
            "WAREHOUSE": _identifier(raw.get("warehouse"), "warehouse"),
            "INSTALLER_USER": _identifier(raw.get("installer_user"), "installer user"),
            "INSTALLER_ROLE": _identifier(raw.get("installer_role"), "installer role"),
            "AUDIT_OWNER_ROLE": _identifier(raw.get("audit_owner_role") or f"SCEX_AUDIT_OWNER_{tenant}", "audit owner role"),
            "MUTATION_OWNER_ROLE": _identifier(raw.get("mutation_owner_role") or f"SCEX_MUTATION_OWNER_{tenant}", "mutation owner role"),
            "INSTALLATION_VERSION": installation_version,
            "CONTRACT_SHA256": _sha(raw.get("compatibility_contract_sha256"), "compatibility contract"),
            "EXISTING_PROCESS_GAP_REPORT_SHA256": _sha(raw.get("existing_process_gap_report_sha256"), "existing Gap procedure"),
            "EXISTING_GAP_VIEW_SHA256": _sha(raw.get("existing_gap_view_sha256"), "existing Gap view"),
            "TRUSTED_INVENTORY_SHA256": _sha(raw.get("trusted_inventory_sha256"), "trusted inventory"),
            "ISOLATION_EVIDENCE_ID": _evidence(raw.get("isolation_evidence_id"), "isolation"),
            "APPLICATION_RECOVERY_ID": _evidence(raw.get("application_recovery_id"), "application recovery"),
            "DATABASE_RECOVERY_ID": _evidence(raw.get("database_recovery_id"), "database recovery"),
        }
        return cls(values)


def render_text(template: str, target: ReleaseTarget) -> str:
    found = set(PLACEHOLDER.findall(template))
    unknown = found - set(target.values)
    if unknown:
        raise ReleaseRenderError(f"Unknown template placeholders: {sorted(unknown)}")
    rendered = template
    for name in sorted(found):
        rendered = rendered.replace("{{" + name + "}}", target.values[name])
    if PLACEHOLDER.search(rendered):
        raise ReleaseRenderError("Unresolved template placeholder remains.")
    return rendered.replace("\r\n", "\n")


def render_directory(template_dir: Path, target_path: Path, output_dir: Path) -> dict[str, Any]:
    """Render every reviewed phase; never connect to Snowflake or execute SQL."""
    target = ReleaseTarget.from_mapping(json.loads(target_path.read_text(encoding="utf-8")))
    templates = sorted(template_dir.glob("*"), key=lambda path: path.name)
    if not templates:
        raise ReleaseRenderError("No release phases found.")
    output_dir.mkdir(parents=True, exist_ok=True)
    files: list[dict[str, Any]] = []
    used: set[str] = set()
    for template_path in templates:
        if template_path.suffix not in {".tmpl", ".md"}:
            continue
        text = template_path.read_text(encoding="utf-8")
        used.update(PLACEHOLDER.findall(text))
        rendered = render_text(text, target)
        output_name = template_path.name.removesuffix(".tmpl")
        output_path = output_dir / output_name
        output_path.write_text(rendered, encoding="utf-8", newline="\n")
        payload = output_path.read_bytes()
        files.append({
            "path": output_name,
            "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest().upper(),
        })
    unused = sorted(set(target.values) - used - {"QUALIFIED_ACCOUNT"})
    if unused:
        raise ReleaseRenderError(f"Target fields are not bound by release phases: {unused}")
    manifest = {
        "contract": "scex-rc2-phased-render-v1",
        "installation_version": target.values["INSTALLATION_VERSION"],
        "tenant_id": target.values["TENANT_ID"],
        "files": files,
    }
    manifest_path = output_dir / "render_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n")
    return manifest
