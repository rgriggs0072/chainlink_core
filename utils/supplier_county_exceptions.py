"""Tenant-scoped Supplier County exclusion services and release verification."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
import json
import logging
import os
import re
from typing import Any

import streamlit as st

from sf_connector.service_connector import connect_to_tenant_snowflake
from utils.auth_utils import is_admin_user


class ExceptionValidationError(ValueError):
    """Raised when a governed SCEX operation fails closed."""


_IDENTIFIER = re.compile(r"[A-Z_][A-Z0-9_$]*\Z")
_SHA256 = re.compile(r"[0-9A-F]{64}\Z")
_LIVE_CONTEXT_SQL = (
    "SELECT CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT_NAME(), CURRENT_USER(), "
    "CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_DATABASE(), CURRENT_SCHEMA(), "
    "CURRENT_SECONDARY_ROLES()"
)
_SECONDARY_ROLE_CONTEXT_SQL = "SELECT CURRENT_SECONDARY_ROLES()"
_CREATE_SIGNATURE = (
    "SCEX_CREATE_EXCEPTION(VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, "
    "VARCHAR, DATE, DATE, VARCHAR, VARCHAR)"
)
_DEACTIVATE_SIGNATURE = "SCEX_DEACTIVATE_EXCEPTION(VARCHAR, VARCHAR, VARCHAR, VARCHAR)"
_GAP_SIGNATURE = "PROCESS_GAP_REPORT()"
_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class FeatureResolution:
    """A non-throwing presentation result for every feature state."""

    status: str
    message: str
    target: dict[str, Any] | None = None

    @property
    def enabled(self) -> bool:
        return self.status == "enabled_compatible"


def _upper(value: Any) -> str:
    return str(value or "").strip().upper()


def _identifier(value: Any, label: str) -> str:
    candidate = _upper(value)
    if not _IDENTIFIER.fullmatch(candidate):
        raise ExceptionValidationError(f"Invalid {label} identifier.")
    return candidate


def _sha256(value: Any, label: str) -> str:
    candidate = _upper(value)
    if not _SHA256.fullmatch(candidate):
        raise ExceptionValidationError(f"Invalid {label} SHA-256.")
    return candidate


def normalize_account(value: Any) -> str:
    return _upper(value).replace("_", "-")


def resolve_application_environment(
    environment_name: str | None = None,
    secrets: Mapping[str, Any] | None = None,
) -> str:
    """Resolve one authoritative environment and reject conflicting sources.

    Hosted Streamlit deployments provide APP_ENV as a root secret, while local
    operation may provide it through the process environment. An explicit
    caller value is accepted only when every available trusted source agrees.
    """
    values: dict[str, str] = {}
    explicit = str(environment_name or "").strip().lower()
    if explicit:
        values["explicit"] = explicit
    os_value = str(os.getenv("APP_ENV", "")).strip().lower()
    if os_value:
        values["os"] = os_value
    secret_source = secrets
    if secret_source is None:
        try:
            secret_source = st.secrets
        except Exception:
            secret_source = None
    if isinstance(secret_source, Mapping):
        secret_value = str(secret_source.get("APP_ENV", "")).strip().lower()
        if secret_value:
            values["root_secret"] = secret_value
    if not values:
        raise ExceptionValidationError("Application environment is unavailable.")
    if len(set(values.values())) != 1:
        raise ExceptionValidationError("Application environment configuration conflicts.")
    return next(iter(values.values()))


def _runtime_environment() -> str:
    return resolve_application_environment()


def secondary_roles_are_disabled(value: Any) -> bool:
    """Accept only Snowflake's observed empty secondary-role representations."""
    if value is None:
        return False
    if isinstance(value, (dict, list)):
        parsed = value
    else:
        text = str(value).strip()
        if text.upper() in {"NONE", "[]"}:
            return True
        try:
            parsed = json.loads(text)
        except (TypeError, ValueError):
            return False
    if isinstance(parsed, list):
        return not parsed
    if isinstance(parsed, dict):
        return _upper(parsed.get("value")) in {"", "NONE"} and parsed.get("roles") in ("", [], None)
    return False


def open_scex_connection(
    tenant_id: str,
    tenant_config: dict[str, Any],
    settings: Mapping[str, Any],
    environment_name: str | None = None,
) -> tuple[Any | None, FeatureResolution]:
    """Open a dedicated primary-role-only connection for an enabled SCEX target.

    The application's shared tenant connection serves unrelated features and is
    intentionally left unchanged. Every SCEX render gets a fresh connection so
    cached, restored, or reconnected sessions cannot bypass secondary-role
    initialization.
    """
    configured = resolve_feature_target(tenant_id, tenant_config, settings, environment_name)
    if configured.status != "enabled_unverified":
        return None, configured

    return _open_primary_role_only_connection(tenant_config, configured)


def _open_primary_role_only_connection(
    tenant_config: dict[str, Any], configured: FeatureResolution
) -> tuple[Any | None, FeatureResolution]:
    """Open and verify a fresh connection whose only active role is primary."""
    conn = None
    try:
        conn = connect_to_tenant_snowflake(tenant_config)
        if conn is None:
            raise ExceptionValidationError("Tenant Snowflake connection is unavailable.")
        with conn.cursor() as cur:
            cur.execute("USE SECONDARY ROLES NONE")
            cur.execute(_SECONDARY_ROLE_CONTEXT_SQL)
            row = cur.fetchone()
        if not row or not secondary_roles_are_disabled(row[0]):
            raise ExceptionValidationError("Secondary roles remain active.")
        return conn, configured
    except Exception:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        return None, FeatureResolution(
            "configured_unavailable",
            "SCEX primary-role-only connection could not be established.",
            configured.target,
        )


def resolve_installed_target(
    tenant_id: str,
    tenant_config: dict[str, Any],
    settings: Mapping[str, Any],
    environment_name: str | None = None,
) -> FeatureResolution:
    """Resolve an installed SCEX target independently of UI enablement.

    Gap refresh must honor the secured installed procedure even while the SCEX
    administration surface is disabled. Only an absent target is legacy.
    """
    if not isinstance(settings, Mapping):
        return FeatureResolution("configured_unavailable", "SCEX installation registry is unavailable.")
    try:
        environment = resolve_application_environment(environment_name)
        targets = _validate_target_registry(settings)
    except ExceptionValidationError as exc:
        return FeatureResolution("configured_unavailable", str(exc))
    requested_tenant = str(tenant_id or "").strip()
    tenant_targets = [item for item in targets if item["tenant_id"] == requested_tenant]
    matches = [item for item in tenant_targets if item["environment"] == environment]
    if not matches:
        if tenant_targets:
            return FeatureResolution(
                "configured_unavailable",
                "SCEX installation is registered for this tenant in a different environment.",
            )
        return FeatureResolution("legacy", "SCEX is not registered for this tenant.")
    target = matches[0]
    if not isinstance(tenant_config, dict):
        return FeatureResolution("configured_unavailable", "Trusted tenant configuration is unavailable.", target)
    expected = (
        target["tenant_id"], target["account"], target["database"], target["schema"],
        target["role"], target["service_user"], target["warehouse"],
    )
    actual = (
        requested_tenant, normalize_account(tenant_config.get("account")), _upper(tenant_config.get("database")),
        _upper(tenant_config.get("schema")), _upper(tenant_config.get("role")),
        _upper(tenant_config.get("snowflake_user")), _upper(tenant_config.get("warehouse")),
    )
    if expected != actual:
        return FeatureResolution("configured_unavailable", "SCEX target does not match trusted tenant configuration.", target)
    return FeatureResolution("installed_target", "SCEX secured Gap procedure is installed.", target)


def _normalized_target(target: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(target, dict):
        raise ExceptionValidationError("SCEX target configuration is invalid.")
    state = str(target.get("state", "")).strip().lower()
    if state not in {"enabled", "installed_disabled"}:
        raise ExceptionValidationError("SCEX target state is invalid.")
    tenant_id = str(target.get("tenant_id", "")).strip()
    if not tenant_id.isdigit():
        raise ExceptionValidationError("SCEX target tenant ID is invalid.")
    normalized = {
        "environment": str(target.get("environment", "")).strip().lower(),
        "state": state,
        "tenant_id": tenant_id,
        "account": normalize_account(target.get("account")),
        "database": _identifier(target.get("database"), "SCEX database"),
        "schema": _identifier(target.get("schema"), "SCEX schema"),
        "role": _identifier(target.get("role"), "SCEX runtime role"),
        "service_user": _identifier(target.get("service_user"), "SCEX service user"),
        "warehouse": _identifier(target.get("warehouse"), "SCEX warehouse"),
        "exclusive_materialization": target.get("exclusive_materialization") is True,
        "installation_version": str(target.get("installation_version", "")).strip(),
        "compatibility_contract_sha256": _sha256(target.get("compatibility_contract_sha256"), "compatibility contract"),
        "rendered_migration_sha256": _sha256(target.get("rendered_migration_sha256"), "rendered migration"),
        "trusted_inventory_sha256": _sha256(target.get("trusted_inventory_sha256"), "trusted tenant inventory"),
        "isolation_evidence_id": str(target.get("isolation_evidence_id", "")).strip(),
    }
    if not normalized["environment"] or not normalized["installation_version"]:
        raise ExceptionValidationError("SCEX target release identity is incomplete.")
    if not normalized["exclusive_materialization"] or not normalized["isolation_evidence_id"]:
        raise ExceptionValidationError("SCEX target lacks approved materialization-isolation evidence.")
    return normalized


def _validate_target_registry(settings: Mapping[str, Any]) -> list[dict[str, Any]]:
    if "targets" not in settings:
        raise ExceptionValidationError("SCEX installation registry is unavailable.")
    raw_targets = settings.get("targets")
    if not isinstance(raw_targets, list):
        raise ExceptionValidationError("SCEX target registry is invalid.")
    targets = [_normalized_target(item) for item in raw_targets]
    tenant_keys: set[tuple[str, str]] = set()
    destinations: dict[tuple[str, str, str, str], str] = {}
    for target in targets:
        tenant_key = (target["environment"], target["tenant_id"])
        if tenant_key in tenant_keys:
            raise ExceptionValidationError("SCEX target registry contains duplicate tenant registrations.")
        tenant_keys.add(tenant_key)
        destination = (target["environment"], target["account"], target["database"], target["schema"])
        owner = destinations.get(destination)
        if owner is not None and owner != target["tenant_id"]:
            raise ExceptionValidationError("SCEX target registry contains conflicting materialization claims.")
        destinations[destination] = target["tenant_id"]
    return targets


def resolve_feature_target(
    tenant_id: str,
    tenant_config: dict[str, Any],
    settings: Mapping[str, Any],
    environment_name: str | None = None,
) -> FeatureResolution:
    """Resolve configuration without touching SCEX database objects."""
    # Streamlit exposes TOML sections as AttrDict, which implements Mapping but
    # is not a concrete dict. Keep the section gate generic without relaxing
    # any target, tenant, environment, or live compatibility validation.
    if not isinstance(settings, Mapping) or not settings.get("enabled", False):
        return FeatureResolution("unmigrated", "SCEX is not registered for this tenant.")
    try:
        environment = resolve_application_environment(environment_name)
        targets = _validate_target_registry(settings)
    except ExceptionValidationError as exc:
        return FeatureResolution("configured_unavailable", str(exc))
    requested_tenant = str(tenant_id or "").strip()
    tenant_targets = [item for item in targets if item["tenant_id"] == requested_tenant]
    matches = [item for item in tenant_targets if item["environment"] == environment]
    if not matches:
        if tenant_targets:
            return FeatureResolution(
                "configured_unavailable",
                "SCEX is registered for this tenant in a different environment.",
            )
        return FeatureResolution("unmigrated", "SCEX is not registered for this tenant.")
    target = matches[0]
    if not isinstance(tenant_config, dict):
        return FeatureResolution("configured_unavailable", "Trusted tenant configuration is unavailable.")
    expected = (
        target["tenant_id"], target["account"], target["database"], target["schema"],
        target["role"], target["service_user"], target["warehouse"],
    )
    actual = (
        requested_tenant, normalize_account(tenant_config.get("account")), _upper(tenant_config.get("database")),
        _upper(tenant_config.get("schema")), _upper(tenant_config.get("role")),
        _upper(tenant_config.get("snowflake_user")), _upper(tenant_config.get("warehouse")),
    )
    if expected != actual:
        return FeatureResolution("configured_unavailable", "SCEX target does not match trusted tenant configuration.", target)
    if target["state"] == "installed_disabled":
        return FeatureResolution("installed_disabled", "SCEX is installed but disabled.", target)
    return FeatureResolution("enabled_unverified", "SCEX requires live compatibility verification.", target)


def _rows_as_dicts(cursor: Any) -> list[dict[str, Any]]:
    columns = [str(item[0]).lower() for item in (cursor.description or [])]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _show_procedure(conn: Any, target: dict[str, Any], name: str) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(f"SHOW USER PROCEDURES LIKE '{name}' IN SCHEMA {target['database']}.{target['schema']}")
        return _rows_as_dicts(cur)


def _describe_procedure(conn: Any, target: dict[str, Any], signature: str) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute(f"DESCRIBE PROCEDURE {target['database']}.{target['schema']}.{signature}")
        return {_upper(row.get("property")): _upper(row.get("value")) for row in _rows_as_dicts(cur)}


def _procedure_compatible(rows: list[dict[str, Any]], name: str, signature: str, comment: str) -> bool:
    matches = [row for row in rows if _upper(row.get("name")) == name]
    if len(matches) != 1:
        return False
    row = matches[0]
    arguments = " ".join(str(row.get("arguments") or "").upper().split())
    return (
        signature in arguments
        and str(row.get("description") or row.get("comment") or "").strip() == comment
    )


def _verify_connection_identity(conn: Any, target: dict[str, Any]) -> bool:
    with conn.cursor() as cur:
        cur.execute(_LIVE_CONTEXT_SQL)
        row = cur.fetchone()
    if not row or len(row) < 8:
        return False
    actual = (normalize_account(f"{row[0]}-{row[1]}"), *(_upper(value) for value in row[2:7]))
    expected = (
        target["account"], target["service_user"], target["role"], target["warehouse"],
        target["database"], target["schema"],
    )
    return actual == expected and secondary_roles_are_disabled(row[7])


def _verify_gap_procedure(conn: Any, target: dict[str, Any]) -> bool:
    marker = f"SCEX_RELEASE_VERSION={target['installation_version']};CONTRACT_SHA256={target['compatibility_contract_sha256']}"
    return (
        _procedure_compatible(
            _show_procedure(conn, target, "PROCESS_GAP_REPORT"),
            "PROCESS_GAP_REPORT", _GAP_SIGNATURE, marker,
        )
        and _describe_procedure(conn, target, _GAP_SIGNATURE).get("EXECUTE AS") == "CALLER"
    )


def _gap_resolution_diagnostic(
    tenant_id: str,
    settings: Any,
    environment_name: str | None,
    resolution: FeatureResolution,
) -> dict[str, Any]:
    """Return only non-secret routing evidence suitable for incident logs."""
    try:
        root_secret_environment = (
            str(st.secrets.get("APP_ENV", "")).strip().lower()
            if isinstance(st.secrets, Mapping)
            else ""
        )
    except Exception:
        root_secret_environment = ""
    try:
        resolved_environment = resolve_application_environment(environment_name)
    except ExceptionValidationError:
        resolved_environment = ""
    raw_targets = settings.get("targets") if isinstance(settings, Mapping) else None
    target_count = len(raw_targets) if isinstance(raw_targets, list) else None
    requested_tenant = str(tenant_id or "").strip()
    relevant = []
    if isinstance(raw_targets, list):
        for item in raw_targets:
            if isinstance(item, Mapping) and str(item.get("tenant_id", "")).strip() == requested_tenant:
                relevant.append({
                    "environment": str(item.get("environment", "")).strip().lower(),
                    "state": str(item.get("state", "")).strip().lower(),
                })
    return {
        "resolved_environment": resolved_environment,
        "os_app_env": str(os.getenv("APP_ENV", "")).strip().lower(),
        "root_secret_app_env": root_secret_environment,
        "tenant_id": requested_tenant,
        "registry_type": type(settings).__name__,
        "target_count": target_count,
        "relevant_targets": relevant,
        "resolver_status": resolution.status,
        "safe_reason": resolution.message,
        "execution_path": "legacy_shared" if resolution.status == "legacy" else (
            "secured_dedicated" if resolution.status == "installed_target" else "blocked"
        ),
    }


def execute_gap_report(
    shared_conn: Any,
    tenant_id: str,
    tenant_config: dict[str, Any],
    settings: Mapping[str, Any],
    environment_name: str | None = None,
    proc_fqn: str | None = None,
) -> Any:
    """Execute Gap refresh through the correct tenant security boundary.

    Registered SCEX installations always use a fresh primary-role-only
    connection and verified secured procedure. Unregistered tenants preserve
    the existing shared-connection behavior. No uncertain operation is retried.
    """
    installed = resolve_installed_target(tenant_id, tenant_config, settings, environment_name)
    _LOGGER.info(
        "SCEX_GAP_RESOLUTION %s",
        json.dumps(
            _gap_resolution_diagnostic(tenant_id, settings, environment_name, installed),
            sort_keys=True,
        ),
    )
    if installed.status == "legacy":
        sql = f"CALL {proc_fqn}()" if proc_fqn else "CALL PROCESS_GAP_REPORT()"
        with shared_conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchone()
    if installed.status != "installed_target" or installed.target is None:
        raise ExceptionValidationError(installed.message)

    dedicated, connection_result = _open_primary_role_only_connection(tenant_config, installed)
    if dedicated is None:
        raise ExceptionValidationError(connection_result.message)
    target = installed.target
    try:
        if not _verify_connection_identity(dedicated, target):
            raise ExceptionValidationError("Connected Snowflake identity does not match SCEX target.")
        if not _verify_gap_procedure(dedicated, target):
            raise ExceptionValidationError("Secured Gap procedure is missing or incompatible.")
        sql = f"CALL {target['database']}.{target['schema']}.PROCESS_GAP_REPORT()"
        with dedicated.cursor() as cur:
            cur.execute(sql)
            return cur.fetchone()
    finally:
        dedicated.close()


def verify_feature_availability(
    conn: Any,
    tenant_id: str,
    tenant_config: dict[str, Any],
    settings: Mapping[str, Any] | None = None,
    environment_name: str | None = None,
) -> FeatureResolution:
    """Verify identity, runtime access, signatures and release marker."""
    configured = resolve_feature_target(
        tenant_id, tenant_config,
        settings if settings is not None else st.secrets.get("supplier_county_exceptions", {}),
        environment_name,
    )
    if configured.status != "enabled_unverified":
        return configured
    if conn is None:
        return FeatureResolution("configured_unavailable", "Tenant Snowflake connection is unavailable.", configured.target)
    target = configured.target or {}
    try:
        if not _verify_connection_identity(conn, target):
            return FeatureResolution("configured_unavailable", "Connected Snowflake identity does not match SCEX target.", target)
        marker = f"SCEX_RELEASE_VERSION={target['installation_version']};CONTRACT_SHA256={target['compatibility_contract_sha256']}"
        if not _procedure_compatible(
            _show_procedure(conn, target, "SCEX_CREATE_EXCEPTION"),
            "SCEX_CREATE_EXCEPTION", _CREATE_SIGNATURE, marker,
        ):
            return FeatureResolution("incompatible", "SCEX create procedure is missing or incompatible.", target)
        if _describe_procedure(conn, target, _CREATE_SIGNATURE).get("EXECUTE AS") != "OWNER":
            return FeatureResolution("incompatible", "SCEX create procedure execution mode is incompatible.", target)
        if not _procedure_compatible(
            _show_procedure(conn, target, "SCEX_DEACTIVATE_EXCEPTION"),
            "SCEX_DEACTIVATE_EXCEPTION", _DEACTIVATE_SIGNATURE, marker,
        ):
            return FeatureResolution("incompatible", "SCEX deactivate procedure is missing or incompatible.", target)
        if _describe_procedure(conn, target, _DEACTIVATE_SIGNATURE).get("EXECUTE AS") != "OWNER":
            return FeatureResolution("incompatible", "SCEX deactivate procedure execution mode is incompatible.", target)
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT EXCEPTION_ID FROM {target['database']}.{target['schema']}.SUPPLIER_COUNTY_EXCEPTION "
                "WHERE TENANT_ID = %s LIMIT 0", (target["tenant_id"],),
            )
            cur.execute(
                f"SELECT EVENT_ID FROM {target['database']}.{target['schema']}.SUPPLIER_COUNTY_EXCEPTION_AUDIT "
                "WHERE TENANT_ID = %s LIMIT 0", (target["tenant_id"],),
            )
    except Exception:
        return FeatureResolution("configured_unavailable", "SCEX installation could not be verified with runtime authority.", target)
    return FeatureResolution("enabled_compatible", "SCEX is enabled and compatible.", target)


def require_verified_feature_target(conn: Any, tenant_id: str, tenant_config: dict[str, Any]) -> dict[str, Any]:
    result = verify_feature_availability(conn, tenant_id, tenant_config)
    if not result.enabled or result.target is None:
        raise ExceptionValidationError(result.message)
    return result.target


def _trusted_session_context() -> Any:
    return st.session_state


def require_mutation_authorization(
    conn: Any, tenant_id: str, asserted_actor_email: str, tenant_config: dict[str, Any]
) -> tuple[str, str]:
    """Derive the actor from authenticated state and reject caller overrides."""
    context = _trusted_session_context()
    if context.get("authentication_status") is not True or context.get("authenticated") is not True:
        raise ExceptionValidationError("Your session is not authenticated. Sign in again.")
    trusted_actor = str(context.get("user_email") or "").strip().lower()
    trusted_tenant = str(context.get("tenant_id") or "").strip()
    session_config = context.get("tenant_config")
    if not trusted_actor or not trusted_tenant or not isinstance(session_config, dict):
        raise ExceptionValidationError("Your authenticated tenant session is incomplete. Sign in again.")
    if str(asserted_actor_email or "").strip().lower() != trusted_actor or str(tenant_id or "").strip() != trusted_tenant:
        raise ExceptionValidationError("Caller-supplied actor or tenant does not match authenticated context.")
    for key in ("tenant_id", "account", "database", "schema", "role", "snowflake_user", "warehouse"):
        if _upper(tenant_config.get(key)) != _upper(session_config.get(key)):
            raise ExceptionValidationError("Requested tenant configuration does not match authenticated context.")
    try:
        authorized = bool(is_admin_user(trusted_actor, trusted_tenant))
    except Exception:
        authorized = False
    if not authorized:
        raise ExceptionValidationError("An active, unlocked tenant Administrator is required.")
    require_verified_feature_target(conn, trusted_tenant, session_config)
    return trusted_tenant, trusted_actor


def normalize_key(value: str) -> str:
    if not isinstance(value, str):
        raise ExceptionValidationError("Supplier, chain, and county are required.")
    normalized = " ".join(value.strip().upper().split())
    if not normalized:
        raise ExceptionValidationError("Supplier, chain, and county are required.")
    return normalized


def is_active_on(exception: dict[str, Any], on_date: date) -> bool:
    return bool(exception.get("IS_ACTIVE")) and exception.get("EFFECTIVE_START_DATE") <= on_date and (
        exception.get("EFFECTIVE_END_DATE") is None or exception["EFFECTIVE_END_DATE"] >= on_date
    )


def placement_is_eligible(
    supplier_status: str, supplier: str, chain: str, county: str,
    exceptions: list[dict[str, Any]], on_date: date,
) -> bool:
    if (supplier_status or "").strip() != "Yes":
        return False
    key = (normalize_key(supplier), normalize_key(chain), normalize_key(county))
    return not any(
        (normalize_key(row["SUPPLIER_NORM"]), normalize_key(row["CHAIN_NORM"]), normalize_key(row["COUNTY_NORM"])) == key
        and is_active_on(row, on_date) for row in exceptions
    )


def _validate_dates(start_date: date, end_date: date | None) -> None:
    if not isinstance(start_date, date):
        raise ExceptionValidationError("An effective start date is required.")
    if end_date is not None and (not isinstance(end_date, date) or end_date < start_date):
        raise ExceptionValidationError("End date must be on or after the start date.")


def fetch_authorized_combinations(conn: Any, tenant_id: str) -> list[tuple[str, str, str]]:
    sql = """
        SELECT DISTINCT sc.SUPPLIER, c.CHAIN_NAME, c.COUNTY
        FROM SUPPLIER_COUNTY sc JOIN CUSTOMERS c
          ON REGEXP_REPLACE(UPPER(TRIM(sc.COUNTY)), '[[:space:]]+', ' ')
           = REGEXP_REPLACE(UPPER(TRIM(c.COUNTY)), '[[:space:]]+', ' ')
         AND sc.TENANT_ID = c.TENANT_ID
        WHERE sc.TENANT_ID = %s AND c.TENANT_ID = %s AND sc.STATUS = 'Yes'
          AND sc.SUPPLIER IS NOT NULL AND TRIM(sc.SUPPLIER) <> ''
          AND c.CHAIN_NAME IS NOT NULL AND TRIM(c.CHAIN_NAME) <> ''
          AND c.COUNTY IS NOT NULL AND TRIM(c.COUNTY) <> '' ORDER BY 1, 2, 3
    """
    with conn.cursor() as cur:
        cur.execute(sql, (tenant_id, tenant_id))
        return [(str(s), str(c), str(k)) for s, c, k in cur.fetchall()]


def list_exceptions(conn: Any, tenant_id: str, *, active_only: bool = False, search: str = "") -> list[dict[str, Any]]:
    sql = [
        "SELECT EXCEPTION_ID, SUPPLIER, CHAIN_NAME, COUNTY, IS_ACTIVE,",
        "EFFECTIVE_START_DATE, EFFECTIVE_END_DATE, REASON, CREATED_BY, CREATED_AT,",
        "DEACTIVATED_BY, DEACTIVATED_AT FROM SUPPLIER_COUNTY_EXCEPTION WHERE TENANT_ID = %s",
    ]
    params: list[Any] = [tenant_id]
    if active_only:
        sql.append("AND IS_ACTIVE = TRUE")
    if search.strip():
        sql.append("AND (SUPPLIER_NORM LIKE %s OR CHAIN_NORM LIKE %s OR COUNTY_NORM LIKE %s)")
        params.extend([f"%{normalize_key(search)}%"] * 3)
    sql.append("ORDER BY CREATED_AT DESC")
    with conn.cursor() as cur:
        cur.execute(" ".join(sql), tuple(params))
        rows, columns = cur.fetchall(), [item[0] for item in cur.description]
    return [dict(zip(columns, row)) for row in rows]


def get_exception_history(conn: Any, tenant_id: str, exception_id: str) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT EVENT_TYPE, ACTOR_EMAIL, REASON, CHANGED_AT FROM SUPPLIER_COUNTY_EXCEPTION_AUDIT "
            "WHERE TENANT_ID = %s AND EXCEPTION_ID = %s ORDER BY CHANGED_AT, EVENT_ID",
            (tenant_id, exception_id),
        )
        rows, columns = cur.fetchall(), [item[0] for item in cur.description]
    return [dict(zip(columns, row)) for row in rows]


def rebuild_current_gap_report(conn: Any, tenant_id: str, tenant_config: dict[str, Any]) -> None:
    context = _trusted_session_context()
    require_mutation_authorization(conn, tenant_id, context.get("user_email", ""), tenant_config)
    if not st.secrets.get("supplier_county_exceptions", {}).get("report_refresh_enabled", False):
        raise ExceptionValidationError("Administrator rebuild is disabled by configuration.")
    execute_gap_report(
        conn, tenant_id, tenant_config,
        st.secrets.get("supplier_county_exceptions", {}),
    )


def create_exclusion(
    conn: Any, tenant_id: str, supplier: str, chain: str, county: str, reason: str,
    actor_email: str, start_date: date, end_date: date | None = None, *, tenant_config: dict[str, Any],
) -> str:
    supplier_norm, chain_norm, county_norm = map(normalize_key, (supplier, chain, county))
    reason = (reason or "").strip()
    if not reason:
        raise ExceptionValidationError("A business reason is required.")
    _validate_dates(start_date, end_date)
    tenant_id, trusted_actor = require_mutation_authorization(conn, tenant_id, actor_email, tenant_config)
    with conn.cursor() as cur:
        cur.execute(
            "CALL SCEX_CREATE_EXCEPTION(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (tenant_id, supplier.strip(), supplier_norm, chain.strip(), chain_norm,
             county.strip(), county_norm, start_date, end_date, reason, trusted_actor),
        )
        row = cur.fetchone()
    result = str(row[0]) if row and row[0] else ""
    if result == "OVERLAP":
        raise ExceptionValidationError("An overlapping active exclusion already exists.")
    if result == "NOT_AUTHORIZED":
        raise ExceptionValidationError("An exclusion requires an existing Supplier County Yes.")
    if not result:
        raise RuntimeError("The governed create procedure did not return an exception identifier.")
    return result


def create_exclusions_for_counties(
    conn: Any,
    tenant_id: str,
    supplier: str,
    chain: str,
    counties: list[str],
    eligible_combinations: list[tuple[str, str, str]],
    reason: str,
    actor_email: str,
    start_date: date,
    end_date: date | None = None,
    *,
    tenant_config: dict[str, Any],
) -> list[dict[str, str]]:
    """Create one governed exception per county with honest partial outcomes.

    The database mutation contract is intentionally single-county. This
    coordinator validates the complete proposal before the first mutation,
    never retries, and stops after an uncertain call so later counties can be
    reported accurately as unattempted.
    """
    supplier_norm = normalize_key(supplier)
    chain_norm = normalize_key(chain)
    reason = (reason or "").strip()
    if not reason:
        raise ExceptionValidationError("A business reason is required.")
    _validate_dates(start_date, end_date)
    if not isinstance(counties, list) or not counties:
        raise ExceptionValidationError("Select one or more counties.")
    normalized_counties = [normalize_key(county) for county in counties]
    if len(set(normalized_counties)) != len(normalized_counties):
        raise ExceptionValidationError("Each selected county must be unique.")
    eligible = {
        (normalize_key(item_supplier), normalize_key(item_chain), normalize_key(item_county))
        for item_supplier, item_chain, item_county in eligible_combinations
    }
    if any((supplier_norm, chain_norm, county) not in eligible for county in normalized_counties):
        raise ExceptionValidationError("Every selected county must be an eligible Supplier County combination.")

    results: list[dict[str, str]] = []
    for index, county in enumerate(counties):
        try:
            exception_id = create_exclusion(
                conn, tenant_id, supplier, chain, county, reason, actor_email,
                start_date, end_date, tenant_config=tenant_config,
            )
            results.append({
                "county": county,
                "status": "successful",
                "exception_id": exception_id,
                "detail": "CREATED confirmed.",
            })
        except ExceptionValidationError as exc:
            results.append({
                "county": county,
                "status": "failed",
                "exception_id": "",
                "detail": str(exc),
            })
        except Exception:
            results.append({
                "county": county,
                "status": "uncertain",
                "exception_id": "",
                "detail": "The mutation outcome was not confirmed; reconcile before retrying.",
            })
            results.extend({
                "county": remaining,
                "status": "unattempted",
                "exception_id": "",
                "detail": "Not attempted after an uncertain outcome.",
            } for remaining in counties[index + 1:])
            break
    return results


def deactivate_exclusion(
    conn: Any, tenant_id: str, exception_id: str, actor_email: str, reason: str, *, tenant_config: dict[str, Any],
) -> None:
    reason = (reason or "").strip()
    if not reason:
        raise ExceptionValidationError("A deactivation reason is required.")
    tenant_id, trusted_actor = require_mutation_authorization(conn, tenant_id, actor_email, tenant_config)
    with conn.cursor() as cur:
        cur.execute("CALL SCEX_DEACTIVATE_EXCEPTION(%s, %s, %s, %s)", (tenant_id, exception_id, trusted_actor, reason))
        row = cur.fetchone()
    result = _upper(row[0]) if row else ""
    if result == "NOT_FOUND":
        raise ExceptionValidationError("Active exclusion was not found for this tenant.")
    if result != "DEACTIVATED":
        raise RuntimeError("The governed deactivate procedure did not confirm deactivation.")
