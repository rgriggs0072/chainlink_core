from __future__ import annotations

from datetime import date
import importlib
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest
from streamlit.runtime.secrets import AttrDict


APP_ROOT = Path(os.environ["SCEX_ASSEMBLED_APPLICATION"]).resolve()
assert APP_ROOT.is_dir()
DIRTY_REPOSITORY = Path(os.environ["SCEX_DIRTY_REPOSITORY"]).resolve()
sys.path.insert(0, str(APP_ROOT))
assert all(Path(item or ".").resolve() != DIRTY_REPOSITORY for item in sys.path)
PHASES = APP_ROOT / "snowflake_migrations" / "release" / "scex_rc2"
HASH = "A" * 64


def tenant(name="alpha", tenant_id="101"):
    p = name.upper()
    return {
        "tenant_id": tenant_id, "account": f"ORG-{p}_ACCOUNT", "database": f"{p}_DB",
        "schema": f"{p}_SCH", "role": f"{p}_SRV_ROLE", "snowflake_user": f"{p}_SRV",
        "warehouse": f"{p}_WH",
    }


def target(name="alpha", tenant_id="101", state="enabled"):
    cfg = tenant(name, tenant_id)
    return {
        "environment": "production", "state": state, "tenant_id": tenant_id,
        "account": cfg["account"], "database": cfg["database"], "schema": cfg["schema"],
        "role": cfg["role"], "service_user": cfg["snowflake_user"], "warehouse": cfg["warehouse"],
        "exclusive_materialization": True, "installation_version": "scex-rc2",
        "compatibility_contract_sha256": HASH, "rendered_migration_sha256": "B" * 64,
        "trusted_inventory_sha256": "C" * 64, "isolation_evidence_id": "isolation-alpha-001",
    }


class Cursor:
    def __init__(self, connection):
        self.connection = connection
        self.rows = []
        self.description = []
        self.sfqid = f"query-{len(connection.statements) + 1}"

    def __enter__(self): return self
    def __exit__(self, *_args): return False
    def close(self): return None

    def execute(self, sql, params=None):
        self.connection.statements.append((sql, params))
        if self.connection.fail_on and self.connection.fail_on in sql:
            raise RuntimeError("injected failure")
        upper = sql.upper()
        if upper.strip() == "USE SECONDARY ROLES NONE":
            if not self.connection.ignore_secondary_role_command:
                self.connection.secondary_roles = '{"roles":"","value":"NONE"}'
        elif upper.strip() == "SELECT CURRENT_SECONDARY_ROLES()":
            self.rows = [(self.connection.secondary_roles,)]
        elif "CURRENT_ORGANIZATION_NAME" in upper:
            self.rows = [self.connection.identity]
        elif "SHOW USER PROCEDURES" in upper:
            if "PROCESS_GAP_REPORT" in upper:
                name, signature = "PROCESS_GAP_REPORT", "PROCESS_GAP_REPORT() RETURN VARCHAR"
                execute_as = self.connection.gap_execute_as
            elif "CREATE_EXCEPTION" in upper:
                name = "SCEX_CREATE_EXCEPTION"
                signature = "SCEX_CREATE_EXCEPTION(VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, DATE, DATE, VARCHAR, VARCHAR) RETURN VARCHAR"
                execute_as = self.connection.execute_as
            else:
                name = "SCEX_DEACTIVATE_EXCEPTION"
                signature = "SCEX_DEACTIVATE_EXCEPTION(VARCHAR, VARCHAR, VARCHAR, VARCHAR) RETURN VARCHAR"
                execute_as = self.connection.execute_as
            self.description = [(x,) for x in ("name", "arguments", "execute_as", "description")]
            self.rows = [] if name in self.connection.missing else [(
                name, signature, execute_as,
                f"SCEX_RELEASE_VERSION=scex-rc2;CONTRACT_SHA256={HASH}" if self.connection.compatible else "wrong",
            )]
        elif "DESCRIBE PROCEDURE" in upper:
            self.description = [("property",), ("value",)]
            execute_as = self.connection.gap_execute_as if "PROCESS_GAP_REPORT" in upper else self.connection.execute_as
            self.rows = [("execute as", execute_as), ("language", "SQL")]
        elif "SCEX_CREATE_EXCEPTION(" in upper:
            self.rows = [("exception-1",)]
        elif "SCEX_DEACTIVATE_EXCEPTION(" in upper:
            self.rows = [("DEACTIVATED",)]
        elif "PROCESS_GAP_REPORT()" in upper and self.connection.refresh_error:
            raise RuntimeError("refresh failure")
        return self

    def fetchone(self): return self.rows[0] if self.rows else None
    def fetchall(self): return list(self.rows)


class Connection:
    def __init__(
        self, *, identity=None, compatible=True, missing=(), execute_as="OWNER",
        fail_on=None, refresh_error=False, ignore_secondary_role_command=False,
        gap_execute_as="CALLER",
    ):
        self.identity = identity or (
            "ORG", "ALPHA_ACCOUNT", "ALPHA_SRV", "ALPHA_SRV_ROLE", "ALPHA_WH",
            "ALPHA_DB", "ALPHA_SCH", "[]",
        )
        self.compatible = compatible
        self.missing = set(missing)
        self.execute_as = execute_as
        self.gap_execute_as = gap_execute_as
        self.fail_on = fail_on
        self.refresh_error = refresh_error
        self.ignore_secondary_role_command = ignore_secondary_role_command
        self.secondary_roles = '{"roles":"","value":"ALL"}'
        self.statements = []
        self.commits = 0
        self.rollbacks = 0
        self.closes = 0

    def cursor(self): return Cursor(self)
    def commit(self): self.commits += 1
    def rollback(self): self.rollbacks += 1
    def close(self): self.closes += 1


@pytest.fixture
def service(monkeypatch):
    module = importlib.import_module("utils.supplier_county_exceptions")
    assert Path(module.__file__).resolve().is_relative_to(APP_ROOT)
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setattr(module.st, "secrets", {"supplier_county_exceptions": {"enabled": True, "targets": [target()]}})
    monkeypatch.setattr(module.st, "session_state", {})
    return module


def settings(*targets):
    return {"enabled": True, "targets": list(targets)}


def authorize(service, monkeypatch, admin=True, asserted_tenant="101"):
    cfg = tenant()
    monkeypatch.setattr(service.st, "session_state", {
        "authentication_status": True, "authenticated": True, "user_email": "admin@example.test",
        "tenant_id": asserted_tenant, "tenant_config": cfg,
    })
    monkeypatch.setattr(service, "is_admin_user", lambda *_args: admin)
    return cfg


def test_imports_resolve_only_from_assembled_application(service):
    assert Path(service.__file__).resolve().is_relative_to(APP_ROOT)
    assert "sf_connector.environment" not in Path(service.__file__).read_text(encoding="utf-8")


def test_two_tenants_share_one_resolution_path(service):
    beta = target("beta", "202")
    assert service.resolve_feature_target("101", tenant(), settings(target()), "production").status == "enabled_unverified"
    assert service.resolve_feature_target("202", tenant("beta", "202"), settings(target(), beta), "production").status == "enabled_unverified"


def test_streamlit_attrdict_and_plain_dict_sections_resolve_without_weakening_gates(service):
    enabled = AttrDict(settings(target()))
    assert service.resolve_feature_target("101", tenant(), enabled, "production").status == "enabled_unverified"

    disabled = AttrDict(settings(target(state="installed_disabled")))
    assert service.resolve_feature_target("101", tenant(), disabled, "production").status == "installed_disabled"

    invalid = AttrDict(settings({**target(), "database": "BAD;DROP"}))
    assert service.resolve_feature_target("101", tenant(), invalid, "production").status == "configured_unavailable"
    assert service.resolve_feature_target("202", tenant("beta", "202"), enabled, "production").status == "unmigrated"

    assert service.resolve_feature_target("101", tenant(), settings(target()), "production").status == "enabled_unverified"


def test_enabled_scex_connection_disables_and_verifies_secondary_roles(service, monkeypatch):
    conn = Connection()
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda _config: conn)

    opened, resolution = service.open_scex_connection("101", tenant(), settings(target()), "production")

    assert opened is conn and resolution.status == "enabled_unverified"
    assert [sql for sql, _ in conn.statements] == ["USE SECONDARY ROLES NONE", "SELECT CURRENT_SECONDARY_ROLES()"]
    assert conn.closes == 0


@pytest.mark.parametrize("failure", ["command", "verification"])
def test_scex_connection_initialization_failure_closes_and_returns_no_connection(service, monkeypatch, failure):
    conn = Connection(
        fail_on="USE SECONDARY ROLES NONE" if failure == "command" else None,
        ignore_secondary_role_command=failure == "verification",
    )
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda _config: conn)

    opened, resolution = service.open_scex_connection("101", tenant(), settings(target()), "production")

    assert opened is None and resolution.status == "configured_unavailable"
    assert conn.closes == 1
    assert not any("SCEX_" in sql or "PROCESS_GAP_REPORT" in sql for sql, _ in conn.statements)


def test_each_new_or_reconnected_scex_session_repeats_primary_role_initialization(service, monkeypatch):
    connections = [Connection(), Connection()]
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda _config: connections.pop(0))

    first, _ = service.open_scex_connection("101", tenant(), settings(target()), "production")
    second, _ = service.open_scex_connection("101", tenant(), settings(target()), "production")

    for conn in (first, second):
        assert conn is not None
        assert [sql for sql, _ in conn.statements][:2] == ["USE SECONDARY ROLES NONE", "SELECT CURRENT_SECONDARY_ROLES()"]


def test_unregistered_and_disabled_targets_do_not_open_or_change_tenant_connection(service, monkeypatch):
    calls = []
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda config: calls.append(config))

    unmatched, unmatched_resolution = service.open_scex_connection(
        "202", tenant("beta", "202"), settings(target()), "production"
    )
    disabled, disabled_resolution = service.open_scex_connection(
        "101", tenant(), settings(target(state="installed_disabled")), "production"
    )

    assert unmatched is None and unmatched_resolution.status == "unmigrated"
    assert disabled is None and disabled_resolution.status == "installed_disabled"
    assert calls == []


def test_admin_renderer_uses_dedicated_scex_connection_and_leaves_shared_connection_open(service, monkeypatch):
    page = importlib.import_module("app_pages.supplier_county_exceptions_admin")
    shared = Connection()
    dedicated = Connection()
    rendered = []
    enabled = service.FeatureResolution("enabled_unverified", "ready", target())
    monkeypatch.setattr(page, "_has_fresh_admin_access", lambda *_args: True)
    monkeypatch.setattr(page, "_configured_feature_target", lambda *_args: enabled)
    monkeypatch.setattr(page, "open_scex_connection", lambda *_args: (dedicated, enabled))
    monkeypatch.setattr(page, "_render_supplier_county_exceptions", lambda *args: rendered.append(args))

    page.render_supplier_county_exceptions(shared, "101", "admin@example.test", tenant())

    assert rendered and rendered[0][0] is dedicated
    assert dedicated.closes == 1
    assert shared.closes == 0 and shared.statements == []


def test_unmigrated_and_installed_disabled_do_not_query_objects(service):
    assert service.resolve_feature_target("202", tenant("beta", "202"), settings(target()), "production").status == "unmigrated"
    result = service.verify_feature_availability(Connection(), "101", tenant(), settings(target(state="installed_disabled")), "production")
    assert result.status == "installed_disabled"


def test_missing_or_invalid_environment_is_structured_unavailable(service, monkeypatch):
    monkeypatch.delenv("APP_ENV", raising=False)
    assert service.resolve_feature_target("101", tenant(), settings(target())).status == "configured_unavailable"
    bad = target(); bad["database"] = "BAD;DROP"
    assert service.resolve_feature_target("101", tenant(), settings(bad), "production").status == "configured_unavailable"


def test_environment_resolves_from_streamlit_root_attrdict(service, monkeypatch):
    monkeypatch.delenv("APP_ENV", raising=False)
    secrets = AttrDict({
        "APP_ENV": "production",
        "supplier_county_exceptions": AttrDict(settings(target())),
    })
    monkeypatch.setattr(service.st, "secrets", secrets)
    assert service.resolve_application_environment(secrets=secrets) == "production"
    resolution = service.resolve_installed_target(
        "101", tenant(), secrets["supplier_county_exceptions"]
    )
    assert resolution.status == "installed_target"


def test_environment_sources_must_agree_and_missing_values_fail_closed(service, monkeypatch):
    monkeypatch.setenv("APP_ENV", "development")
    with pytest.raises(service.ExceptionValidationError, match="conflicts"):
        service.resolve_application_environment(secrets={"APP_ENV": "production"})
    monkeypatch.delenv("APP_ENV", raising=False)
    with pytest.raises(service.ExceptionValidationError, match="unavailable"):
        service.resolve_application_environment(secrets={})


def test_registered_tenant_environment_mismatch_blocks_before_any_call(service, monkeypatch):
    shared, opens = Connection(), []
    monkeypatch.setenv("APP_ENV", "development")
    monkeypatch.setattr(service.st, "secrets", {"APP_ENV": "development"})
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda config: opens.append(config))
    with pytest.raises(service.ExceptionValidationError, match="different environment"):
        service.execute_gap_report(shared, "101", tenant(), settings(target()))
    assert shared.statements == [] and opens == []


@pytest.mark.parametrize("bad_settings", [None, {}, {"enabled": True}, {"targets": "unreadable"}])
def test_unavailable_or_invalid_registry_never_means_legacy(service, bad_settings):
    resolution = service.resolve_installed_target("101", tenant(), bad_settings, "production")
    assert resolution.status == "configured_unavailable"


def test_duplicate_tenant_and_conflicting_destination_fail_closed(service):
    duplicate = target(); duplicate["schema"] = "OTHER_SCH"
    assert service.resolve_feature_target("101", tenant(), settings(target(), duplicate), "production").status == "configured_unavailable"
    beta = target("beta", "202"); beta.update({"account": target()["account"], "database": "ALPHA_DB", "schema": "ALPHA_SCH"})
    assert service.resolve_feature_target("101", tenant(), settings(target(), beta), "production").status == "configured_unavailable"


def test_isolation_evidence_and_inventory_hash_are_required(service):
    for key, value in (("exclusive_materialization", False), ("isolation_evidence_id", ""), ("trusted_inventory_sha256", "bad")):
        item = target(); item[key] = value
        assert service.resolve_feature_target("101", tenant(), settings(item), "production").status == "configured_unavailable"


@pytest.mark.parametrize("position", range(7))
def test_each_live_identity_mismatch_is_unavailable(service, position):
    identity = list(Connection().identity); identity[position] = "WRONG"
    result = service.verify_feature_availability(Connection(identity=tuple(identity)), "101", tenant(), settings(target()), "production")
    assert result.status == "configured_unavailable"


@pytest.mark.parametrize("secondary", [None, '["ACCOUNTADMIN"]', {"roles": ["SYSADMIN"], "value": "ALL"}, "unexpected"])
def test_secondary_roles_null_active_or_unknown_fail_closed(service, secondary):
    identity = list(Connection().identity); identity[7] = secondary
    assert service.verify_feature_availability(Connection(identity=tuple(identity)), "101", tenant(), settings(target()), "production").status == "configured_unavailable"


def test_enabled_target_requires_compatible_installed_procedures_and_read_access(service):
    assert service.verify_feature_availability(Connection(), "101", tenant(), settings(target()), "production").status == "enabled_compatible"
    assert service.verify_feature_availability(Connection(missing={"SCEX_CREATE_EXCEPTION"}), "101", tenant(), settings(target()), "production").status == "incompatible"
    assert service.verify_feature_availability(Connection(compatible=False), "101", tenant(), settings(target()), "production").status == "incompatible"
    assert service.verify_feature_availability(Connection(execute_as="CALLER"), "101", tenant(), settings(target()), "production").status == "incompatible"
    assert service.verify_feature_availability(Connection(fail_on="SUPPLIER_COUNTY_EXCEPTION WHERE"), "101", tenant(), settings(target()), "production").status == "configured_unavailable"


def test_user_editable_actor_cannot_override_authenticated_actor(service, monkeypatch):
    cfg = authorize(service, monkeypatch)
    conn = Connection()
    with pytest.raises(service.ExceptionValidationError, match="Caller-supplied actor"):
        service.create_exclusion(conn, "101", "ACME", "BANNER", "COUNTY", "reason", "other@example.test", date(2026, 12, 14), tenant_config=cfg)
    assert not any("CALL SCEX_CREATE" in sql for sql, _ in conn.statements)


def test_non_admin_and_wrong_tenant_fail_before_mutation(service, monkeypatch):
    cfg = authorize(service, monkeypatch, admin=False)
    conn = Connection()
    with pytest.raises(service.ExceptionValidationError, match="Administrator"):
        service.deactivate_exclusion(conn, "101", "exact-id", "admin@example.test", "reason", tenant_config=cfg)
    cfg = authorize(service, monkeypatch, asserted_tenant="202")
    with pytest.raises(service.ExceptionValidationError, match="Caller-supplied"):
        service.deactivate_exclusion(conn, "101", "exact-id", "admin@example.test", "reason", tenant_config=cfg)
    assert not any("CALL SCEX_DEACTIVATE" in sql for sql, _ in conn.statements)


def test_exact_trusted_actor_reaches_governed_procedure(service, monkeypatch):
    cfg = authorize(service, monkeypatch)
    conn = Connection()
    assert service.create_exclusion(conn, "101", " Acme ", " Banner ", " County ", "reason", "admin@example.test", date(2026, 12, 14), tenant_config=cfg) == "exception-1"
    call = next(item for item in conn.statements if "CALL SCEX_CREATE" in item[0])
    assert call[1][0] == "101" and call[1][-1] == "admin@example.test"


def test_single_and_multiple_county_creation_use_one_governed_call_per_county(service, monkeypatch):
    calls = []
    monkeypatch.setattr(
        service, "create_exclusion",
        lambda _conn, _tenant, supplier, chain, county, reason, actor, start, end, **_kwargs:
        calls.append((supplier, chain, county, reason, actor, start, end)) or f"id-{county.lower()}",
    )
    eligible = [("ACME", "BANNER", "NORTH"), ("ACME", "BANNER", "SOUTH")]
    results = service.create_exclusions_for_counties(
        Connection(), "101", "ACME", "BANNER", ["NORTH", "SOUTH"], eligible,
        "business reason", "admin@example.test", date(2026, 12, 16),
        tenant_config=tenant(),
    )
    assert [item["status"] for item in results] == ["successful", "successful"]
    assert [item["exception_id"] for item in results] == ["id-north", "id-south"]
    assert [call[2] for call in calls] == ["NORTH", "SOUTH"]


def test_each_county_reaches_governed_mutation_and_remains_independently_deactivatable(service, monkeypatch):
    cfg = authorize(service, monkeypatch)
    conn = Connection()
    eligible = [("ACME", "BANNER", "NORTH"), ("ACME", "BANNER", "SOUTH")]
    results = service.create_exclusions_for_counties(
        conn, "101", "ACME", "BANNER", ["NORTH", "SOUTH"], eligible,
        "reason", "admin@example.test", date(2026, 12, 16), tenant_config=cfg,
    )
    calls = [params for sql, params in conn.statements if "CALL SCEX_CREATE_EXCEPTION" in sql]
    assert len(calls) == 2 and [params[5] for params in calls] == ["NORTH", "SOUTH"]
    assert len(results) == 2
    service.deactivate_exclusion(
        conn, "101", "county-specific-id", "admin@example.test", "resolved",
        tenant_config=cfg,
    )
    deactivate = next(params for sql, params in conn.statements if "CALL SCEX_DEACTIVATE_EXCEPTION" in sql)
    assert deactivate[1] == "county-specific-id"


def test_batch_validates_every_county_before_any_mutation(service, monkeypatch):
    calls = []
    monkeypatch.setattr(service, "create_exclusion", lambda *_args, **_kwargs: calls.append(1))
    with pytest.raises(service.ExceptionValidationError, match="eligible"):
        service.create_exclusions_for_counties(
            Connection(), "101", "ACME", "BANNER", ["NORTH", "INELIGIBLE"],
            [("ACME", "BANNER", "NORTH")], "reason", "admin@example.test",
            date(2026, 12, 16), tenant_config=tenant(),
        )
    assert calls == []


@pytest.mark.parametrize(
    "counties, reason, start, end, message",
    [
        ([], "reason", date(2026, 12, 16), None, "one or more"),
        (["NORTH"], " ", date(2026, 12, 16), None, "reason"),
        (["NORTH"], "reason", date(2026, 12, 16), date(2026, 12, 15), "End date"),
        (["NORTH", " north "], "reason", date(2026, 12, 16), None, "unique"),
    ],
)
def test_batch_required_fields_fail_before_mutation(service, monkeypatch, counties, reason, start, end, message):
    calls = []
    monkeypatch.setattr(service, "create_exclusion", lambda *_args, **_kwargs: calls.append(1))
    with pytest.raises(service.ExceptionValidationError, match=message):
        service.create_exclusions_for_counties(
            Connection(), "101", "ACME", "BANNER", counties,
            [("ACME", "BANNER", "NORTH")], reason, "admin@example.test",
            start, end, tenant_config=tenant(),
        )
    assert calls == []


def test_batch_partial_failure_and_uncertain_outcome_stop_without_retry(service, monkeypatch):
    calls = []

    def mutate(_conn, _tenant, _supplier, _chain, county, *_args, **_kwargs):
        calls.append(county)
        if county == "SOUTH":
            raise RuntimeError("connection lost after call")
        return f"id-{county.lower()}"

    monkeypatch.setattr(service, "create_exclusion", mutate)
    counties = ["NORTH", "SOUTH", "EAST"]
    results = service.create_exclusions_for_counties(
        Connection(), "101", "ACME", "BANNER", counties,
        [("ACME", "BANNER", county) for county in counties], "reason",
        "admin@example.test", date(2026, 12, 16), tenant_config=tenant(),
    )
    assert calls == ["NORTH", "SOUTH"]
    assert [item["status"] for item in results] == ["successful", "uncertain", "unattempted"]


def test_known_per_county_failure_does_not_erase_successful_results(service, monkeypatch):
    def mutate(_conn, _tenant, _supplier, _chain, county, *_args, **_kwargs):
        if county == "SOUTH":
            raise service.ExceptionValidationError("overlap")
        return f"id-{county.lower()}"

    monkeypatch.setattr(service, "create_exclusion", mutate)
    counties = ["NORTH", "SOUTH", "EAST"]
    results = service.create_exclusions_for_counties(
        Connection(), "101", "ACME", "BANNER", counties,
        [("ACME", "BANNER", county) for county in counties], "reason",
        "admin@example.test", date(2026, 12, 16), tenant_config=tenant(),
    )
    assert [item["status"] for item in results] == ["successful", "failed", "successful"]


def test_creation_selection_resets_and_uncertain_reconciliation_require_explicit_evidence(service, monkeypatch):
    page = importlib.import_module("app_pages.supplier_county_exceptions_admin")
    state = {
        page._creation_key("101", "supplier"): "ACME",
        page._creation_key("101", "chain"): "BANNER",
        page._creation_key("101", "counties"): ["NORTH"],
    }
    monkeypatch.setattr(page.st, "session_state", state)
    page._supplier_changed("101")
    assert page._creation_key("101", "supplier") in state
    assert page._creation_key("101", "chain") not in state
    assert page._creation_key("101", "counties") not in state

    request = {
        "supplier": "ACME", "chain": "BANNER", "reason": "reason",
        "actor_email": "admin@example.test", "effective_start": date(2026, 12, 16),
        "effective_end": None,
    }
    rows = [{
        "EXCEPTION_ID": "id-north", "SUPPLIER": "ACME", "CHAIN_NAME": "BANNER",
        "COUNTY": "NORTH", "REASON": "reason", "CREATED_BY": "admin@example.test",
        "EFFECTIVE_START_DATE": date(2026, 12, 16), "EFFECTIVE_END_DATE": None,
    }]
    monkeypatch.setattr(page, "get_exception_history", lambda *_args: [{
        "EVENT_TYPE": "CREATED", "ACTOR_EMAIL": "admin@example.test", "REASON": "reason",
    }])
    reconciled = page._reconcile_creation_results(
        Connection(), "101", request,
        [{"county": "NORTH", "status": "uncertain", "exception_id": "", "detail": "unknown"}], rows,
    )
    assert reconciled[0]["status"] == "successful"
    assert reconciled[0]["exception_id"] == "id-north"
    absent = page._reconcile_creation_results(
        Connection(), "101", request,
        [{"county": "SOUTH", "status": "uncertain", "exception_id": "", "detail": "unknown"}], [],
    )
    assert absent[0]["status"] == "failed"


def test_presentation_combinations_are_tenant_auth_and_target_scoped(service, monkeypatch):
    page = importlib.import_module("app_pages.supplier_county_exceptions_admin")
    state = {"authentication_status": True, "authenticated": True}
    monkeypatch.setattr(page.st, "session_state", state)
    calls = []
    monkeypatch.setattr(
        page, "fetch_authorized_combinations",
        lambda _conn, tenant_id: calls.append(tenant_id) or [("ACME", "BANNER", "NORTH")],
    )
    configured = target()
    first = page._presentation_combinations(None, "101", "admin@example.test", tenant(), configured)
    second = page._presentation_combinations(None, "101", "admin@example.test", tenant(), configured)
    assert first == second and calls == ["101"]

    page._presentation_combinations(None, "101", "other@example.test", tenant(), configured)
    changed_target = dict(configured); changed_target["installation_version"] = "scex-rc2-corrected"
    page._presentation_combinations(None, "101", "other@example.test", tenant(), changed_target)
    page._presentation_combinations(
        None, "202", "other@example.test", tenant("beta", "202"), target("beta", "202")
    )
    assert calls == ["101", "101", "101", "202"]


def test_authentication_change_invalidates_presentation_combinations(service, monkeypatch):
    page = importlib.import_module("app_pages.supplier_county_exceptions_admin")
    state = {"authentication_status": True, "authenticated": True}
    monkeypatch.setattr(page.st, "session_state", state)
    calls = []
    monkeypatch.setattr(
        page, "fetch_authorized_combinations",
        lambda *_args: calls.append(1) or [("ACME", "BANNER", "NORTH")],
    )
    page._presentation_combinations(None, "101", "admin@example.test", tenant(), target())
    state["authenticated"] = False
    page._presentation_combinations(None, "101", "admin@example.test", tenant(), target())
    state["authenticated"] = True
    state["conn"] = object()
    page._presentation_combinations(None, "101", "admin@example.test", tenant(), target())
    assert calls == [1, 1, 1]


def test_creation_submission_reopens_verifies_and_uses_fresh_authoritative_combinations(service, monkeypatch):
    page = importlib.import_module("app_pages.supplier_county_exceptions_admin")
    conn = Connection()
    events = []
    monkeypatch.setattr(page, "_has_fresh_admin_access", lambda *_args: events.append("admin") or True)
    monkeypatch.setattr(
        page, "resolve_feature_target",
        lambda *_args: service.FeatureResolution("enabled_unverified", "ready", target()),
    )
    monkeypatch.setattr(
        page, "open_scex_connection",
        lambda *_args: (events.append("open") or conn, service.FeatureResolution("enabled_unverified", "ready", target())),
    )
    monkeypatch.setattr(
        page, "verify_feature_availability",
        lambda *_args: events.append("verify") or service.FeatureResolution("enabled_compatible", "ready", target()),
    )
    authoritative = [("ACME", "BANNER", "CURRENT")]
    monkeypatch.setattr(
        page, "fetch_authorized_combinations",
        lambda *_args: events.append("authoritative") or authoritative,
    )
    captured = {}

    def create(*args, **_kwargs):
        captured["eligible"] = args[5]
        events.append("mutate")
        return [{"county": "CURRENT", "status": "successful", "exception_id": "id", "detail": "ok"}]

    monkeypatch.setattr(page, "create_exclusions_for_counties", create)
    results = page._execute_creation_submission(
        "101", "admin@example.test", tenant(), "ACME", "BANNER", ["CURRENT"],
        "reason", date(2026, 12, 16), None,
    )
    assert results[0]["status"] == "successful"
    assert captured["eligible"] == authoritative
    assert events == ["admin", "open", "verify", "authoritative", "mutate"]
    assert conn.closes == 1


def test_creation_submission_fails_before_mutation_when_fresh_security_check_fails(service, monkeypatch):
    page = importlib.import_module("app_pages.supplier_county_exceptions_admin")
    calls = []
    monkeypatch.setattr(page, "_has_fresh_admin_access", lambda *_args: True)
    monkeypatch.setattr(
        page, "resolve_feature_target",
        lambda *_args: service.FeatureResolution("enabled_unverified", "ready", target()),
    )
    monkeypatch.setattr(
        page, "open_scex_connection",
        lambda *_args: (None, service.FeatureResolution("configured_unavailable", "connection rejected", target())),
    )
    monkeypatch.setattr(page, "create_exclusions_for_counties", lambda *_args, **_kwargs: calls.append(1))
    with pytest.raises(service.ExceptionValidationError, match="connection rejected"):
        page._execute_creation_submission(
            "101", "admin@example.test", tenant(), "ACME", "BANNER", ["NORTH"],
            "reason", date(2026, 12, 16), None,
        )
    assert calls == []


def test_creation_fragment_selection_path_contains_no_connection_or_query_work():
    source = (APP_ROOT / "app_pages" / "supplier_county_exceptions_admin.py").read_text(encoding="utf-8")
    fragment = source[source.index("@st.fragment"):source.index("def _render_supplier_county_exceptions", source.index("@st.fragment"))]
    selection_path = fragment[:fragment.index("if not submitted:")]
    assert "open_scex_connection" not in selection_path
    assert "fetch_authorized_combinations" not in selection_path
    assert "verify_feature_availability" not in selection_path
    assert "list_exceptions" not in selection_path
    assert "with st.form" in fragment and 'st.rerun(scope="app")' in fragment
    assert "current_context != expected_context" in fragment


def test_business_matching_effective_boundaries(service):
    today = date(2026, 12, 14)
    base = {"SUPPLIER_NORM": "ACME", "CHAIN_NORM": "BANNER", "COUNTY_NORM": "COUNTY", "IS_ACTIVE": True,
            "EFFECTIVE_START_DATE": today, "EFFECTIVE_END_DATE": today}
    assert not service.placement_is_eligible("Yes", " acme ", "banner", "county", [base], today)
    for key in ("supplier", "chain", "county"):
        args = {"supplier": "ACME", "chain": "BANNER", "county": "COUNTY"}; args[key] = "OTHER"
        assert service.placement_is_eligible("Yes", args["supplier"], args["chain"], args["county"], [base], today)
    assert service.placement_is_eligible("Yes", "ACME", "BANNER", "COUNTY", [{**base, "IS_ACTIVE": False}], today)


def test_future_expired_and_negative_supplier_county_do_not_create_false_exclusion(service):
    today = date(2026, 12, 14)
    base = {"SUPPLIER_NORM": "ACME", "CHAIN_NORM": "BANNER", "COUNTY_NORM": "COUNTY", "IS_ACTIVE": True}
    future = {**base, "EFFECTIVE_START_DATE": date(2026, 12, 15), "EFFECTIVE_END_DATE": None}
    expired = {**base, "EFFECTIVE_START_DATE": date(2026, 1, 1), "EFFECTIVE_END_DATE": date(2026, 12, 13)}
    assert service.placement_is_eligible("Yes", "ACME", "BANNER", "COUNTY", [future], today)
    assert service.placement_is_eligible("Yes", "ACME", "BANNER", "COUNTY", [expired], today)
    assert not service.placement_is_eligible("No", "ACME", "BANNER", "COUNTY", [], today)


def test_normalization_collapses_whitespace_consistently(service):
    assert service.normalize_key("  acme   beverage \t co ") == "ACME BEVERAGE CO"


def test_refresh_disabled_and_failed_refresh_are_honest(service, monkeypatch):
    cfg = authorize(service, monkeypatch)
    conn = Connection()
    with pytest.raises(service.ExceptionValidationError, match="disabled"):
        service.rebuild_current_gap_report(conn, "101", cfg)
    assert not any("PROCESS_GAP_REPORT" in sql for sql, _ in conn.statements)
    service.st.secrets["supplier_county_exceptions"]["report_refresh_enabled"] = True
    shared = Connection()
    conn = Connection(refresh_error=True)
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda _config: conn)
    with pytest.raises(RuntimeError, match="refresh failure"):
        service.rebuild_current_gap_report(shared, "101", cfg)
    assert conn.closes == 1 and conn.commits == 0
    assert sum(sql.startswith("CALL ") for sql, _ in conn.statements) == 1
    assert not any("PROCESS_GAP_REPORT" in sql for sql, _ in shared.statements)


def test_successful_refresh_uses_existing_no_argument_contract(service, monkeypatch):
    cfg = authorize(service, monkeypatch)
    service.st.secrets["supplier_county_exceptions"]["report_refresh_enabled"] = True
    shared = Connection()
    dedicated = Connection()
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda _config: dedicated)
    service.rebuild_current_gap_report(shared, "101", cfg)
    assert any(sql.strip() == "CALL ALPHA_DB.ALPHA_SCH.PROCESS_GAP_REPORT()" for sql, _ in dedicated.statements)
    assert dedicated.closes == 1
    assert not any("PROCESS_GAP_REPORT" in sql for sql, _ in shared.statements)


def test_installed_disabled_gap_refresh_uses_verified_primary_role_connection(service, monkeypatch):
    shared, dedicated = Connection(), Connection()
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda _config: dedicated)
    result = service.execute_gap_report(
        shared, "101", tenant(),
        {"enabled": False, "targets": [target(state="installed_disabled")]},
        "production",
    )
    assert result is None
    sql = [statement for statement, _ in dedicated.statements]
    assert sql[:2] == ["USE SECONDARY ROLES NONE", "SELECT CURRENT_SECONDARY_ROLES()"]
    assert sql[-1] == "CALL ALPHA_DB.ALPHA_SCH.PROCESS_GAP_REPORT()"
    assert dedicated.closes == 1 and shared.statements == []


def test_unregistered_gap_refresh_preserves_legacy_shared_connection_path(service, monkeypatch):
    shared, opens = Connection(), []
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda config: opens.append(config))
    service.execute_gap_report(shared, "202", tenant("beta", "202"), settings(target()), "production")
    assert [sql for sql, _ in shared.statements] == ["CALL PROCESS_GAP_REPORT()"]
    assert opens == [] and shared.closes == 0


def test_gap_resolution_diagnostics_are_sanitized(service, monkeypatch, caplog):
    shared = Connection()
    monkeypatch.setattr(service.st, "secrets", {
        "APP_ENV": "production",
        "supplier_county_exceptions": settings(target()),
        "private_key": "DO-NOT-LOG",
    })
    with caplog.at_level("INFO", logger=service.__name__):
        service.execute_gap_report(
            shared, "202", tenant("beta", "202"), settings(target()), "production"
        )
    message = next(record.message for record in caplog.records if "SCEX_GAP_RESOLUTION" in record.message)
    assert '"execution_path": "legacy_shared"' in message
    assert '"resolved_environment": "production"' in message
    assert '"tenant_id": "202"' in message
    assert "DO-NOT-LOG" not in message


def test_central_refresh_executor_propagates_authoritative_environment(service, monkeypatch):
    reports = importlib.import_module("utils.reports_utils")
    captured = {}
    cfg = tenant()
    monkeypatch.setattr(reports.st, "session_state", {"tenant_id": "101", "tenant_config": cfg})
    monkeypatch.setattr(reports.st, "secrets", AttrDict({
        "APP_ENV": "production",
        "supplier_county_exceptions": AttrDict(settings(target(state="installed_disabled"))),
    }))

    def execute(*args, **kwargs):
        captured["args"] = args
        captured["kwargs"] = kwargs
        return "ok"

    monkeypatch.setattr(reports, "execute_gap_report", execute)
    assert reports.build_gap_refresh_executor(Connection())() == "ok"
    assert captured["kwargs"]["environment_name"] == "production"
    assert captured["kwargs"]["proc_fqn"] == "ALPHA_DB.ALPHA_SCH.PROCESS_GAP_REPORT"


@pytest.mark.parametrize(
    "dedicated, message",
    [
        (Connection(identity=("ORG", "WRONG", "ALPHA_SRV", "ALPHA_SRV_ROLE", "ALPHA_WH", "ALPHA_DB", "ALPHA_SCH", "[]")), "identity"),
        (Connection(compatible=False), "incompatible"),
        (Connection(gap_execute_as="OWNER"), "incompatible"),
    ],
)
def test_installed_gap_refresh_fails_closed_without_shared_fallback(service, monkeypatch, dedicated, message):
    shared = Connection()
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda _config: dedicated)
    with pytest.raises(service.ExceptionValidationError, match=message):
        service.execute_gap_report(shared, "101", tenant(), settings(target()), "production")
    assert dedicated.closes == 1 and shared.statements == []
    assert not any(sql.startswith("CALL ") for sql, _ in dedicated.statements)


def test_gap_refresh_connection_initialization_failure_never_calls_or_retries(service, monkeypatch):
    attempts, dedicated = [], Connection(ignore_secondary_role_command=True)
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda _config: (attempts.append(1), dedicated)[1])
    with pytest.raises(service.ExceptionValidationError, match="could not be established"):
        service.execute_gap_report(Connection(), "101", tenant(), settings(target()), "production")
    assert attempts == [1] and dedicated.closes == 1
    assert not any(sql.startswith("CALL ") for sql, _ in dedicated.statements)


def test_known_installed_target_mismatch_never_falls_back_to_legacy_call(service, monkeypatch):
    shared, opens = Connection(), []
    mismatched = tenant(); mismatched["database"] = "WRONG_DB"
    monkeypatch.setattr(service, "connect_to_tenant_snowflake", lambda config: opens.append(config))
    with pytest.raises(service.ExceptionValidationError, match="does not match"):
        service.execute_gap_report(shared, "101", mismatched, settings(target()), "production")
    assert shared.statements == [] and opens == []


def test_admin_navigation_and_page_integration_are_in_assembled_source():
    core = (APP_ROOT / "chainlink_core.py").read_text(encoding="utf-8")
    page = (APP_ROOT / "app_pages" / "supplier_county_exceptions_admin.py").read_text(encoding="utf-8")
    assert '"🛡️  Supplier County Exceptions"' in core
    assert '"app_pages.supplier_county_exceptions_admin"' in core
    assert "_render_admin_tabs()" in core
    assert "verify_feature_availability" in page
    assert 'index=None' in page and 'st.rerun()' in page
    assert "Review change history" in page and "No active exclusions available to deactivate" in page
    assert "A nonempty business reason is required" in page
    assert "Confirm the exact selected exception" in page
    assert 'placeholder="Select a supplier"' in page
    assert 'placeholder="Select a chain / banner"' in page
    assert 'placeholder="Select one or more counties"' in page
    assert "st.multiselect(" in page and "index=None" in page
    assert "Reconcile creation outcomes" in page and "unattempted" in page.lower()
    assert 'disabled=not bool(supplier)' in page and 'disabled=not bool(chain)' in page


def test_all_active_gap_callers_are_wired_to_the_central_refresh_boundary():
    reports = (APP_ROOT / "utils" / "reports_utils.py").read_text(encoding="utf-8")
    snapshots = (APP_ROOT / "utils" / "gap_snapshot_pipeline.py").read_text(encoding="utf-8")
    task = (APP_ROOT / "nav" / "task_indicator.py").read_text(encoding="utf-8")
    email = (APP_ROOT / "app_pages" / "email_gap_report.py").read_text(encoding="utf-8")
    upload = (APP_ROOT / "utils" / "load_company_data_helpers.py").read_text(encoding="utf-8")
    assert "execute_gap_report" in reports and "refresh_executor=build_gap_refresh_executor(conn)" in reports
    assert "refresh_executor=refresh_executor" in snapshots
    assert "refresh_executor=build_gap_refresh_executor(conn)" in task
    assert "refresh_executor=build_gap_refresh_executor(conn)" in email
    assert "build_gap_refresh_executor(conn)()" in upload
    assert "resolve_application_environment" in reports
    assert "environment_name=environment" in reports
    core = (APP_ROOT / "chainlink_core.py").read_text(encoding="utf-8")
    assert "APP_ENV = resolve_application_environment(secrets=st.secrets)" in core


def test_sales_upload_commits_before_central_gap_refresh():
    source = (APP_ROOT / "utils" / "load_company_data_helpers.py").read_text(encoding="utf-8")
    commit = source.index("conn.commit()", source.index("def write_salesreport_to_snowflake"))
    refresh = source.index("_run_gap_report_refresh(conn)", commit)
    assert commit < refresh


def test_report_builder_uses_injected_refresh_then_reads_materialization(tmp_path, monkeypatch):
    builder = importlib.import_module("utils.gap_report_builder")
    conn, refreshed = Connection(), []
    output = tmp_path / "gap.xlsx"
    monkeypatch.setattr(builder.tempfile, "mkstemp", lambda **_kwargs: (os.open(output, os.O_CREAT), str(output)))
    monkeypatch.setattr(builder.pd.DataFrame, "to_excel", lambda self, path, index=False: Path(path).write_bytes(b"xlsx"))

    result = builder.create_gap_report(conn, refresh_executor=lambda: refreshed.append("complete"))

    assert refreshed == ["complete"]
    assert [sql for sql, _ in conn.statements] == ["SELECT * FROM GAP_REPORT "]
    assert result == str(output) and output.exists()


def test_report_builder_refresh_failure_stops_before_materialization_read(tmp_path, monkeypatch):
    builder = importlib.import_module("utils.gap_report_builder")
    conn = Connection()

    def fail():
        raise RuntimeError("refresh failed")

    with pytest.raises(RuntimeError, match="refresh failed"):
        builder.create_gap_report(conn, refresh_executor=fail)
    assert conn.statements == []


def phase(name): return (PHASES / name).read_text(encoding="utf-8")


def test_preflight_precedes_and_contains_no_database_mutation():
    text = phase("00_read_only_preflight.sql.tmpl").upper()
    for forbidden in ("CREATE TABLE", "CREATE ROLE", "GRANT ", "REVOKE ", "INSERT ", "UPDATE ", "DELETE ", "CALL "):
        assert forbidden not in text
    assert "EXISTING_PROCESS_GAP_REPORT_SHA256" in text and "TRUSTED_INVENTORY_SHA256" in text


def test_phase_order_and_partial_installation_controls():
    names = [item.name for item in sorted(PHASES.iterdir())]
    assert names == sorted(names)
    assert names[0].startswith("00_") and names[-1].startswith("09_")
    assert "IF NOT EXISTS" not in "\n".join(phase(name).upper() for name in names if name.endswith(".tmpl"))
    assert "CREATE OR REPLACE TABLE" not in "\n".join(phase(name).upper() for name in names if name.endswith(".tmpl"))


def test_gap_guard_fails_before_transaction_or_delete():
    text = phase("06_gap_procedure.sql.tmpl").upper()
    guard = text.index("CURRENT_SECONDARY_ROLES")
    begin = text.index("BEGIN TRANSACTION")
    delete = text.index("DELETE FROM GAP_REPORT_TMP")
    assert guard < begin < delete
    for token in ("CURRENT_ORGANIZATION_NAME", "CURRENT_ACCOUNT_NAME", "CURRENT_USER", "CURRENT_ROLE", "CURRENT_WAREHOUSE", "CURRENT_DATABASE", "CURRENT_SCHEMA"):
        assert token in text[:begin]
    assert "EXECUTE AS CALLER" in text and "PROCESS_GAP_REPORT()" in text


def test_gap_business_semantics_and_rollback_are_preserved():
    text = phase("06_gap_procedure.sql.tmpl").upper()
    for token in ("TO_VARCHAR(SR.UPC)", "C.CHAIN_NAME_NORM", "RS.CHAIN_NAME", "RS.STORE_NUMBER = G.STORE_NUMBER",
                  "SUPPLIER_COUNTY_EXCEPTION", "EFFECTIVE_START_DATE <= CURRENT_DATE()", "ROLLBACK"):
        assert token in text
    delete_one = text.index("SQLTEXT: `DELETE FROM GAP_REPORT_TMP`")
    insert_one = text.index("SQLTEXT: INSERT1")
    delete_two = text.index("SQLTEXT: `DELETE FROM GAP_REPORT_TMP2`")
    insert_two = text.index("SQLTEXT: INSERT2")
    assert delete_one < insert_one < delete_two < insert_two
    assert text.index("ROLLBACK", insert_two) > insert_two


def test_mutation_sql_preserves_mutex_tenant_exact_id_and_atomic_audit():
    text = phase("04_mutation_procedures.sql.tmpl").upper()
    assert text.count("UPDATE {{DATABASE}}.{{SCHEMA}}.SCEX_MUTATION_MUTEX") == 2
    assert "WHERE TENANT_ID = :P_TENANT_ID" in text
    assert "AND EXCEPTION_ID = :P_EXCEPTION_ID" in text
    assert text.count("SUPPLIER_COUNTY_EXCEPTION_AUDIT") == 2
    assert text.count("BEGIN TRANSACTION") == 2 and text.count("ROLLBACK") >= 4


def test_application_never_uses_direct_protected_table_dml():
    source = (APP_ROOT / "utils" / "supplier_county_exceptions.py").read_text(encoding="utf-8").upper()
    for fragment in ("INSERT INTO SUPPLIER_COUNTY_EXCEPTION", "UPDATE SUPPLIER_COUNTY_EXCEPTION", "DELETE FROM SUPPLIER_COUNTY_EXCEPTION"):
        assert fragment not in source
    assert "CALL SCEX_CREATE_EXCEPTION" in source and "CALL SCEX_DEACTIVATE_EXCEPTION" in source


def test_release_local_privilege_containment_and_actor_limitation_are_explicit():
    containment = phase("05_runtime_contract_and_containment.sql.tmpl").upper()
    mutations = phase("04_mutation_procedures.sql.tmpl")
    assert "REVOKE SELECT, INSERT, UPDATE, DELETE, TRUNCATE" in containment
    assert "FROM ROLE {{SUPPORT_ROLE}}" in containment
    assert "do not independently authenticate the human" in mutations


def test_no_historical_dev_literals_or_contradictory_no_replace_instruction():
    combined = "\n".join(item.read_text(encoding="utf-8") for item in PHASES.iterdir())
    for forbidden in ("DELTAPACIFIC", "SUMMITBEVERAGE", "9006", "0CD1E22024B3A8E30B291C5503C17D8B0A324994DA461492823097D1060D3770"):
        assert forbidden not in combined.upper()
    assert "does not replace PROCESS_GAP_REPORT" not in combined


def test_maintained_application_has_no_customer_specific_branch():
    combined = "\n".join((APP_ROOT / path).read_text(encoding="utf-8") for path in (
        "app_pages/supplier_county_exceptions_admin.py", "utils/supplier_county_exceptions.py"
    )).upper()
    assert "DELTAPACIFIC" not in combined and "SUMMITBEVERAGE" not in combined


def render_target(name="alpha", tenant_id="101"):
    p = name.upper()
    return {
        "tenant_id": tenant_id, "organization": "ORG", "account_name": f"{p}_ACCOUNT",
        "qualified_account": f"ORG-{p}_ACCOUNT", "database": f"{p}_DB", "schema": f"{p}_SCH",
        "service_user": f"{p}_SRV", "runtime_role": f"{p}_SRV_ROLE", "support_role": f"{p}_SUPPORT",
        "warehouse": f"{p}_WH", "installer_user": "RELEASE_INSTALLER", "installer_role": "ACCOUNTADMIN",
        "exclusive_materialization": True, "installation_version": "scex-rc2",
        "compatibility_contract_sha256": HASH, "existing_process_gap_report_sha256": "D" * 64,
        "existing_gap_view_sha256": "E" * 64, "trusted_inventory_sha256": "C" * 64,
        "isolation_evidence_id": f"isolation-{name}-001", "application_recovery_id": "app-recovery-001",
        "database_recovery_id": "db-recovery-001",
    }


def test_two_synthetic_targets_render_deterministically_without_placeholders(tmp_path):
    renderer = importlib.import_module("release_tools.render_scex_release")
    outputs = []
    for name, tenant_id in (("alpha", "101"), ("beta", "202")):
        target_path = tmp_path / f"{name}.json"
        target_path.write_text(json.dumps(render_target(name, tenant_id)), encoding="utf-8")
        out = tmp_path / f"{name}-out"
        first = renderer.render_directory(PHASES, target_path, out)
        second = renderer.render_directory(PHASES, target_path, out)
        assert first == second
        combined = "\n".join(item.read_text(encoding="utf-8") for item in out.iterdir() if item.suffix in {".sql", ".md"})
        assert "{{" not in combined and f"{name.upper()}_DB" in combined and f"'{tenant_id}'" in combined
        outputs.append(combined)
    assert "ALPHA_DB" not in outputs[1] and "BETA_DB" not in outputs[0]


def test_renderer_rejects_malformed_or_unproven_target(tmp_path):
    renderer = importlib.import_module("release_tools.render_scex_release")
    for field, value in (("database", "BAD;DROP"), ("exclusive_materialization", False), ("existing_gap_view_sha256", "bad")):
        raw = render_target(); raw[field] = value
        with pytest.raises(renderer.ReleaseRenderError):
            renderer.ReleaseTarget.from_mapping(raw)


def _fingerprint_manifest(verifier, root, path):
    entries = verifier.inventory(root, {path.name})
    aggregate = __import__("hashlib").sha256(verifier.canonical_lines(entries)).hexdigest().upper()
    data = {"excluded_files": [path.name], "files": entries, "aggregate_sha256": aggregate}
    path.write_text(json.dumps(data), encoding="utf-8")
    return data


def test_fingerprint_verifier_accepts_exact_inventory(tmp_path):
    verifier = importlib.import_module("release_tools.verify_release_fingerprint")
    (tmp_path / "a.txt").write_text("a", encoding="utf-8")
    manifest = tmp_path / "manifest.json"
    expected = _fingerprint_manifest(verifier, tmp_path, manifest)
    assert verifier.verify(tmp_path, manifest)["aggregate_sha256"] == expected["aggregate_sha256"]


@pytest.mark.parametrize("mutation", ["changed", "missing", "unexpected", "aggregate"])
def test_fingerprint_verifier_rejects_content_size_inventory_and_aggregate_changes(tmp_path, mutation):
    verifier = importlib.import_module("release_tools.verify_release_fingerprint")
    target_file = tmp_path / "a.txt"; target_file.write_text("a", encoding="utf-8")
    manifest = tmp_path / "manifest.json"; data = _fingerprint_manifest(verifier, tmp_path, manifest)
    if mutation == "changed": target_file.write_text("changed", encoding="utf-8")
    elif mutation == "missing": target_file.unlink()
    elif mutation == "unexpected": (tmp_path / "extra.txt").write_text("x", encoding="utf-8")
    else:
        data["aggregate_sha256"] = "F" * 64; manifest.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(verifier.FingerprintError):
        verifier.verify(tmp_path, manifest)


def test_fingerprint_verifier_rejects_duplicate_normalized_paths():
    verifier = importlib.import_module("release_tools.verify_release_fingerprint")
    entries = [{"path": "a\\b.txt", "sha256": HASH, "bytes": 1}, {"path": "a/b.txt", "sha256": HASH, "bytes": 1}]
    with pytest.raises(verifier.FingerprintError, match="Duplicate"):
        verifier.canonical_lines(entries)
