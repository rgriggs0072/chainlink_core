"""Admin interface for tenant-scoped Supplier County exclusions.

Creation is deliberately supplier -> chain -> one-or-more counties. The UI
validates the complete proposal before invoking the existing single-county
procedure once per county. Confirmed successes are preserved; a generic call
failure is treated as uncertain, stops the batch, and blocks retry until a
fresh exception record plus CREATED audit event reconciles the outcome.

Eligible choices are session- and tenant-scoped presentation data. Dependent
widgets run in a fragment without a database connection. Submission opens a
fresh primary-role-only connection and revalidates authorization, identity,
installation compatibility, and authoritative combinations before mutation.
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from utils.auth_utils import is_admin_user
from utils.supplier_county_exceptions import (
    ExceptionValidationError,
    create_exclusions_for_counties,
    deactivate_exclusion,
    fetch_authorized_combinations,
    get_exception_history,
    open_scex_connection,
    resolve_feature_target,
    verify_feature_availability,
    list_exceptions,
    normalize_key,
    rebuild_current_gap_report,
)


_CREATION_FIELDS = (
    "supplier", "chain", "counties", "reason", "effective_start",
    "has_end_date", "effective_end",
)


_ADMIN_CONTEXT_KEYS = (
    "tenant_id",
    "account",
    "database",
    "schema",
    "role",
    "snowflake_user",
)


def _configured_feature_target(tenant_id: str, tenant_config: dict):
    """Resolve only server-owned configuration; never query unmigrated targets."""
    settings = st.secrets.get("supplier_county_exceptions", {})
    return resolve_feature_target(tenant_id, tenant_config, settings)


def _has_fresh_admin_access(tenant_id: str, actor_email: str, tenant_config: dict) -> bool:
    """Verify the active session and refresh tenant-scoped Administrator authority."""
    context = st.session_state
    if context.get("authentication_status") is not True or context.get("authenticated") is not True:
        return False
    session_email = str(context.get("user_email") or "").strip().lower()
    session_tenant = str(context.get("tenant_id") or "").strip()
    session_config = context.get("tenant_config")
    if (
        not session_email
        or session_email != str(actor_email or "").strip().lower()
        or not session_tenant
        or session_tenant != str(tenant_id or "").strip()
        or not isinstance(session_config, dict)
    ):
        return False
    if any(
        str(tenant_config.get(key, "")).strip().upper()
        != str(session_config.get(key, "")).strip().upper()
        for key in _ADMIN_CONTEXT_KEYS
    ):
        return False
    try:
        return bool(is_admin_user(session_email, session_tenant))
    except Exception:
        return False


def _deactivation_widget_keys(tenant_id: str, exception_id: str) -> tuple[str, str]:
    suffix = f"{tenant_id}_{exception_id}"
    return (
        f"supplier_county_exception_deactivation_reason_{suffix}",
        f"supplier_county_exception_deactivation_confirm_{suffix}",
    )


def _clear_deactivation_pending(tenant_id: str, exception_id: str | None) -> None:
    if not exception_id:
        return
    for key in _deactivation_widget_keys(tenant_id, exception_id):
        st.session_state.pop(key, None)


def _sync_deactivation_context(tenant_id: str, exception_id: str | None) -> None:
    """Clear pending approval whenever its exact target changes."""
    context_key = f"supplier_county_exception_deactivation_context_{tenant_id}"
    current = str(exception_id or "")
    previous = st.session_state.get(context_key)
    if previous != current:
        if isinstance(previous, str) and previous:
            _clear_deactivation_pending(tenant_id, previous)
        _clear_deactivation_pending(tenant_id, exception_id)
        st.session_state[context_key] = current


def _format_effective_date(value) -> str:
    return str(value) if value is not None else "Open-ended"


def _deactivation_label(row: dict) -> str:
    return (
        f"{row.get('SUPPLIER') or ''} / {row.get('CHAIN_NAME') or ''} / "
        f"{row.get('COUNTY') or ''} | "
        f"{_format_effective_date(row.get('EFFECTIVE_START_DATE'))} → "
        f"{_format_effective_date(row.get('EFFECTIVE_END_DATE'))} | "
        f"{str(row.get('EXCEPTION_ID') or '')[:8]}"
    )


def _refresh_guidance(settings: dict) -> str:
    if settings.get("report_refresh_enabled", False):
        return "Generate or rebuild the current Gap Report after this exception change."
    return (
        "Administrator rebuild is disabled by configuration. "
        "Generate the current report through the Gap Report page."
    )


def _creation_key(tenant_id: str, field: str) -> str:
    return f"supplier_county_exception_create_{field}_{tenant_id}"


def _clear_creation_dependents(tenant_id: str, *fields: str) -> None:
    for field in fields:
        st.session_state.pop(_creation_key(tenant_id, field), None)


def _supplier_changed(tenant_id: str) -> None:
    _clear_creation_dependents(tenant_id, "chain", "counties")


def _chain_changed(tenant_id: str) -> None:
    _clear_creation_dependents(tenant_id, "counties")


def _reset_creation_form(tenant_id: str) -> None:
    _clear_creation_dependents(tenant_id, *_CREATION_FIELDS)


def _creation_result_table(results: list[dict]) -> pd.DataFrame:
    return pd.DataFrame([{
        "County": item.get("county", ""),
        "Outcome": item.get("status", "").title(),
        "Exception ID": item.get("exception_id", ""),
        "Detail": item.get("detail", ""),
    } for item in results])


def _row_matches_creation(row: dict, request: dict, county: str) -> bool:
    return (
        normalize_key(str(row.get("SUPPLIER") or "")) == normalize_key(request["supplier"])
        and normalize_key(str(row.get("CHAIN_NAME") or "")) == normalize_key(request["chain"])
        and normalize_key(str(row.get("COUNTY") or "")) == normalize_key(county)
        and row.get("EFFECTIVE_START_DATE") == request["effective_start"]
        and row.get("EFFECTIVE_END_DATE") == request["effective_end"]
        and str(row.get("REASON") or "").strip() == request["reason"]
        and str(row.get("CREATED_BY") or "").strip().lower() == request["actor_email"].lower()
    )


def _reconcile_creation_results(
    conn, tenant_id: str, request: dict, results: list[dict], rows: list[dict]
) -> list[dict]:
    """Reconcile only uncertain calls against record and CREATED audit evidence."""
    reconciled = [dict(item) for item in results]
    for item in reconciled:
        if item.get("status") != "uncertain":
            continue
        matches = [row for row in rows if _row_matches_creation(row, request, item["county"])]
        confirmed = []
        for row in matches:
            exception_id = str(row.get("EXCEPTION_ID") or "")
            history = get_exception_history(conn, tenant_id, exception_id)
            if any(
                str(event.get("EVENT_TYPE") or "").upper() == "CREATED"
                and str(event.get("ACTOR_EMAIL") or "").strip().lower() == request["actor_email"].lower()
                and str(event.get("REASON") or "").strip() == request["reason"]
                for event in history
            ):
                confirmed.append(exception_id)
        if len(confirmed) == 1:
            item.update(status="successful", exception_id=confirmed[0], detail="CREATED confirmed during reconciliation.")
        elif not confirmed:
            item.update(status="failed", detail="No matching record and CREATED audit event were found during reconciliation.")
        else:
            item["detail"] = "Multiple matching records prevent a reliable outcome determination."
    return reconciled


def _presentation_cache_key(tenant_id: str) -> str:
    return f"supplier_county_exception_presentation_{tenant_id}"


def _presentation_context(
    tenant_id: str, actor_email: str, tenant_config: dict, target: dict
) -> tuple:
    """Scope cached choices to authentication, tenant and deployment identity."""
    session = st.session_state
    return (
        session.get("authentication_status") is True,
        session.get("authenticated") is True,
        id(session.get("conn")),
        str(actor_email or "").strip().lower(),
        str(tenant_id or "").strip(),
        *(str(tenant_config.get(key) or "").strip().upper() for key in _ADMIN_CONTEXT_KEYS),
        str(tenant_config.get("warehouse") or "").strip().upper(),
        str(target.get("environment") or "").strip().lower(),
        str(target.get("state") or "").strip().lower(),
        str(target.get("installation_version") or ""),
        str(target.get("compatibility_contract_sha256") or "").upper(),
        str(target.get("rendered_migration_sha256") or "").upper(),
    )


def _presentation_combinations(
    conn, tenant_id: str, actor_email: str, tenant_config: dict, target: dict
) -> list[tuple[str, str, str]]:
    """Load eligible choices once per authenticated, tenant-scoped context."""
    key = _presentation_cache_key(tenant_id)
    context = _presentation_context(tenant_id, actor_email, tenant_config, target)
    cached = st.session_state.get(key)
    if isinstance(cached, dict) and cached.get("context") == context:
        return list(cached.get("combinations") or [])
    combinations = fetch_authorized_combinations(conn, tenant_id)
    st.session_state[key] = {"context": context, "combinations": list(combinations)}
    return combinations


def _execute_creation_submission(
    tenant_id: str,
    actor_email: str,
    tenant_config: dict,
    supplier: str,
    chain: str,
    counties: list[str],
    reason: str,
    effective_start,
    effective_end,
) -> list[dict[str, str]]:
    """Re-establish all security and authoritative evidence before mutation."""
    if not _has_fresh_admin_access(tenant_id, actor_email, tenant_config):
        raise ExceptionValidationError("An active, unlocked tenant Administrator is required.")
    settings = st.secrets.get("supplier_county_exceptions", {})
    configured = resolve_feature_target(tenant_id, tenant_config, settings)
    if configured.status != "enabled_unverified":
        raise ExceptionValidationError(configured.message)
    mutation_conn = None
    try:
        mutation_conn, initialized = open_scex_connection(
            tenant_id, tenant_config, settings
        )
        if mutation_conn is None:
            raise ExceptionValidationError(initialized.message)
        verified = verify_feature_availability(
            mutation_conn, tenant_id, tenant_config, settings
        )
        if not verified.enabled:
            raise ExceptionValidationError(verified.message)
        authoritative = fetch_authorized_combinations(mutation_conn, tenant_id)
        return create_exclusions_for_counties(
            mutation_conn, tenant_id, supplier, chain, counties, authoritative,
            reason, actor_email, effective_start, effective_end,
            tenant_config=tenant_config,
        )
    finally:
        if mutation_conn is not None:
            try:
                mutation_conn.close()
            except Exception:
                pass


@st.fragment
def _render_creation_fragment(
    tenant_id: str,
    actor_email: str,
    tenant_config: dict,
    combinations: list[tuple[str, str, str]],
    settings,
    expected_context: tuple,
) -> None:
    """Render responsive choices without retaining or querying a connection."""
    creation_flash_key = f"supplier_county_exception_creation_results_{tenant_id}"
    pending_key = f"supplier_county_exception_creation_pending_{tenant_id}"
    reset_key = f"supplier_county_exception_creation_reset_{tenant_id}"
    current_feature = _configured_feature_target(tenant_id, tenant_config)
    current_context = _presentation_context(
        tenant_id, actor_email, tenant_config, current_feature.target or {}
    )
    if current_feature.status != "enabled_unverified" or current_context != expected_context:
        st.session_state.pop(_presentation_cache_key(tenant_id), None)
        _reset_creation_form(tenant_id)
        st.rerun(scope="app")
    if st.button(
        "Refresh eligible combinations", key=f"refresh_scex_combinations_{tenant_id}"
    ):
        st.session_state.pop(_presentation_cache_key(tenant_id), None)
        st.rerun(scope="app")

    available_df = pd.DataFrame(
        combinations, columns=["SUPPLIER", "CHAIN_NAME", "COUNTY"]
    )
    suppliers = sorted(available_df["SUPPLIER"].unique(), key=str.upper) if not available_df.empty else []
    supplier = st.selectbox(
        "Supplier", suppliers, index=None, placeholder="Select a supplier",
        key=_creation_key(tenant_id, "supplier"),
        on_change=_supplier_changed, args=(tenant_id,),
    )
    supplier_rows = available_df[available_df["SUPPLIER"] == supplier] if supplier else available_df.iloc[0:0]
    chains = sorted(supplier_rows["CHAIN_NAME"].unique(), key=str.upper) if supplier else []
    chain = st.selectbox(
        "Chain / banner", chains, index=None, placeholder="Select a chain / banner",
        disabled=not bool(supplier), key=_creation_key(tenant_id, "chain"),
        on_change=_chain_changed, args=(tenant_id,),
    )
    counties = sorted(
        supplier_rows[supplier_rows["CHAIN_NAME"] == chain]["COUNTY"].unique(), key=str.upper,
    ) if chain else []
    selected_counties = st.multiselect(
        "Counties", counties, default=[], placeholder="Select one or more counties",
        disabled=not bool(chain), key=_creation_key(tenant_id, "counties"),
    )
    st.caption(f"Selected counties: {len(selected_counties)}")

    with st.form(f"supplier_county_exception_add_form_{tenant_id}"):
        reason = st.text_area(
            "Business reason", max_chars=1000, key=_creation_key(tenant_id, "reason")
        )
        effective_start = st.date_input(
            "Effective from", key=_creation_key(tenant_id, "effective_start")
        )
        has_end_date = st.checkbox(
            "Set an effective end date", key=_creation_key(tenant_id, "has_end_date")
        )
        effective_end_value = st.date_input(
            "Effective through (used only when the checkbox is selected)",
            key=_creation_key(tenant_id, "effective_end"),
        )
        submitted = st.form_submit_button(
            "Add exclusion", type="primary",
            disabled=not bool(supplier and chain and selected_counties),
        )

    if not submitted:
        return
    effective_end = effective_end_value if has_end_date else None
    request = {
        "supplier": supplier, "chain": chain, "counties": list(selected_counties),
        "reason": reason.strip(), "actor_email": actor_email,
        "effective_start": effective_start, "effective_end": effective_end,
    }
    try:
        results = _execute_creation_submission(
            tenant_id, actor_email, tenant_config, supplier, chain,
            list(selected_counties), reason, effective_start, effective_end,
        )
        successes = [item for item in results if item["status"] == "successful"]
        if any(item["status"] == "uncertain" for item in results):
            st.session_state[pending_key] = {"request": request, "results": results}
            if successes:
                st.session_state[f"supplier_county_exception_refresh_{tenant_id}"] = True
        else:
            if successes:
                st.session_state[f"supplier_county_exception_refresh_{tenant_id}"] = True
                st.session_state[reset_key] = True
            st.session_state[creation_flash_key] = {
                "message": (
                    f"Created {len(successes)} of {len(results)} county exclusions. "
                    f"{_refresh_guidance(settings)}"
                ),
                "results": results,
            }
        st.rerun(scope="app")
    except ExceptionValidationError as exc:
        st.error(str(exc))


def _render_supplier_county_exceptions(conn, tenant_id: str, actor_email: str, tenant_config: dict) -> None:
    # Load the existing Supplier-County Exclusions settings.
    # Keep report refresh disabled unless explicitly configured.
    settings = st.secrets.get("supplier_county_exceptions", {})
    deactivation_flash_key = f"supplier_county_exception_deactivation_success_{tenant_id}"
    st.markdown("# Supplier County Exceptions")
    st.caption(
        "Exclusions only. They narrow an existing Supplier County Yes and do not change "
        "Distribution Grid, Supplier County, archives, or historical snapshots."
    )
    if not _has_fresh_admin_access(tenant_id, actor_email, tenant_config):
        st.error("An active, unlocked tenant Administrator is required to view or change exclusions.")
        return
    feature = _configured_feature_target(tenant_id, tenant_config)
    if feature.status == "unmigrated":
        st.info(
            "Supplier County Exceptions are not available for this tenant. "
            "Other application functions remain available."
        )
        return
    if feature.status == "installed_disabled":
        st.info("Supplier County Exceptions are installed but not enabled for this tenant.")
        return
    if feature.status != "enabled_unverified":
        st.error(f"Supplier County Exceptions are unavailable: {feature.message}")
        return
    if conn is None:
        st.error("Tenant Snowflake connection is unavailable; no exception changes can be made.")
        return
    verified = verify_feature_availability(conn, tenant_id, tenant_config, settings)
    if not verified.enabled:
        st.error(f"Supplier County Exceptions are unavailable: {verified.message}")
        return

    try:
        combinations = _presentation_combinations(
            conn, tenant_id, actor_email, tenant_config, verified.target or {}
        )
        rows = list_exceptions(conn, tenant_id)
    except Exception:
        st.error("Supplier County Exceptions could not be loaded. Confirm the tenant installation or contact support.")
        return

    deactivation_message = st.session_state.pop(deactivation_flash_key, None)
    if deactivation_message:
        st.success(deactivation_message)

    creation_flash_key = f"supplier_county_exception_creation_results_{tenant_id}"
    pending_key = f"supplier_county_exception_creation_pending_{tenant_id}"
    reset_key = f"supplier_county_exception_creation_reset_{tenant_id}"
    if st.session_state.pop(reset_key, False):
        _reset_creation_form(tenant_id)
    flashed = st.session_state.pop(creation_flash_key, None)
    if flashed:
        st.success(flashed["message"])
        st.dataframe(_creation_result_table(flashed["results"]), width="stretch", hide_index=True)

    pending = st.session_state.get(pending_key)
    if pending:
        st.warning(
            "A county mutation has an uncertain outcome. New creation is blocked until reconciliation; "
            "no automatic retry or compensating deactivation will occur."
        )
        st.dataframe(_creation_result_table(pending["results"]), width="stretch", hide_index=True)
        if st.button("Reconcile creation outcomes", key=f"reconcile_scex_creation_{tenant_id}"):
            try:
                fresh_rows = list_exceptions(conn, tenant_id)
                reconciled = _reconcile_creation_results(
                    conn, tenant_id, pending["request"], pending["results"], fresh_rows
                )
                if any(item["status"] == "uncertain" for item in reconciled):
                    pending["results"] = reconciled
                    st.session_state[pending_key] = pending
                    st.error("Reconciliation remains ambiguous. Contact support before any retry.")
                else:
                    st.session_state.pop(pending_key, None)
                    st.session_state[creation_flash_key] = {
                        "message": "Creation outcomes reconciled. Unattempted counties require a new deliberate submission.",
                        "results": reconciled,
                    }
                    if any(item["status"] == "successful" for item in reconciled):
                        st.session_state[f"supplier_county_exception_refresh_{tenant_id}"] = True
                    st.session_state[reset_key] = True
                    st.rerun()
            except Exception:
                st.error("Reconciliation could not be completed. No retry was attempted; contact support.")

    if combinations and not pending:
        _render_creation_fragment(
            tenant_id, actor_email, tenant_config, combinations, settings,
            _presentation_context(
                tenant_id, actor_email, tenant_config, verified.target or {}
            ),
        )
    else:
        if not pending:
            st.info("No Supplier County Yes / chain / county combinations are available for this tenant.")

    st.markdown("## Existing exclusions and change history")
    col1, col2 = st.columns(2)
    with col1:
        status_filter = st.selectbox(
            "Status", ["All", "Active", "Inactive"],
            key=f"supplier_county_exception_history_status_{tenant_id}",
        )
    with col2:
        search = st.text_input(
            "Filter supplier, chain, or county",
            key=f"supplier_county_exception_history_search_{tenant_id}",
        )
    filtered_rows = [
        row for row in rows
        if (status_filter == "All"
            or (status_filter == "Active" and row["IS_ACTIVE"])
            or (status_filter == "Inactive" and not row["IS_ACTIVE"]))
        and (not search.strip() or search.strip().upper() in " ".join(
            str(row.get(key) or "") for key in ("SUPPLIER", "CHAIN_NAME", "COUNTY")
        ).upper())
    ]
    if filtered_rows:
        st.dataframe(pd.DataFrame(filtered_rows), width="stretch", hide_index=True)
        history_id = st.selectbox(
            "Review change history",
            [row["EXCEPTION_ID"] for row in filtered_rows],
            format_func=lambda value: next(
                f"{row['SUPPLIER']} / {row['CHAIN_NAME']} / {row['COUNTY']} ({value[:8]})"
                for row in filtered_rows if row["EXCEPTION_ID"] == value
            ),
            key=f"supplier_county_exception_history_selection_{tenant_id}",
        )
        history = get_exception_history(conn, tenant_id, history_id)
        if history:
            st.dataframe(pd.DataFrame(history), width="stretch", hide_index=True)
    else:
        st.info("No exclusions match the selected history filters.")

    st.markdown("## Deactivate one active exclusion")
    active_rows = [row for row in rows if bool(row.get("IS_ACTIVE"))]
    active_ids = [str(row["EXCEPTION_ID"]) for row in active_rows]
    selection_key = f"supplier_county_exception_deactivation_selection_{tenant_id}"
    previous_selection = st.session_state.get(selection_key)
    if previous_selection and previous_selection not in active_ids:
        _clear_deactivation_pending(tenant_id, previous_selection)
        st.session_state[selection_key] = None

    if active_rows:
        selected_id = st.selectbox(
            "Select an active exception to deactivate",
            active_ids,
            index=None,
            placeholder="Select one active exception",
            format_func=lambda value: next(
                _deactivation_label(row) for row in active_rows
                if str(row["EXCEPTION_ID"]) == value
            ),
            key=selection_key,
        )
        _sync_deactivation_context(tenant_id, selected_id)
        selected_row = next(
            (row for row in active_rows if str(row["EXCEPTION_ID"]) == str(selected_id)),
            None,
        )
        if selected_row is not None:
            exact_target = {
                "SUPPLIER": selected_row.get("SUPPLIER"),
                "CHAIN_NAME": selected_row.get("CHAIN_NAME"),
                "COUNTY": selected_row.get("COUNTY"),
                "EFFECTIVE_START_DATE": selected_row.get("EFFECTIVE_START_DATE"),
                "EFFECTIVE_END_DATE": selected_row.get("EFFECTIVE_END_DATE"),
                "IS_ACTIVE": bool(selected_row.get("IS_ACTIVE")),
                "EXCEPTION_ID": str(selected_row.get("EXCEPTION_ID")),
            }
            st.dataframe(pd.DataFrame([exact_target]), width="stretch", hide_index=True)
            reason_key, confirmation_key = _deactivation_widget_keys(tenant_id, selected_id)
            with st.form(
                f"supplier_county_exception_deactivate_{tenant_id}_{selected_id}",
                clear_on_submit=False,
            ):
                end_reason = st.text_area(
                    "Reason for deactivation", max_chars=1000, key=reason_key,
                )
                confirmed = st.checkbox(
                    f"Confirm deactivation of exception {selected_id}",
                    key=confirmation_key,
                )
                end_submitted = st.form_submit_button("Deactivate selected exclusion")
            if end_submitted:
                if not bool(selected_row.get("IS_ACTIVE")):
                    st.error("The selected exception is no longer active. Refresh and choose an active exception.")
                elif not (end_reason or "").strip():
                    st.error("A nonempty business reason is required before deactivation.")
                elif not confirmed:
                    st.error("Confirm the exact selected exception before deactivation.")
                else:
                    try:
                        deactivate_exclusion(
                            conn, tenant_id, selected_id, actor_email, end_reason,
                            tenant_config=tenant_config,
                        )
                        st.session_state[f"supplier_county_exception_refresh_{tenant_id}"] = True
                        st.session_state[deactivation_flash_key] = (
                            f"Exclusion deactivated. {_refresh_guidance(settings)}"
                        )
                        st.rerun()
                    except ExceptionValidationError as exc:
                        st.error(str(exc))
                    except Exception:
                        st.error("Exclusion was not deactivated. No change was confirmed; contact support if this continues.")
    else:
        _sync_deactivation_context(tenant_id, None)
        st.info("No active exclusions available to deactivate")

    refresh_key = f"supplier_county_exception_refresh_{tenant_id}"
    if st.session_state.get(refresh_key):
        st.warning("The current Gap Report is stale. Historical snapshots and archives are not rebuilt.")
        refresh_enabled = bool(settings.get("report_refresh_enabled", False))
        if not refresh_enabled:
            st.info(_refresh_guidance(settings))
        elif st.button("Rebuild current Gap Report", key=f"supplier_county_exception_rebuild_{tenant_id}"):
            try:
                rebuild_current_gap_report(conn, tenant_id, tenant_config)
                st.session_state[refresh_key] = False
                st.success("Current Gap Report rebuilt. Historical snapshots and archives were not changed.")
            except ExceptionValidationError as exc:
                st.error(str(exc))
            except Exception:
                conn.rollback()
                st.error("Gap Report refresh failed. No success was confirmed; contact support before retrying.")


def render_supplier_county_exceptions(conn, tenant_id: str, actor_email: str, tenant_config: dict) -> None:
    """Render SCEX on a dedicated primary-role-only Snowflake session."""
    feature = _configured_feature_target(tenant_id, tenant_config)
    if not _has_fresh_admin_access(tenant_id, actor_email, tenant_config) or feature.status != "enabled_unverified":
        _render_supplier_county_exceptions(conn, tenant_id, actor_email, tenant_config)
        return

    settings = st.secrets.get("supplier_county_exceptions", {})
    scex_conn, initialized = open_scex_connection(tenant_id, tenant_config, settings)
    if scex_conn is None:
        st.error(f"Supplier County Exceptions are unavailable: {initialized.message}")
        return
    try:
        _render_supplier_county_exceptions(scex_conn, tenant_id, actor_email, tenant_config)
    finally:
        try:
            scex_conn.close()
        except Exception:
            pass


def render() -> None:
    """Render the dedicated, tenant-scoped Administrator workspace."""
    render_supplier_county_exceptions(
        conn=st.session_state.get("conn"),
        tenant_id=str(st.session_state.get("tenant_id") or ""),
        actor_email=str(st.session_state.get("user_email") or ""),
        tenant_config=st.session_state.get("tenant_config") or {},
    )
