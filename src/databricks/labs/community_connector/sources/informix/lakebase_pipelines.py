"""The workspace API reads the connector makes: an update, a pipeline's updates, its events,
and the calling identity's name."""

from __future__ import annotations

import logging
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from databricks.labs.community_connector.sources.informix.lakebase_workspace import (
    LakebaseStateError,
    _workspace_credentials,
    _WorkspaceApi,
    capture_workspace_credentials,
)

_LOGGER = logging.getLogger(__name__)


def pipeline_update(pipeline_id: str, update_id: str) -> dict[str, Any] | None:
    # Docstring: The update as the pipelines API describes it, or None when it cannot be asked.
    #
    # Called on the driver while the pipeline module executes, with the credentials
    # captured there. Spark gives an update no setting that says whether it is a full
    # refresh; the API's ``full_refresh``, ``full_refresh_selection`` and ``cause`` do.
    # Never fatal: a caller that learns nothing must assume nothing.

    captured = capture_workspace_credentials()
    host, token = captured.get("host"), captured.get("token")
    if not host or not token:
        return None
    try:
        answer = _WorkspaceApi(host, token).request(
            "GET",
            f"/api/2.0/pipelines/{pipeline_id}/updates/{update_id}",
            deadline=time.monotonic() + 30,
        )
    except Exception:
        _LOGGER.debug("Cannot read pipeline update %s", update_id, exc_info=True)
        return None
    update = (answer or {}).get("update")
    return update if isinstance(update, dict) else None


def pipeline_updates(pipeline_id: str, pages: int = 3) -> list[dict[str, Any]] | None:
    # Docstring: The pipeline's updates, newest first, up to ``pages`` pages of 100, as the
    # pipelines API lists them, or None when it cannot be asked. As pipeline_update: on the
    # driver, never fatal.

    captured = capture_workspace_credentials()
    host, token = captured.get("host"), captured.get("token")
    if not host or not token:
        return None
    updates: list[dict[str, Any]] = []
    page_token = None
    try:
        for _ in range(pages):
            query = "max_results=100" + (
                f"&page_token={urllib.parse.quote(str(page_token), safe='')}" if page_token else ""
            )
            answer = _WorkspaceApi(host, token).request(
                "GET",
                f"/api/2.0/pipelines/{pipeline_id}/updates?{query}",
                deadline=time.monotonic() + 30,
            )
            updates += [u for u in (answer or {}).get("updates") or () if isinstance(u, dict)]
            page_token = (answer or {}).get("next_page_token")
            if not page_token:
                break
    except Exception:
        _LOGGER.debug("Cannot list the updates of pipeline %s", pipeline_id, exc_info=True)
        return None
    return updates


def pipeline_events(pipeline_id: str, since: str, pages: int = 3) -> list[dict[str, Any]] | None:
    # Docstring: The pipeline's events from ``since`` (an ISO timestamp) on, oldest first, up
    # to ``pages`` pages of 100, or None when the API cannot be asked. As pipeline_update.

    captured = capture_workspace_credentials()
    host, token = captured.get("host"), captured.get("token")
    if not host or not token:
        return None
    first = {"max_results": "100", "order_by": "timestamp asc", "filter": f"timestamp >= '{since}'"}
    query = urllib.parse.urlencode(first)
    events: list[dict[str, Any]] = []
    try:
        for _ in range(pages):
            answer = _WorkspaceApi(host, token).request(
                "GET",
                f"/api/2.0/pipelines/{pipeline_id}/events?{query}",
                deadline=time.monotonic() + 30,
            )
            events += [e for e in (answer or {}).get("events") or () if isinstance(e, dict)]
            page_token = (answer or {}).get("next_page_token")
            if not page_token:
                break
            # A page token goes alone: the API refuses it beside the filter and the order.
            query = urllib.parse.urlencode({"max_results": "100", "page_token": page_token})
    except Exception:
        _LOGGER.debug("Cannot list the events of pipeline %s", pipeline_id, exc_info=True)
        return None
    return events


def _current_user_from_captured_credential(
    options: dict[str, str], deadline: float | None = None
) -> str:
    # Docstring: Return the calling identity's user name, or "" if it cannot be resolved.
    #
    # A service principal has no ``userName``, so ``id`` is accepted as the
    # fallback: for one, that is the client id the Postgres role is named after.

    try:
        host, token = _workspace_credentials(options)
        response = _WorkspaceApi(host, token).request(
            "GET", "/api/2.0/preview/scim/v2/Me", tolerate_missing=True, deadline=deadline
        )
    except Exception:
        _LOGGER.debug("Could not resolve the calling identity from the workspace", exc_info=True)
        return ""
    body = response or {}
    # A service principal has no userName: its OAuth role in Lakebase is its application
    # id, not the numeric id SCIM gives it.
    return str(body.get("userName") or body.get("applicationId") or body.get("id") or "").strip()


def _default_user(options: dict[str, str], deadline: float | None = None) -> str:
    # Docstring: Resolve the provisioning role name, which is the caller's own identity.
    #
    # The last two resolutions exist because the process that needs this name has
    # no ambient identity: ``WorkspaceClient()`` cannot be constructed there, so
    # asking the SDK who we are is not an option. Instead the driver's captured
    # credential is used to *ask the control plane*, which works from anywhere,
    # with the SDK kept only for the non-pipeline case.

    explicit = options.get("lakebase.admin_user", "").strip()
    if explicit:
        return explicit
    if (options.get("lakebase.workspace.token") or "").strip():
        # The admin's credential is minted through this token, so the role is its identity's:
        # taken from DATABRICKS_CLIENT_ID, another principal's, the login failed. So did the
        # ambient identity's, where this one could not be asked.
        identity = _current_user_from_captured_credential(options, deadline)
        if identity:
            return identity
        raise LakebaseStateError(
            "Cannot determine the Lakebase provisioning role of lakebase.workspace.token's "
            "identity; set lakebase.admin_user"
        )
    client_id = os.environ.get("DATABRICKS_CLIENT_ID", "").strip()
    if client_id:
        return client_id
    identity = _current_user_from_captured_credential(options, deadline)
    if identity:
        return identity
    try:
        from databricks.sdk import WorkspaceClient  # noqa: PLC0415

        user_name = WorkspaceClient().current_user.me().user_name
    except Exception as error:  # pragma: no cover - depends on runtime
        raise LakebaseStateError(
            "Cannot determine the Lakebase provisioning role; set lakebase.admin_user"
        ) from error
    if not user_name:
        # A service principal can have none: taken as given, the role name was None.
        raise LakebaseStateError(
            "Cannot determine the Lakebase provisioning role; set lakebase.admin_user"
        )
    return user_name
