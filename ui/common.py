import json
from typing import Any

import requests
import streamlit as st

# Indexing and other long-running jobs can legitimately run for hours, so
# requests that trigger backend work stay open long enough to see them through.
LONG_REQUEST_TIMEOUT = 60 * 60 * 24  # 24h


# The API sends the pid of a request's task in this header, long before the result.
PID_HEADER = "X-Siesta-PID"


def _request(method: str, endpoint: str, base_url: str, **kwargs) -> requests.Response:
    """Send a request and wait for its result. If the connection is lost in between, the error
    names the task, which keeps running and whose result can still be retrieved."""
    url = f"{base_url.rstrip('/')}/{endpoint.lstrip('/')}"
    response = requests.request(method, url, timeout=LONG_REQUEST_TIMEOUT, stream=True, **kwargs)
    try:
        response.content  # reads the body
    except requests.RequestException as error:
        pid = response.headers.get(PID_HEADER)
        if pid is None:
            raise
        raise ConnectionError(
            f"Lost the connection while waiting for task {pid}. It keeps running unless Siesta was stopped; "
            f"get its result from {base_url.rstrip('/')}/tasks/retrieve?pid={pid}"
        ) from error
    return response


def _parse(response: requests.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return {
            "status_code": response.status_code,
            "text": response.text,
        }


def api_post(endpoint: str, base_url: str, payload: dict | None = None, files: dict | None = None) -> Any:
    body = {"data": payload or {}, "files": files} if files else {"json": payload or {}}
    try:
        return _parse(_request("POST", endpoint, base_url, **body))
    except Exception as error:
        return {"error": str(error)}


def api_post_binary(endpoint: str, base_url: str, payload: dict | None = None) -> bytes | None:
    """Like api_post, but returns raw response bytes instead of parsing as JSON/text.

    Use for binary downloads (e.g. PNG images): api_post's fallback decodes the
    response as text on a non-JSON body, which corrupts binary content.
    """
    try:
        response = _request("POST", endpoint, base_url, json=payload or {})
        response.raise_for_status()
        # The status was sent before the task had finished, so ask the task how it ended
        task = api_get("tasks/inspect", base_url, params={"pid": response.headers.get(PID_HEADER, "")})
        if task.get("state") != "completed":
            raise RuntimeError(task.get("error") or task.get("message") or f"task {task.get('state')}")
        return response.content
    except Exception as error:
        st.error(f"Request failed: {error}")
        return None


def api_get(endpoint: str, base_url: str, params: dict | None = None) -> Any:
    try:
        return _parse(_request("GET", endpoint, base_url, params=params or {}))
    except Exception as error:
        return {"error": str(error)}


def api_delete(endpoint: str, base_url: str, params: dict | None = None) -> Any:
    try:
        return _parse(_request("DELETE", endpoint, base_url, params=params or {}))
    except Exception as error:
        return {"error": str(error)}


def fetch_namespace_catalog(base_url: str) -> dict[str, list[str]]:
    """Query the manager module for existing storage namespaces and the logs within each."""
    response = api_get("manager/namespaces", base_url)
    catalog: dict[str, list[str]] = {}
    if isinstance(response, dict) and isinstance(response.get("namespaces"), list):
        for namespace in response["namespaces"]:
            name = namespace.get("name")
            if name:
                catalog[name] = sorted(namespace.get("logs") or [])
    return catalog


def namespace_options() -> list[str]:
    """Known storage namespaces from the last-fetched catalog, falling back to a sane default."""
    catalog = st.session_state.get("namespace_catalog") or {}
    return sorted(catalog.keys()) or ["siesta"]


def log_options(storage_namespace: str) -> list[str]:
    """Known log names for a namespace from the last-fetched catalog, falling back to a sane default."""
    catalog = st.session_state.get("namespace_catalog") or {}
    return catalog.get(storage_namespace) or ["example_log"]


def health_check(base_url: str) -> dict[str, Any]:
    base_url = base_url.strip()
    if not base_url:
        return {"alive": False, "error": "API base URL is empty."}

    endpoints = ["health", "ping", ""]
    last_error = None
    for endpoint in endpoints:
        target_url = f"{base_url.rstrip('/')}/{endpoint}" if endpoint else base_url.rstrip("/")
        try:
            response = requests.get(target_url, timeout=10)
            result = {
                "alive": True,
                "endpoint": target_url,
                "status_code": response.status_code,
            }
            try:
                result["data"] = response.json()
            except ValueError:
                result["text"] = response.text
            return result
        except Exception as error:
            last_error = error
            continue

    return {"alive": False, "error": str(last_error) if last_error else "Unable to reach the API."}


def parse_optional(value: str) -> str | None:
    value = value.strip()
    return value if value else None


def parse_optional_float(value: str) -> float | None:
    value = value.strip()
    if not value:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def parse_optional_int(value: str) -> int | None:
    value = value.strip()
    if not value:
        return None
    try:
        return int(value)
    except ValueError:
        return None


def parse_comma_list(value: str) -> list[str] | None:
    if not value.strip():
        return None
    return [item.strip() for item in value.split(",") if item.strip()]


def parse_group_definitions(value: str) -> list[list[str]]:
    groups: list[list[str]] = []
    for line in value.splitlines():
        line = line.strip()
        if not line:
            continue
        group = [item.strip() for item in line.split(",") if item.strip()]
        if group:
            groups.append(group)
    return groups


def _display_response_time(response: dict) -> None:
    if response.get("time") is not None:
        try:
            elapsed = float(response["time"])
            st.metric("Elapsed time", f"{elapsed:.2f}s")
        except (TypeError, ValueError):
            st.caption(f"Elapsed time: {response['time']}")


def format_response(response: Any) -> None:
    if response is None:
        # Nothing to render - the caller (e.g. a failed binary/image request)
        # has already surfaced its own error via st.error.
        return

    if isinstance(response, dict) and response.get("error"):
        st.error(response["error"])
        return

    if isinstance(response, dict) and response.get("status_code") and response["status_code"] >= 400:
        st.error(f"HTTP {response['status_code']}")
        st.code(response.get("text", ""))
        return

    if isinstance(response, dict) and "code" in response:
        code = response.get("code")
        message = response.get("message")
        details = {k: v for k, v in response.items() if k not in {"code", "message"}}

        if code == 200:
            st.success(f"Success ({code})")
            if message:
                st.markdown(f"**{message}**")
        else:
            st.error(f"Response code: {code}")
            if message:
                st.markdown(f"**{message}**")

        _display_response_time(response)
        if details:
            with st.expander("Response details"):
                st.json(details)
        return

    st.info("Response received")
    _display_response_time(response if isinstance(response, dict) else {})
    st.json(response)
