"""MCP server for the Spark engine in IBM watsonx.data.

Talks to the watsonx.data v3 REST API (engines and Spark applications) and,
when a Spark query server is configured, runs SQL through it over the
HiveServer2-over-HTTP protocol.

Configuration is read from environment variables:

  WXD_BASE_URL          e.g. https://us-south.lakehouse.cloud.ibm.com   (required)
  WXD_INSTANCE_ID       instance CRN (SaaS) or numeric instance ID (software) (required)
  WXD_API_KEY           IBM Cloud API key, or CPD API key on software   (required)
  WXD_USERNAME          CPD username; only needed on software
  WXD_SPARK_ENGINE_ID   default engine, e.g. spark123, so tools can omit engine_id
  WXD_QUERY_SERVER_ID   ID of a running Spark query server (enables run_spark_sql)
  WXD_QUERY_SERVER_URL  full .../connect/cliservice URL; overrides WXD_QUERY_SERVER_ID
  WXD_ALLOW_WRITES      "true" lets run_spark_sql execute non-read-only statements
  WXD_ALLOW_ENGINE_CHANGES  "true" enables create/pause/resume/delete of Spark engines
                        and attaching/detaching their catalogs
  WXD_IAM_URL           IAM token endpoint (default https://iam.cloud.ibm.com/identity/token)
  WXD_CA_BUNDLE         path to a CA bundle for self-signed software deployments
  WXD_VERIFY_SSL        "false" disables TLS verification (not recommended)
"""

from __future__ import annotations

import base64
import json
import os
import re
import ssl
import time
from typing import Any
from urllib.parse import quote, urlsplit

import requests
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

API_PREFIX = "/lakehouse/api/v3"
HTTP_TIMEOUT = 60

mcp = MCPServer(
    "watsonx-data-spark",
    instructions=(
        "Tools for the Spark engine in IBM watsonx.data: inspect and manage engines, submit and "
        "monitor Spark applications, read their logs, and run SQL through a Spark query server."
    ),
)


# --------------------------------------------------------------------------
# Configuration and auth
# --------------------------------------------------------------------------

def _env(name: str, required: bool = False) -> str:
    value = os.environ.get(name, "").strip()
    if required and not value:
        raise ToolError(f"Environment variable {name} is not set.")
    return value


def _flag(name: str, default: bool) -> bool:
    value = _env(name).lower()
    if not value:
        return default
    return value in ("1", "true", "yes", "on")


def _base_url() -> str:
    url = _env("WXD_BASE_URL", required=True).rstrip("/")
    # Accept the bare host or a URL that already ends in /lakehouse/api/vN.
    url = re.sub(r"/lakehouse/api(/v\d+)?$", "", url)
    if not url.startswith("http"):
        url = "https://" + url
    return url


def _verify() -> bool | str:
    if not _flag("WXD_VERIFY_SSL", True):
        return False
    return _env("WXD_CA_BUNDLE") or True


_token_cache: dict[str, Any] = {"token": None, "expires_at": 0.0}


def _iam_token() -> str:
    """Exchange the API key for an IAM bearer token, cached until near expiry."""
    if _token_cache["token"] and time.time() < _token_cache["expires_at"] - 300:
        return _token_cache["token"]
    try:
        resp = requests.post(
            _env("WXD_IAM_URL") or "https://iam.cloud.ibm.com/identity/token",
            headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
            data={
                "grant_type": "urn:ibm:params:oauth:grant-type:apikey",
                "apikey": _env("WXD_API_KEY", required=True),
            },
            timeout=HTTP_TIMEOUT,
        )
    except requests.RequestException as exc:
        raise ToolError(f"Could not reach the IAM token endpoint: {type(exc).__name__}: {exc}") from exc
    if resp.status_code != 200:
        raise ToolError(f"IAM token request failed (HTTP {resp.status_code}): {resp.text[:500]}")
    body = resp.json()
    _token_cache["token"] = body["access_token"]
    _token_cache["expires_at"] = time.time() + float(body.get("expires_in", 3600))
    return _token_cache["token"]


def _auth_headers() -> dict[str, str]:
    instance = _env("WXD_INSTANCE_ID", required=True)
    if instance.isdigit():
        # watsonx.data software (Cloud Pak for Data): ZenApiKey base64(user:key)
        user = _env("WXD_USERNAME", required=True)
        pair = base64.b64encode(f"{user}:{_env('WXD_API_KEY', required=True)}".encode()).decode()
        auth = f"ZenApiKey {pair}"
    else:
        auth = f"Bearer {_iam_token()}"
    return {"AuthInstanceId": instance, "Authorization": auth}


def _engine(engine_id: str | None) -> str:
    engine = (engine_id or "").strip() or _env("WXD_SPARK_ENGINE_ID")
    if not engine:
        raise ToolError("No engine_id given and WXD_SPARK_ENGINE_ID is not set.")
    return quote(engine, safe="")


def _api(method: str, path: str, *, params: dict | None = None, body: dict | None = None) -> Any:
    """Call the watsonx.data v3 API and return the parsed JSON (or a status note)."""
    headers = {"Accept": "application/json", **_auth_headers()}
    if body is not None:
        headers["Content-Type"] = "application/json"
    try:
        resp = requests.request(
            method,
            f"{_base_url()}{API_PREFIX}{path}",
            headers=headers,
            params={k: v for k, v in (params or {}).items() if v not in (None, "")},
            json=body,
            timeout=HTTP_TIMEOUT,
            verify=_verify(),
        )
    except requests.RequestException as exc:
        raise ToolError(f"Could not reach watsonx.data ({method} {path}): {type(exc).__name__}: {exc}") from exc
    if resp.status_code >= 400:
        raise ToolError(f"watsonx.data API {method} {path} failed (HTTP {resp.status_code}): {resp.text[:1500]}")
    if not resp.content:
        return {"status_code": resp.status_code}
    try:
        return resp.json()
    except ValueError:
        return {"status_code": resp.status_code, "body": resp.text[:1500]}


def _json(data: Any) -> str:
    return json.dumps(data, indent=2, default=str)


# --------------------------------------------------------------------------
# Engine tools
# --------------------------------------------------------------------------

_SECRET_CONF = re.compile(r"(secret|password|apikey|api_key|access\.key|token|credential)", re.I)


def _redact(obj: Any) -> Any:
    """Mask credential-looking values (engine configs embed storage keys)."""
    if isinstance(obj, dict):
        return {
            k: "***redacted***" if isinstance(v, str) and _SECRET_CONF.search(k) else _redact(v)
            for k, v in obj.items()
        }
    if isinstance(obj, list):
        return [_redact(v) for v in obj]
    return obj


@mcp.tool()
def list_spark_engines() -> str:
    """List the Spark engines in the watsonx.data instance with their ID, status,
    Spark version, associated catalogs and endpoints."""
    engines = _api("GET", "/spark_engines").get("spark_engines", [])
    summary = []
    for e in engines:
        cfg = e.get("configuration") or {}
        summary.append(
            {
                "id": e.get("id"),
                "display_name": e.get("display_name"),
                "status": e.get("status"),
                "type": e.get("type"),
                "origin": e.get("origin"),
                "default_version": cfg.get("default_version"),
                "associated_catalogs": e.get("associated_catalogs"),
                "home_storage": (cfg.get("engine_home") or {}).get("storage_name"),
                "endpoints": cfg.get("endpoints"),
            }
        )
    return _json(summary)


@mcp.tool()
def get_spark_engine(engine_id: str | None = None) -> str:
    """Get full details of one Spark engine, including its default Spark
    configuration. Credential values are redacted. Uses the default engine
    when engine_id is omitted."""
    return _json(_redact(_api("GET", f"/spark_engines/{_engine(engine_id)}")))


@mcp.tool()
def get_spark_engine_metrics(engine_id: str | None = None) -> str:
    """Show live resource usage for Spark engines: node counts, core and memory
    limits, cores and memory currently consumed, and the number of active
    Spark jobs, per capacity and as an engine total.

    With engine_id, returns that engine's metrics. Without it, returns the
    metrics of every Spark engine in the instance.
    """
    if (engine_id or "").strip():
        engines = [engine_id.strip()]
    else:
        engines = [e.get("id") for e in _api("GET", "/spark_engines").get("spark_engines", []) if e.get("id")]
    result = []
    for eid in engines:
        try:
            data = _api("GET", f"/spark_engines/{quote(eid, safe='')}/metrics")
            entry = {"engine_id": eid, "overall_usage": data.get("overall_usage"), "capacities": data.get("metrics")}
            if not data.get("metrics"):
                # The API answers 200 with empty metrics for an engine ID it does not know.
                entry["note"] = "No capacities were returned; check that this engine ID exists."
            result.append(entry)
        except ToolError as exc:
            if len(engines) == 1:
                raise
            result.append({"engine_id": eid, "error": str(exc)[:300]})
    return _json(result)


@mcp.tool()
def list_spark_engine_capacities(engine_id: str | None = None) -> str:
    """List the capacities configured on a Spark engine: type (on-demand or
    dedicated), node flavour, core and memory limits, and which one is the
    default. Use get_spark_engine_metrics for live usage."""
    return _json(_api("GET", f"/spark_engines/{_engine(engine_id)}/capacities"))


@mcp.tool()
def list_spark_engine_catalogs(engine_id: str | None = None) -> str:
    """List the catalogs associated with a Spark engine, with their type,
    status, storage and location."""
    catalogs = _api("GET", f"/spark_engines/{_engine(engine_id)}/catalogs").get("catalogs", [])
    return _json(
        [
            {
                "name": c.get("name"),
                "type": c.get("type"),
                "status": c.get("status"),
                "associated_storage": c.get("associated_storage"),
                "location_uri": c.get("location_uri"),
                "associated_engines": c.get("associated_engines"),
            }
            for c in catalogs
        ]
    )


def _endpoint_reach(endpoint: str | None) -> str | None:
    host = urlsplit(endpoint if "://" in (endpoint or "") else f"https://{endpoint or ''}").hostname or ""
    if not host:
        return None
    if ".direct." in host or ".private." in host:
        return "direct/private: only reachable from inside IBM Cloud"
    return "public"


@mcp.tool()
def list_storages() -> str:
    """List the object storages registered in the watsonx.data instance, with
    their type, state, endpoint and associated catalogs. Use this to pick the
    storage_name for create_spark_engine.

    endpoint_reach says whether the endpoint is public or direct/private.
    Application logs can only be downloaded from outside IBM Cloud when the
    engine's home storage uses a public endpoint.
    """
    storages = _api("GET", "/storage_registrations").get("storage_registrations", [])
    result = []
    for st in storages:
        endpoint = (st.get("connection") or {}).get("endpoint")
        result.append(
            {
                "id": st.get("id"),
                "display_name": st.get("display_name"),
                "type": st.get("type"),
                "state": st.get("state"),
                "region": st.get("region"),
                "endpoint": endpoint,
                "endpoint_reach": _endpoint_reach(endpoint),
                "associated_catalogs": [
                    {"name": c.get("catalog_name"), "type": c.get("catalog_type")}
                    for c in st.get("associated_catalogs") or []
                    if isinstance(c, dict)
                ],
            }
        )
    return _json(result)


def _require_engine_changes(action: str) -> None:
    if not _flag("WXD_ALLOW_ENGINE_CHANGES", False):
        raise ToolError(
            f"{action} is disabled. Start the server with WXD_ALLOW_ENGINE_CHANGES=true "
            "to allow creating, pausing, resuming and deleting Spark engines and changing their catalogs."
        )


def _explicit_engine(engine_id: str) -> str:
    """Engine-changing tools never fall back to the default engine."""
    engine = (engine_id or "").strip()
    if not engine:
        raise ToolError("engine_id is required for this operation.")
    return quote(engine, safe="")


@mcp.tool()
def create_spark_engine(
    display_name: str,
    storage_name: str,
    description: str | None = None,
    spark_version: str = "4.0",
    engine_type: str = "spark",
    associated_catalogs: list[str] | None = None,
    default_config: dict[str, str] | None = None,
    tags: list[str] | None = None,
) -> str:
    """Create (provision) a new native Spark engine. This starts billable
    infrastructure; provisioning is asynchronous, so poll get_spark_engine
    until the status is running.

    storage_name is the registered object storage used as the engine home
    (where logs and events are written). engine_type is "spark" or "gluten".
    spark_version sets the default runtime; the API requires one ("3.5" or "4.0"),
    associated_catalogs lists catalogs to attach, and default_config holds
    default Spark properties for every application on the engine.
    Requires WXD_ALLOW_ENGINE_CHANGES=true.
    """
    _require_engine_changes("Creating a Spark engine")
    configuration: dict[str, Any] = {"engine_home": {"storage_name": storage_name}}
    if spark_version:
        configuration["default_version"] = spark_version
    if default_config:
        configuration["default_config"] = default_config
    body: dict[str, Any] = {
        "display_name": display_name,
        "origin": "native",
        "type": engine_type,
        "configuration": configuration,
    }
    if description:
        body["description"] = description
    if associated_catalogs:
        body["associated_catalogs"] = associated_catalogs
    if tags:
        body["tags"] = tags
    return _json(_redact(_api("POST", "/spark_engines", body=body)))


@mcp.tool()
def pause_spark_engine(engine_id: str, force: bool = False) -> str:
    """Pause (stop) a Spark engine to save cost; its configuration is kept and
    it can be resumed later. SaaS only. With force=true, running applications
    are killed; without it the pause is refused while applications are running.
    Requires WXD_ALLOW_ENGINE_CHANGES=true.
    """
    _require_engine_changes("Pausing a Spark engine")
    result = _api("POST", f"/spark_engines/{_explicit_engine(engine_id)}/pause", body={"force": force})
    return _json({"engine_id": engine_id, "pause_requested": True, "response": result})


@mcp.tool()
def resume_spark_engine(engine_id: str) -> str:
    """Resume a paused Spark engine. SaaS only. Requires WXD_ALLOW_ENGINE_CHANGES=true."""
    _require_engine_changes("Resuming a Spark engine")
    result = _api("POST", f"/spark_engines/{_explicit_engine(engine_id)}/resume")
    return _json({"engine_id": engine_id, "resume_requested": True, "response": result})


@mcp.tool()
def delete_spark_engine(engine_id: str, confirm_engine_id: str) -> str:
    """Permanently delete a Spark engine. This cannot be undone. Only call it
    when the user has explicitly asked to delete this specific engine.

    confirm_engine_id must repeat engine_id exactly, as a guard against
    deleting the wrong engine. Requires WXD_ALLOW_ENGINE_CHANGES=true.
    """
    _require_engine_changes("Deleting a Spark engine")
    if (confirm_engine_id or "").strip() != (engine_id or "").strip():
        raise ToolError("confirm_engine_id does not match engine_id; nothing was deleted.")
    result = _api("DELETE", f"/spark_engines/{_explicit_engine(engine_id)}")
    return _json({"engine_id": engine_id, "delete_requested": True, "response": result})


@mcp.tool()
def attach_spark_engine_catalogs(engine_id: str, catalog_names: list[str]) -> str:
    """Associate one or more existing catalogs with a Spark engine so its
    applications can use them. Requires WXD_ALLOW_ENGINE_CHANGES=true."""
    _require_engine_changes("Attaching catalogs to a Spark engine")
    names = [n.strip() for n in catalog_names or [] if n and n.strip()]
    if not names:
        raise ToolError("catalog_names must list at least one catalog.")
    result = _api("POST", f"/spark_engines/{_explicit_engine(engine_id)}/catalogs", body={"catalog_names": names})
    return _json({"engine_id": engine_id, "attached": names, "response": _redact(result)})


@mcp.tool()
def detach_spark_engine_catalogs(engine_id: str, catalog_names: list[str]) -> str:
    """Disassociate one or more catalogs from a Spark engine. The catalogs and
    their data are not deleted. Requires WXD_ALLOW_ENGINE_CHANGES=true."""
    _require_engine_changes("Detaching catalogs from a Spark engine")
    names = [n.strip() for n in catalog_names or [] if n and n.strip()]
    if not names:
        raise ToolError("catalog_names must list at least one catalog.")
    result = _api(
        "DELETE", f"/spark_engines/{_explicit_engine(engine_id)}/catalogs", params={"catalog_names": ",".join(names)}
    )
    return _json({"engine_id": engine_id, "detached": names, "response": result})


# --------------------------------------------------------------------------
# Spark application tools
# --------------------------------------------------------------------------

@mcp.tool()
def list_spark_applications(
    engine_id: str | None = None,
    states: list[str] | None = None,
    limit: int = 25,
    start: str | None = None,
) -> str:
    """List Spark applications submitted to an engine.

    states filters by application state: ACCEPTED, QUEUED, STARTING, WAITING,
    RUNNING, FINISHED, FAILED, STOPPED, UNKNOWN. start is the paging token
    returned by a previous call.
    """
    return _json(
        _api(
            "GET",
            f"/spark_engines/{_engine(engine_id)}/applications",
            params={"state": ",".join(states) if states else None, "limit": limit, "start": start},
        )
    )


@mcp.tool()
def get_spark_application(application_id: str, engine_id: str | None = None) -> str:
    """Get the status and details of one Spark application (state, timings,
    return code, and its submitted configuration with credentials redacted)."""
    path = f"/spark_engines/{_engine(engine_id)}/applications/{quote(application_id, safe='')}"
    return _json(_redact(_api("GET", path)))


@mcp.tool()
def submit_spark_application(
    application: str,
    arguments: list[str] | None = None,
    conf: dict[str, str] | None = None,
    name: str | None = None,
    main_class: str | None = None,
    jars: str | None = None,
    packages: str | None = None,
    spark_version: str | None = None,
    engine_id: str | None = None,
) -> str:
    """Submit a Spark application to run on the engine. This starts a job that
    consumes compute.

    application is the path to the PySpark script or jar, usually in object
    storage (e.g. s3a://bucket/path/job.py). conf holds Spark properties,
    main_class is the entry point for a jar, jars and packages are
    comma-separated lists. Submission is asynchronous: the result contains the
    application id and an initial state; poll get_spark_application for
    progress. The request is never retried automatically, because a retry
    after a gateway error can start a duplicate job.
    """
    details: dict[str, Any] = {"application": application}
    if arguments:
        details["arguments"] = arguments
    if conf:
        details["conf"] = conf
    if name:
        details["name"] = name
    if main_class:
        details["class"] = main_class
    if jars:
        details["jars"] = jars
    if packages:
        details["packages"] = packages
    if spark_version:
        details["runtime"] = {"spark_version": spark_version}
    result = _api(
        "POST",
        f"/spark_engines/{_engine(engine_id)}/applications",
        body={"application_details": details},
    )
    return _json(_redact(result))


@mcp.tool()
def stop_spark_application(application_id: str, engine_id: str | None = None) -> str:
    """Stop (cancel) a Spark application. A running job ends in the STOPPED state."""
    path = f"/spark_engines/{_engine(engine_id)}/applications/{quote(application_id, safe='')}"
    result = _api("DELETE", path)
    return _json({"application_id": application_id, "stop_requested": True, "response": result})


# --------------------------------------------------------------------------
# Spark application logs
#
# These use the log_files / log_files_download endpoints. They are not in
# IBM's published API reference or SDK, so they may change without notice.
# --------------------------------------------------------------------------

_LOG_PROBLEM = re.compile(
    r"\b(ERROR|FATAL|SEVERE)\b|Exception|Traceback|Caused by|Error[: ]|HTTP Response code|exit ?code|return code",
)
_LOG_SECRET = re.compile(
    r"((?:secret|password|passwd|api_?key|access\.key|token|credential)[\w.\-]*[\"']?\s*[=:]\s*[\"']?)([^\s\"',;]+)",
    re.I,
)
_LOG_MAX_CHARS = 40000
_LOG_MAX_BYTES = 50 * 1024 * 1024


def _app_path(application_id: str, engine_id: str | None) -> str:
    return f"/spark_engines/{_engine(engine_id)}/applications/{quote(application_id, safe='')}"


def _download_log(application_id: str, engine_id: str | None, file_name: str) -> list[str]:
    info = _api("GET", f"{_app_path(application_id, engine_id)}/log_files_download", params={"file": file_name})
    files = info.get("files") or []
    url = next((f.get("download_url") for f in files if f.get("name") == file_name), None)
    if not url:
        raise ToolError(f"No download link was returned for log file {file_name!r}.")
    if not url.startswith("https://"):
        raise ToolError("The log download link is not an https URL; refusing to fetch it.")
    try:
        # The link is pre-signed for object storage: do not send our IAM token to it.
        resp = requests.get(url, timeout=(10, 120), stream=True, verify=_verify())
        if resp.status_code != 200:
            raise ToolError(f"Downloading log file {file_name!r} failed (HTTP {resp.status_code}).")
        data = resp.raw.read(_LOG_MAX_BYTES, decode_content=True)
    except requests.RequestException as exc:
        host = urlsplit(url).hostname or "unknown host"
        hint = ""
        if ".direct." in host or ".private." in host:
            hint = (
                " The engine's home storage is registered with a direct/private object storage endpoint, "
                "which is only reachable from inside IBM Cloud, so the log cannot be downloaded from this machine."
            )
        raise ToolError(f"Could not download log file {file_name!r} from {host}: {type(exc).__name__}.{hint}") from exc
    text = data.decode("utf-8", errors="replace")
    return [_LOG_SECRET.sub(r"\1***", line) for line in text.splitlines()]


def _clip(lines: list[str]) -> tuple[str, bool]:
    text = "\n".join(line[:1000] for line in lines)
    if len(text) > _LOG_MAX_CHARS:
        return text[-_LOG_MAX_CHARS:], True
    return text, False


@mcp.tool()
def list_spark_application_logs(application_id: str, engine_id: str | None = None) -> str:
    """List the log files available for a Spark application (name, size and
    last-modified time). Logs usually appear after the application reaches a
    final state."""
    data = _api("GET", f"{_app_path(application_id, engine_id)}/log_files")
    files = [
        {"name": f.get("name"), "size_bytes": f.get("size_bytes"), "last_modified": f.get("last_modified")}
        for f in data.get("files") or []
    ]
    return _json({"application_id": application_id, "total_files": data.get("total_files", len(files)), "files": files})


@mcp.tool()
def get_spark_application_log(
    application_id: str,
    engine_id: str | None = None,
    file_name: str = "spark-driver-0",
    mode: str = "errors",
    search: str | None = None,
    max_lines: int = 200,
    context_lines: int = 2,
) -> str:
    """Read a Spark application's log file to diagnose a failure.

    mode selects what is returned:
      "errors" (default): lines that look like errors or exceptions, skipping
                 stack-trace frames, each with its line number.
      "tail":    the last max_lines lines.
      "head":    the first max_lines lines.
      "search":  lines matching the regular expression in search, with
                 context_lines lines of context around each match.
    Use list_spark_application_logs to see the available file names. Values
    that look like credentials are masked.
    """
    lines = _download_log(application_id, engine_id, file_name)
    max_lines = max(1, min(int(max_lines), 2000))
    numbered = lambda idxs: [f"{i + 1}: {lines[i]}" for i in idxs]  # noqa: E731

    if mode == "tail":
        picked = numbered(range(max(0, len(lines) - max_lines), len(lines)))
        matches = None
    elif mode == "head":
        picked = numbered(range(min(max_lines, len(lines))))
        matches = None
    elif mode == "search":
        if not search:
            raise ToolError('mode "search" needs a regular expression in the search argument.')
        try:
            pattern = re.compile(search, re.I)
        except re.error as exc:
            raise ToolError(f"Invalid regular expression: {exc}") from exc
        hits = [i for i, line in enumerate(lines) if pattern.search(line)]
        matches = len(hits)
        ctx = max(0, min(int(context_lines), 20))
        keep: list[int] = []
        for i in hits[:max_lines]:
            for j in range(max(0, i - ctx), min(len(lines), i + ctx + 1)):
                if not keep or j > keep[-1]:
                    keep.append(j)
        picked = numbered(keep)
    elif mode == "errors":
        hits = [
            i for i, line in enumerate(lines)
            if _LOG_PROBLEM.search(line) and not line.lstrip().startswith(("at ", "..."))
        ]
        matches = len(hits)
        picked = numbered(hits[:max_lines])
    else:
        raise ToolError('mode must be one of "errors", "tail", "head" or "search".')

    text, clipped = _clip(picked)
    return _json(
        {
            "application_id": application_id,
            "file_name": file_name,
            "total_lines": len(lines),
            "mode": mode,
            "matches": matches,
            "lines_returned": len(picked),
            "clipped": clipped,
            "content": text,
        }
    )


# --------------------------------------------------------------------------
# SQL through the Spark query server
# --------------------------------------------------------------------------

_READ_ONLY_START = {"SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN"}
_WRITE_WORDS = re.compile(r"\b(INSERT|MERGE|UPDATE|DELETE|OVERWRITE)\b", re.I)


def _strip_sql(sql: str) -> str:
    """Remove comments and quoted literals so keyword checks see only syntax."""
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    sql = re.sub(r"--[^\n]*", " ", sql)
    sql = re.sub(r"'(?:[^'\\]|\\.|'')*'", "''", sql)
    sql = re.sub(r'"(?:[^"\\]|\\.)*"', '""', sql)
    sql = re.sub(r"`[^`]*`", "``", sql)
    return sql.strip()


def check_read_only(sql: str) -> str | None:
    """Return a reason the statement is not read-only, or None if it is."""
    bare = _strip_sql(sql).rstrip(";").strip()
    if not bare:
        return "The statement is empty."
    if ";" in bare:
        return "Only a single statement is allowed."
    first = bare.split(None, 1)[0].upper()
    if first not in _READ_ONLY_START:
        return f"{first} statements are blocked in read-only mode."
    if first == "WITH" and _WRITE_WORDS.search(bare):
        return "A WITH statement that writes data is blocked in read-only mode."
    return None


def _query_server_url() -> str:
    url = _env("WXD_QUERY_SERVER_URL")
    if url:
        return url
    server = _env("WXD_QUERY_SERVER_ID")
    if not server:
        raise ToolError(
            "No Spark query server is configured. Start one on the engine in the watsonx.data "
            "console, then set WXD_QUERY_SERVER_ID (or WXD_QUERY_SERVER_URL)."
        )
    return (
        f"{_base_url()}{API_PREFIX}/spark_engines/{_engine(None)}"
        f"/query_servers/{quote(server, safe='')}/connect/cliservice"
    )


@mcp.tool()
def run_spark_sql(sql: str, max_rows: int = 100) -> str:
    """Run one SQL statement on the Spark engine through its query server and
    return the columns and up to max_rows rows.

    Use catalog.schema.table names (for example iceberg_data.sales.orders).
    Only read-only statements (SELECT, WITH, SHOW, DESCRIBE, EXPLAIN) are
    allowed unless the server was started with WXD_ALLOW_WRITES=true.
    """
    if not _flag("WXD_ALLOW_WRITES", False):
        reason = check_read_only(sql)
        if reason:
            raise ToolError(f"{reason} Set WXD_ALLOW_WRITES=true to allow it.")

    from pyhive import hive
    from thrift.transport.THttpClient import THttpClient

    verify = _verify()
    if verify is False:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    else:
        ctx = ssl.create_default_context(cafile=verify if isinstance(verify, str) else None)

    transport = THttpClient(uri_or_host=_query_server_url(), ssl_context=ctx)
    transport.setCustomHeaders(_auth_headers())

    max_rows = max(1, min(int(max_rows), 5000))
    try:
        conn = hive.connect(thrift_transport=transport)
        try:
            cursor = conn.cursor()
            cursor.execute(sql.strip().rstrip(";"))
            columns = [d[0] for d in (cursor.description or [])]
            rows = cursor.fetchmany(max_rows + 1) if columns else []
        finally:
            conn.close()
    except Exception as exc:  # connection, auth and SQL errors all go back to the model
        raise ToolError(f"Spark query failed: {type(exc).__name__}: {str(exc)[:1500]}") from exc

    truncated = len(rows) > max_rows
    return _json(
        {
            "columns": columns,
            "rows": [list(r) for r in rows[:max_rows]],
            "row_count": min(len(rows), max_rows),
            "truncated": truncated,
        }
    )


def main() -> None:
    mcp.run()  # stdio transport


if __name__ == "__main__":
    main()
