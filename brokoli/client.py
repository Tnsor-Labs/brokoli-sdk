"""Programmatic client for the Brokoli API (brokoli-sdk#57, items 1-6).

Everything here existed operationally in the CLI (``brokoli run``,
``status``, ``logs``, ``cancel``, ``deploy``) but with the HTTP layer
inlined per command — nothing a test or script could import. This module
is that layer as a library: authenticate once, fire runs, wait on them,
read their logs, and deploy pipelines, all in-process.

Design notes, in the order they bit people:

- **Response shapes are absorbed here, once.** The pipeline list endpoint
  answers with a bare list (legacy) or a cursor page (``items``/
  ``has_next``/``cursor``); the run-trigger endpoint has answered with
  ``run_id``, ``id``, and ``{"run": {"id": ...}}`` across versions; the
  logs endpoint with a bare list or a wrapped one. Every verification
  script that predated this module re-derived those variants by hand, and
  one of them shipped a bug doing it. Callers of this module see exactly
  one shape each.

- **Auth is either a static token or a login session.** A static
  ``api_key`` is used as-is and a 401 is final. With ``username``/
  ``password`` the client logs in lazily and re-logs-in exactly once per
  request on 401 — long-lived processes (a soak harness, a scheduler)
  survive token expiry without hand-rolled retry loops.

- **Thread-safe by construction.** State is one token string behind a
  lock; each request builds its own ``urllib`` request. Burst tests fire
  from many threads against one client.

- **Stdlib only**, like the rest of the SDK's runtime surface.
"""

from __future__ import annotations

import datetime
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from brokoli.exceptions import BrokoliError, ValidationError
from brokoli.typed_values import typed_value

#: Run statuses the server treats as terminal. ``Run.wait`` returns when
#: the run reaches any of these.
TERMINAL_RUN_STATUSES = frozenset({"success", "failed", "cancelled", "blocked"})

_DEFAULT_TIMEOUT = 10.0

#: The hosted Brokoli platform -- used whenever no server is given
#: explicitly, via ``BROKOLI_SERVER``, or via a named environment. Point
#: at a self-hosted instance instead by passing ``server`` (or setting
#: ``BROKOLI_SERVER``).
DEFAULT_SERVER = "https://in-brokoli.orkestri.site"


class APIError(BrokoliError):
    """An HTTP-level failure talking to the server.

    ``status`` is the HTTP status code (0 for transport errors — refused
    connection, timeout), ``body`` the raw response body when there was
    one, and ``url`` the request that failed.
    """

    def __init__(self, message: str, *, status: int = 0, url: str = "", body: str = "") -> None:
        self.status = status
        self.url = url
        self.body = body
        super().__init__(message)


class AuthError(APIError):
    """Authentication failed and cannot be recovered by retrying.

    Raised when a login attempt is rejected, or when a request gets a 401
    and the client has only a static token (nothing to re-negotiate).
    """


class RunFailed(BrokoliError):
    """Raised by ``Run.wait(raise_on_failure=True)`` for a non-success end.

    ``detail`` is the run's final API object — status, error, node_runs —
    so an assertion failure message can say what actually happened.
    """

    def __init__(self, detail: dict[str, Any]) -> None:
        self.detail = detail
        status = detail.get("status", "?")
        error = detail.get("error") or ""
        run_id = detail.get("id", "?")
        suffix = f": {error}" if error else ""
        super().__init__(f"run {run_id} finished {status}{suffix}")


def _absorb_list(payload: Any, *keys: str) -> list[Any] | None:
    """Return the list inside ``payload`` whichever documented shape it uses."""
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for key in keys:
            value = payload.get(key)
            if isinstance(value, list):
                return value
    return None


def _extract_run_id(payload: Any) -> str:
    """Pull the run id out of a trigger response, across its known shapes."""
    if isinstance(payload, dict):
        for key in ("run_id", "id"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value
        nested = payload.get("run")
        if isinstance(nested, dict):
            value = nested.get("id")
            if isinstance(value, str) and value:
                return value
    raise APIError(f"run trigger response carried no run id: {payload!r}")


def _connection_path(conn_id: str) -> str:
    # The server stores a conn_id in lower case.
    return "/api/connections/" + urllib.parse.quote(conn_id.strip().lower(), safe="")


class Client:
    """A connection to one Brokoli server.

    ``workspace`` sends ``X-Workspace-ID`` on every request, for a
    multi-workspace server; without it the server uses your default
    workspace. ``from_env`` reads it from ``BROKOLI_WORKSPACE``.

    Exactly one of the auth styles applies:

    - ``api_key``: sent as a Bearer token, never refreshed.
    - ``username`` + ``password``: the client logs in lazily on first use
      and re-logs-in once per request when a token expires mid-flight.
    - neither: unauthenticated (servers in open mode).
    """

    def __init__(
        self,
        server: str = DEFAULT_SERVER,
        *,
        api_key: str | None = None,
        username: str | None = None,
        password: str | None = None,
        device_auth: bool = False,
        timeout: float = _DEFAULT_TIMEOUT,
        workspace: str | None = None,
    ) -> None:
        if not server:
            raise ValueError(f"server is required, e.g. Client({DEFAULT_SERVER!r})")
        if api_key and (username or password):
            raise ValueError("pass api_key OR username/password, not both")
        if device_auth and (api_key or username or password):
            raise ValueError("device_auth excludes the other auth styles")
        if (username is None) != (password is None):
            raise ValueError("username and password go together")
        self.server = server.rstrip("/")
        self.timeout = timeout
        self.workspace = workspace or ""
        self._username = username
        self._password = password
        self._lock = threading.Lock()
        self._token = api_key or ""
        if device_auth:
            # A token stored by ``brokoli auth`` (#75), or the interactive
            # grant right now: the browser confirms, this process waits.
            # The received token is a session token; when it eventually
            # expires, the resulting 401 says to run brokoli auth again
            # rather than silently re-prompting mid-request.
            from brokoli import device

            self._token = device.load_token(self.server) or device.device_login(self.server)
        self._static = bool(self._token)

    @classmethod
    def from_env(cls, server: str | None = None, **kwargs: Any) -> "Client":
        """Build a client from ``BROKOLI_SERVER`` / ``BROKOLI_TOKEN``.

        Explicit arguments win over the environment; the same variables
        the CLI honors, so one shell setup serves both.
        """
        if server is None:
            server = os.getenv("BROKOLI_SERVER", DEFAULT_SERVER)
        token = os.getenv("BROKOLI_TOKEN", "")
        if token and "api_key" not in kwargs and "username" not in kwargs:
            kwargs["api_key"] = token
        if "workspace" not in kwargs and os.getenv("BROKOLI_WORKSPACE"):
            kwargs["workspace"] = os.getenv("BROKOLI_WORKSPACE")
        return cls(server, **kwargs)

    # ------------------------------------------------------------------ auth

    def login(self) -> None:
        """Authenticate with username/password and store the session token.

        Called automatically; call it eagerly only to fail fast on bad
        credentials at startup.
        """
        if not self._username:
            raise AuthError("login requires the client to have username/password")
        try:
            payload = self._raw_request(
                "POST",
                "/api/auth/login",
                body={"username": self._username, "password": self._password},
                auth=False,
            )
        except APIError as exc:
            if exc.status in (401, 403):
                raise AuthError(
                    f"login rejected for {self._username!r}",
                    status=exc.status,
                    url=exc.url,
                    body=exc.body,
                ) from exc
            raise
        token = ""
        if isinstance(payload, dict):
            token = payload.get("token") or payload.get("access_token") or ""
        if not token:
            raise AuthError(f"login response carried no token: {payload!r}")
        with self._lock:
            self._token = token

    def _auth_header(self) -> str:
        with self._lock:
            token = self._token
        return f"Bearer {token}" if token else ""

    def _ensure_login(self) -> None:
        """Trigger lazy login for a credentialed client's first use.

        Callers that go through ``_request`` get this automatically.
        Anything that reads ``_auth_header()`` directly instead of going
        through ``_request`` — ``deploy``'s preflight/validation calls,
        which hit ``/api/capabilities`` and ``/api/connections`` before
        this client has made any other request — must call this first, or
        a fresh credentialed client's very first ``deploy()`` sends those
        two requests unauthenticated and gets a misleading "verify your
        token" error despite having valid credentials that were simply
        never given a chance to log in.
        """
        if self._username and not self._auth_header():
            self.login()

    # -------------------------------------------------------------- requests

    def _raw_request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        query: dict[str, str] | None = None,
        auth: bool = True,
    ) -> Any:
        url = self.server + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        headers: dict[str, str] = {}
        if auth:
            header = self._auth_header()
            if header:
                headers["Authorization"] = header
        if self.workspace:
            headers["X-Workspace-ID"] = self.workspace
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            error_body = exc.read().decode(errors="replace")
            raise APIError(
                f"{method} {url} -> HTTP {exc.code}: {error_body}",
                status=exc.code,
                url=url,
                body=error_body,
            ) from exc
        except urllib.error.URLError as exc:
            raise APIError(f"{method} {url} failed: {exc.reason}", url=url) from exc
        if not raw:
            return None
        try:
            return json.loads(raw)
        except ValueError as exc:
            raise APIError(
                f"{method} {url} returned non-JSON body",
                status=200,
                url=url,
                body=raw[:500].decode(errors="replace"),
            ) from exc

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        query: dict[str, str] | None = None,
    ) -> Any:
        self._ensure_login()
        try:
            return self._raw_request(method, path, body=body, query=query)
        except APIError as exc:
            if exc.status != 401:
                raise
            if not self._username:
                raise AuthError(
                    f"{method} {path} -> 401 with a static token; nothing to re-negotiate",
                    status=401,
                    url=exc.url,
                    body=exc.body,
                ) from exc
            # A credentialed session can expire mid-flight; renegotiate
            # exactly once — a second 401 means the credentials are bad.
            self.login()
            return self._raw_request(method, path, body=body, query=query)

    def upload_task_bundle(self, bundle: Any) -> None:
        """Upload one packaged task bundle content-addressed (ADR-031).

        POST /api/task-bundles/{digest}, the raw archive bytes as the
        body. The server re-hashes the body and refuses a digest mismatch
        (400), a bundle over the size cap (413), and a stored-digest
        collision with different bytes (409). 201 (created) and 200
        (unchanged) are both success: the same digest re-uploaded is the
        same content by definition.
        """
        self._ensure_login()
        url = f"{self.server}/api/task-bundles/{bundle.digest}"
        headers = {"Content-Type": "application/gzip"}
        header = self._auth_header()
        if header:
            headers["Authorization"] = header
        if self.workspace:
            headers["X-Workspace-ID"] = self.workspace
        request = urllib.request.Request(url, data=bundle.archive, method="POST", headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                if response.status not in (200, 201):
                    raise APIError(
                        f"POST {url} -> HTTP {response.status}", status=response.status, url=url
                    )
                response.read()
        except urllib.error.HTTPError as exc:
            error_body = exc.read().decode(errors="replace")
            raise APIError(
                f"POST {url} -> HTTP {exc.code}: {error_body}",
                status=exc.code,
                url=url,
                body=error_body,
            ) from exc
        except urllib.error.URLError as exc:
            raise APIError(f"POST {url} failed: {exc.reason}", url=url) from exc

    def upload_task_bundles(self, pipeline: Any) -> None:
        """Upload every task bundle attached to *pipeline*, deduplicated by
        digest, idempotently. Called by ``deploy`` before the pipeline is
        written so the IR's digest references always resolve on the server."""
        for bundle in getattr(pipeline, "task_bundles", ()) or ():
            self.upload_task_bundle(bundle)

    # ------------------------------------------------------------- pipelines

    def pipelines(self) -> list[dict[str, Any]]:
        """All pipelines visible to this token, across both list shapes.

        Handles the cursor pagination newer servers use and the bare list
        older ones answer with; either way the caller gets one flat list.
        """
        results: list[dict[str, Any]] = []
        after: str | None = None
        seen_cursors: set[str] = set()
        while True:
            query = {"limit": "100"}
            if after is not None:
                query["after"] = after
            payload = self._request("GET", "/api/pipelines", query=query)
            if isinstance(payload, list):
                results.extend(p for p in payload if isinstance(p, dict))
                return results
            items = _absorb_list(payload, "items", "pipelines")
            if items is None:
                raise APIError(f"malformed pipeline list response: {payload!r}")
            results.extend(p for p in items if isinstance(p, dict))
            has_next = bool(isinstance(payload, dict) and payload.get("has_next"))
            cursor = payload.get("cursor") if isinstance(payload, dict) else None
            if not has_next or not isinstance(cursor, str) or cursor in seen_cursors:
                return results
            seen_cursors.add(cursor)
            after = cursor

    def pipeline(self, identifier: str) -> dict[str, Any]:
        """Resolve a pipeline by internal id, logical pipeline_id, or name.

        The same precedence the CLI uses: an exact internal-id match is
        unambiguous; otherwise pipeline_id beats name; multiple matches
        are an error rather than a guess.
        """
        remote = self.pipelines()
        for item in remote:
            if item.get("id") == identifier:
                return item
        matches = [i for i in remote if i.get("pipeline_id") == identifier] or [
            i for i in remote if i.get("name") == identifier
        ]
        if not matches:
            raise APIError(f"no pipeline matching {identifier!r} on {self.server}", status=404)
        if len({i.get("id") for i in matches}) > 1:
            raise APIError(f"{identifier!r} matches multiple pipelines; use the internal id")
        return matches[0]

    def deploy(
        self,
        pipeline: Any,
        *,
        validate: bool = True,
        allow_legacy_server: bool = False,
    ) -> dict[str, Any]:
        """Create or update ``pipeline`` on the server, and return its
        remote object.

        The same fail-closed matching discipline as ``brokoli deploy``
        (pipeline_id first, then name, never a guess across duplicates),
        without the CLI's printing. ``validate=False`` skips client-side
        validation, exactly like ``--skip-validation``.

        A server that can create or replace by ``pipeline_id`` gets one
        request, so two deploys at once cannot both create. On an older one
        the client looks the pipeline up first.
        """
        from brokoli.compatibility import preflight_server_compatibility, upsert_path
        from brokoli.validation import validate_pipeline

        # preflight/validate read _auth_header() directly rather than
        # going through _request, so a credentialed client that hasn't
        # made any other call yet needs its lazy login triggered here too.
        self._ensure_login()
        capabilities = preflight_server_compatibility(
            [pipeline],
            self.server,
            self._auth_header(),
            allow_legacy_server=allow_legacy_server,
        )
        if validate:
            result = validate_pipeline(
                pipeline,
                server_url=self.server,
                auth_header=self._auth_header(),
                workspace=self.workspace,
            )
            if not result.valid:
                raise ValidationError([str(e) for e in result.errors])

        # Task bundles ride sideband on the Pipeline (the IR only carries
        # digests): upload them before the pipeline so every reference
        # resolves server-side. Content-addressed uploads are idempotent.
        self.upload_task_bundles(pipeline)

        payload = pipeline.to_json()
        logical_id = payload.get("pipeline_id") or ""
        if logical_id and capabilities is not None and capabilities.pipeline_upsert:
            response = self._request("PUT", upsert_path(logical_id), body=payload)
        else:
            response = self._deploy_after_lookup(payload, logical_id)
        if not isinstance(response, dict):
            raise APIError(f"malformed deploy response: {response!r}")
        return response

    def _deploy_after_lookup(self, payload: dict[str, Any], logical_id: str) -> Any:
        """Find the pipeline to replace, by pipeline_id or else by name, and
        replace it, or create one."""
        remote = self.pipelines()
        if logical_id:
            matches = [r for r in remote if r.get("pipeline_id") == logical_id]
        else:
            matches = [r for r in remote if r.get("name") == payload.get("name")]
        if len({m.get("id") for m in matches}) > 1:
            raise APIError(f"deploy target for {payload.get('name')!r} is ambiguous on the server")
        if matches:
            existing_id = matches[0]["id"]
            payload["id"] = existing_id
            return self._request("PUT", f"/api/pipelines/{existing_id}", body=payload)
        return self._request("POST", "/api/pipelines", body=payload)

    def request(self, method: str, path: str, body: Any = None) -> Any:
        """Send an API request that has no method of its own.

        It has the client's login and workspace, and returns the parsed answer:
        ``client.request("GET", "/api/scheduler/status")``. An answer of 400 or
        above raises ``APIError``.
        """
        return self._request(method, path, body=body)

    def enable_pipeline(self, pipeline: Any) -> None:
        """Let the schedule and the triggers of ``pipeline`` start it."""
        self._set_enabled(pipeline, "enable")

    def disable_pipeline(self, pipeline: Any) -> None:
        """Pause ``pipeline``: neither its schedule nor a trigger starts it.

        It can still be run by hand. The next deploy sets it to what
        ``Pipeline(enabled=...)`` says, which is enabled unless it is ``False``.
        """
        self._set_enabled(pipeline, "disable")

    def _set_enabled(self, pipeline: Any, action: str) -> None:
        remote_id = self._remote_id(pipeline)
        path = "/api/pipelines/bulk"
        answer = self._request("POST", path, body={"action": action, "ids": [remote_id]})
        for failure in answer.get("errors") or []:
            raise APIError(
                f"cannot {action} the pipeline: {failure['error']}", status=400, url=path
            )

    def delete_pipeline(self, pipeline: Any) -> None:
        """Delete a pipeline from the server.

        ``pipeline`` resolves the same way as :meth:`run` and :meth:`deploy`
        -- an internal id, logical pipeline_id, name, or an authored
        ``Pipeline`` object. Raises ``APIError`` (status 404) if nothing
        matches; the server's own delete is not idempotent, so a caller
        that wants "gone either way" should catch that itself.
        """
        identifier = pipeline
        if not isinstance(pipeline, str):
            identifier = getattr(pipeline, "pipeline_id", "") or getattr(pipeline, "name", "")
        remote = self.pipeline(str(identifier))
        self._request("DELETE", f"/api/pipelines/{remote['id']}")

    # ------------------------------------------------ connections, variables

    def connections(self) -> list[dict[str, Any]]:
        """The workspace's connections, without their passwords."""
        return list(self._request("GET", "/api/connections") or [])

    def connection(self, conn_id: str) -> dict[str, Any]:
        """One connection, without its password. ``APIError`` with status 404
        when there is none."""
        return dict(self._request("GET", _connection_path(conn_id)))

    def save_connection(
        self,
        conn_id: str,
        type: str,
        *,
        host: str = "",
        port: int = 0,
        schema: str = "",
        login: str = "",
        password: str | None = None,
        extra: dict[str, Any] | None = None,
        description: str = "",
        max_concurrent: int = 0,
        **settings: Any,
    ) -> dict[str, Any]:
        """Create the connection ``conn_id``, or replace it, and return it.

        Example::

            client.save_connection(
                "warehouse", "postgres",
                host="db.example.com", port=5432, schema="analytics",
                login="etl", password=os.environ["WAREHOUSE_PASSWORD"],
                extra={"sslmode": "require"}, max_concurrent=4,
            )

        ``extra`` holds the settings that belong to the type, which its page in
        the documentation lists. ``max_concurrent`` is how many nodes may use
        the connection at once. ``settings`` are the server's other fields:
        ``password_ref`` or ``extra_ref`` (a secret reference in place of the
        value), ``driver_identity``, ``host_key`` and
        ``insecure_skip_host_key_check``.

        Replacing a connection without ``password`` or ``extra`` keeps the
        stored ones, unless its type, host or port changes. Every other
        argument you leave out is cleared.
        """
        body = {
            "conn_id": conn_id.strip().lower(),
            "type": type,
            "host": host,
            "port": port,
            "schema": schema,
            "login": login,
            "description": description,
            "max_concurrent": max_concurrent,
            **settings,
        }
        if password is not None:
            body["password"] = password
        if extra is not None:
            body["extra"] = json.dumps(extra)
        try:
            return dict(self._request("PUT", _connection_path(conn_id), body=body))
        except APIError as exc:
            if exc.status != 404:
                raise
        return dict(self._request("POST", "/api/connections", body=body))

    def test_connection(self, conn_id: str) -> dict[str, Any]:
        """Connect with a saved connection, from the server.

        Returns ``{"success": True, "message": ...}``, or ``"success": False``
        with the reason in ``"error"``.
        """
        return dict(self._request("POST", _connection_path(conn_id) + "/test", body={}))

    def delete_connection(self, conn_id: str) -> None:
        """Delete a connection. Pipelines that use it then fail."""
        self._request("DELETE", _connection_path(conn_id))

    def variables(self) -> list[dict[str, Any]]:
        """The workspace's variables, with the value of a secret masked."""
        return list(self._request("GET", "/api/variables") or [])

    def set_variable(
        self, key: str, value: Any, *, type: str | None = None, description: str = ""
    ) -> dict[str, Any]:
        """Create or replace the variable that ``${var.key}`` reads.

        ``type`` is ``"string"``, ``"number"``, ``"json"`` or ``"secret"``.
        Without it a number is a ``"number"``, a dict or list is ``"json"``,
        and anything else is a ``"string"``. A secret is stored encrypted, and
        the server does not show it again.
        """
        if type is None:
            type = "string"
            if isinstance(value, (dict, list)):
                type = "json"
            elif isinstance(value, (int, float)) and not isinstance(value, bool):
                type = "number"
        text = value if isinstance(value, str) else json.dumps(value)
        body = {"key": key, "value": text, "type": type, "description": description}
        return dict(self._request("POST", "/api/variables", body=body))

    def delete_variable(self, key: str) -> None:
        """Delete a variable."""
        self._request("DELETE", f"/api/variables/{urllib.parse.quote(key, safe='')}")

    # ------------------------------------------------------------------ runs

    def run(
        self,
        pipeline: Any,
        params: dict[str, str] | None = None,
        parameters: dict[str, Any] | None = None,
    ) -> "Run":
        """Trigger a run and return its handle.

        ``params`` are the text values that ``${param.name}`` reads.
        ``parameters`` are the ones the pipeline declares, such as the
        keyword arguments of a ``@task``: the server checks them against the
        declaration and refuses the run if one is missing or has another type.
        A ``Decimal``, ``date``, ``datetime``, ``timedelta`` or ``bytes`` can be
        given as it is.

        ``pipeline`` is an internal id, logical pipeline_id, name, or an
        authored ``Pipeline`` object (its pipeline_id/name resolves).
        """
        identifier = pipeline
        if not isinstance(pipeline, str):
            identifier = getattr(pipeline, "pipeline_id", "") or getattr(pipeline, "name", "")
        remote = self.pipeline(str(identifier))
        body: dict[str, Any] = {}
        if params:
            body["params"] = params
        if parameters:
            body["parameters"] = {
                name: typed_value(value, name) for name, value in parameters.items()
            }
        response = self._request("POST", f"/api/pipelines/{remote['id']}/run", body=body)
        return Run(self, _extract_run_id(response))

    def run_handle(self, run_id: str) -> "Run":
        """Wrap an existing run id (from a log, another process, the UI)."""
        return Run(self, run_id)

    def _remote_id(self, pipeline: Any) -> str:
        identifier = pipeline
        if not isinstance(pipeline, str):
            identifier = getattr(pipeline, "pipeline_id", "") or getattr(pipeline, "name", "")
        return str(self.pipeline(str(identifier))["id"])

    def dry_run(self, pipeline: Any) -> dict[str, Any]:
        """Preview ``pipeline`` on up to 10 rows without recording a run.

        Returns the server's per-node results under ``"results"``, and
        ``"error"`` when a node failed (the results up to that point are
        still returned). It really runs the nodes that only read or compute
        (sources, code), against their real connections, but since core
        v0.19.0 it holds back every node that could write outside Brokoli
        (sinks, ``notify``, ``migrate``, ``bash``, ``dbt``, tasks, waits, and
        anything declaring the sink capability) and everything downstream of
        one, and it fires no hooks and leaves no run in history. A held node
        reports status ``"held"``; a node after one reports ``"not_run"``.
        ``pipeline`` resolves the same way as :meth:`run`.
        """
        payload = self._request(
            "POST", f"/api/pipelines/{self._remote_id(pipeline)}/dry-run", body={}
        )
        if not isinstance(payload, dict):
            raise APIError(f"malformed dry-run response: {payload!r}")
        return payload

    def backfill(
        self,
        pipeline: Any,
        start: "str | datetime.date | datetime.datetime",
        end: "str | datetime.date | datetime.datetime",
        *,
        force: bool = False,
    ) -> dict[str, Any]:
        """Run ``pipeline`` once per scheduled interval between ``start`` and
        ``end``, and return the server's plan.

        A ``datetime`` (or an RFC3339 string) is an exact instant; a
        ``date`` (or a ``YYYY-MM-DD`` string) is a whole day, with ``end``
        inclusive, as ``brokoli backfill`` treats it.

        A backfill always re-runs each interval in the range, succeeded or
        not: a re-do appends to history rather than being refused. ``force``
        is not about that; it skips the server's check that the pipeline
        references an interval at all (``${interval.start}``/``.end`` or
        ``${param.date}``). Without a reference, the server refuses the
        backfill, because every interval would run over identical data;
        ``force`` runs it anyway.
        """
        body: dict[str, Any] = {}
        for key, value in (("start", start), ("end", end)):
            field, text = _backfill_bound(key, value)
            body[field] = text
        if force:
            body["force"] = True
        payload = self._request(
            "POST", f"/api/pipelines/{self._remote_id(pipeline)}/backfill", body=body
        )
        if not isinstance(payload, dict):
            raise APIError(f"malformed backfill response: {payload!r}")
        return payload

    def resume(self, run_id: str, *, from_node: str | None = None) -> "Run":
        """Resume a finished run as a new run; see :meth:`Run.resume`."""
        return Run(self, run_id).resume(from_node=from_node)

    # ----------------------------------------------------------- observability

    def dlq(
        self,
        pipeline: Any,
        *,
        include_resolved: bool = False,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Dead-letter queue entries for ``pipeline``.

        ``pipeline`` resolves the same way ``run()`` does. Verification
        scripts use this to assert a clean DLQ after a cancel/retry
        matrix — nothing silently fell through to it.
        """
        identifier = pipeline
        if not isinstance(pipeline, str):
            identifier = getattr(pipeline, "pipeline_id", "") or getattr(pipeline, "name", "")
        remote = self.pipeline(str(identifier))
        query = {"limit": str(limit)}
        if include_resolved:
            query["include_resolved"] = "true"
        payload = self._request("GET", f"/api/pipelines/{remote['id']}/dlq", query=query)
        if not isinstance(payload, list):
            raise APIError(f"malformed DLQ response for {remote['id']}: {payload!r}")
        return [e for e in payload if isinstance(e, dict)]


def _backfill_bound(key: str, value: Any) -> tuple[str, str]:
    """The backfill request field and text for one bound.

    The server takes ``start``/``end`` as RFC3339 instants, and the older
    ``start_date``/``end_date`` as whole days, ``end_date`` inclusive.
    """
    if isinstance(value, datetime.datetime):
        if value.tzinfo is None:
            raise ValueError(f"backfill {key} {value!r} needs a timezone")
        return key, value.isoformat()
    if isinstance(value, datetime.date):
        return f"{key}_date", value.isoformat()
    if isinstance(value, str):
        try:
            datetime.date.fromisoformat(value)
        except ValueError:
            return key, value
        return f"{key}_date", value
    raise TypeError(f"backfill {key} must be a str, date or datetime, not {type(value).__name__}")


class Run:
    """Handle to one run: poll it, wait on it, cancel it, read its logs.

    Deliberately stateless beyond the id — every accessor asks the server,
    so two handles to the same run can never disagree with each other,
    only with time.
    """

    def __init__(self, client: Client, run_id: str) -> None:
        self.client = client
        self.id = run_id

    def __repr__(self) -> str:  # pragma: no cover - cosmetic
        return f"Run({self.id!r})"

    def detail(self) -> dict[str, Any]:
        """The run's full API object: status, error, node_runs, timings."""
        payload = self.client._request("GET", f"/api/runs/{self.id}")
        if not isinstance(payload, dict):
            raise APIError(f"malformed run response for {self.id}: {payload!r}")
        return payload

    def status(self) -> str:
        return str(self.detail().get("status", ""))

    def node_runs(self) -> list[dict[str, Any]]:
        return [nr for nr in (self.detail().get("node_runs") or []) if isinstance(nr, dict)]

    def wait(
        self,
        timeout: float = 600.0,
        poll_interval: float = 2.0,
        *,
        initial_poll_interval: float = 0.05,
        raise_on_failure: bool = False,
        visibility_grace: float = 2.0,
    ) -> dict[str, Any]:
        """Poll until the run is terminal; return its final API object.

        Polling starts at ``initial_poll_interval`` and backs off
        geometrically up to ``poll_interval``, which is a ceiling rather
        than a fixed cadence. A flat 2s cadence meant a run the server
        finished in 200ms was still reported about two seconds later, so
        the whole edit-run-look loop felt an order of magnitude slower
        than the engine is; short runs now return almost immediately
        while long ones settle back to the same one-request-per-2s load.

        For ``visibility_grace`` seconds after wait() starts, a 404 from
        the status poll means "not visible yet", not "gone" (sdk#72): a
        server that dispatches runs asynchronously can answer the trigger
        with the run id a moment before the run row is readable, and the
        fast first poll wins that race. After the grace window a 404 is
        real and raises exactly as before.

        Raises ``TimeoutError`` (stdlib) if the run is still live when the
        deadline passes, and ``RunFailed`` for a non-success terminal
        status when ``raise_on_failure`` is set — with the full final
        object attached either way there is something to assert on.
        """
        deadline = time.monotonic() + timeout
        grace_deadline = time.monotonic() + max(0.0, visibility_grace)
        interval = max(0.0, min(initial_poll_interval, poll_interval))
        last_status = ""
        while True:
            try:
                detail = self.detail()
            except APIError as exc:
                if exc.status != 404 or time.monotonic() >= grace_deadline:
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"run {self.id} never became visible within {timeout:.0f}s"
                    ) from None
                time.sleep(min(interval, remaining))
                interval = min(interval * 1.6, poll_interval)
                continue
            last_status = str(detail.get("status", ""))
            if last_status in TERMINAL_RUN_STATUSES:
                if raise_on_failure and last_status != "success":
                    raise RunFailed(detail)
                return detail
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"run {self.id} still {last_status!r} after {timeout:.0f}s")
            time.sleep(min(interval, remaining))
            interval = min(interval * 1.6, poll_interval)

    def resume(self, *, from_node: str | None = None) -> "Run":
        """Run this run again from where it stopped, as a new run.

        Without ``from_node`` the new run starts at the first failed node.
        With it, that node and everything downstream run again. Either
        way the earlier run's other node outputs are reused rather than
        recomputed. Returns the new run's handle.
        """
        body = {"from_node": from_node} if from_node else {}
        response = self.client._request("POST", f"/api/runs/{self.id}/resume", body=body)
        return Run(self.client, _extract_run_id(response))

    def cancel(self) -> dict[str, Any]:
        """Request cancellation. Terminal statuses arrive asynchronously —
        follow with ``wait()`` to observe the run actually settle."""
        payload = self.client._request("POST", f"/api/runs/{self.id}/cancel", body={})
        return payload if isinstance(payload, dict) else {}

    def logs(self, *, level: str | None = None, node: str | None = None) -> list[dict[str, Any]]:
        """The run's log entries, absorbing both response shapes."""
        query: dict[str, str] = {}
        if level:
            query["level"] = level
        if node:
            query["node_id"] = node
        payload = self.client._request("GET", f"/api/runs/{self.id}/logs", query=query or None)
        entries = _absorb_list(payload, "logs", "items")
        if entries is None:
            raise APIError(f"malformed logs response for {self.id}: {payload!r}")
        return [e for e in entries if isinstance(e, dict)]

    def node_preview(self, node_id: str) -> dict[str, Any]:
        """Sample rows and columns from ``node_id``'s output in this run.

        For spot-checking results (row values, whether a column landed)
        without exporting through a sink first. Raises ``APIError`` (404)
        if the node has no preview available — it may not have run yet,
        or preview capture may be disabled for it.
        """
        payload = self.client._request("GET", f"/api/runs/{self.id}/nodes/{node_id}/preview")
        if not isinstance(payload, dict) or "columns" not in payload or "rows" not in payload:
            raise APIError(f"malformed preview response for {self.id}/{node_id}: {payload!r}")
        return payload
