"""Thin stdio-to-HTTP MCP bridge (`hpcport mcp`).

Allows any stdio-based MCP client (Codex, OpenCode, Antigravity, DSH, Claude
Code) to connect to the global HPCPort daemon without manually starting it:
  1. Ensures the global daemon is running (auto-starts in background under an
     flock lockfile if not yet reachable);
  2. Resolves the project from `--project` or by longest-prefix match of `cwd`
     against registered projects' `local_dir` (falls back to `/mcp` unbound
     mode so the agent can still call `open_dashboard` for setup);
  3. Proxies newline-delimited JSON-RPC between stdin/stdout and the daemon's
     Streamable HTTP endpoint, forwarding `Mcp-Session-Id` and SSE notifications.
"""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import secrets
import signal
import subprocess
import sys
import time
from functools import partial
from pathlib import Path

import httpx

from . import config


_MODERN_PROTOCOL_VERSION = "2026-07-28"
# Deadline for reopening an expired daemon session (both handshake requests).
_REOPEN_TIMEOUT_S = 30.0
# Deadline for cancelling in-flight requests when the client goes away.
_EXIT_CANCEL_TIMEOUT_S = 1.5


def _daemon_alive(port: int) -> bool:
    try:
        with httpx.Client(trust_env=False, timeout=1.5) as client:
            r = client.get("http://127.0.0.1:%d/api/health" % port)
            return r.status_code == 200
    except Exception:
        return False


def ensure_daemon(port: int | None = None, wait_s: float = 10.0) -> int:
    """Start the global daemon in the background if it is not already listening."""
    cfg = config.load_global_config()
    port = cfg.port if port is None else port
    if _daemon_alive(port):
        return port
    lock_path = config.daemon_lock_file()
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "a") as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        if _daemon_alive(port):
            return port
        log_path = config.run_dir() / "daemon.log"
        env = dict(os.environ)
        env.pop("HPCPORT_AGENT", None)
        log_fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(log_fd, "ab") as logf:
            proc = subprocess.Popen(
                [sys.executable, "-m", "hpcport.cli", "--port", str(port), "daemon"],
                stdin=subprocess.DEVNULL,
                stdout=logf,
                stderr=logf,
                env=env,
                start_new_session=True,
            )
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            if _daemon_alive(port):
                return port
            if proc.poll() is not None:
                break
            time.sleep(0.15)
    tail = ""
    try:
        lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
        if lines:
            tail = " (log: %s)" % " | ".join(lines[-3:])[-300:]
    except OSError:
        pass
    raise RuntimeError("HPCPort daemon did not start on port %d within %.1fs%s"
                       % (port, wait_s, tail))


def resolve_target(project: str | None = None, cwd: str | None = None) -> str | None:
    if project:
        return project.strip()
    presets = {}
    for name in config.list_preset_names():
        try:
            presets[name] = config.load_preset(name)
        except config.ConfigError:
            pass
    projects = {}
    for name in config.list_project_names():
        try:
            projects[name] = config.load_project(name, presets=presets)
        except config.ConfigError:
            pass
    return config.resolve_project_by_cwd(Path(cwd or os.getcwd()), projects)


def _parse_message(raw: str) -> dict:
    try:
        payload = json.loads(raw)
    except ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


def build_forward_headers(
    raw_json: str | dict,
    session_id: str | None = None,
    protocol_version: str | None = None,
    cwd: str | None = None,
    client_id: str | None = None,
) -> tuple[dict[str, str], str | None]:
    """Build HTTP headers for forwarding a stdio JSON-RPC line to Streamable HTTP."""
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    if session_id:
        headers["Mcp-Session-Id"] = session_id
    if cwd:
        headers.update(config.cwd_headers(cwd))
    if client_id:
        headers["X-HPCPort-Client"] = client_id
    detected_version = protocol_version
    method: str | None = None
    payload = _parse_message(raw_json) if isinstance(raw_json, str) else raw_json
    _NAME_KEYS = {"tools/call": "name", "prompts/get": "name", "resources/read": "uri"}
    name_val: str | None = None
    m = payload.get("method")
    if isinstance(m, str) and m:
        method = m
    params = payload.get("params")
    if isinstance(params, dict):
        if method in _NAME_KEYS:
            nv = params.get(_NAME_KEYS[method])
            if isinstance(nv, str) and nv:
                name_val = nv
        meta = params.get("_meta")
        if isinstance(meta, dict):
            pv = meta.get("io.modelcontextprotocol/protocolVersion")
            if isinstance(pv, str) and pv:
                detected_version = pv
    if detected_version == _MODERN_PROTOCOL_VERSION:
        headers["MCP-Protocol-Version"] = detected_version
        if method:
            headers["MCP-Method"] = method
        if name_val:
            headers["MCP-Name"] = name_val
    elif detected_version:
        headers["MCP-Protocol-Version"] = detected_version
    return headers, detected_version


def _http_error(status: int, body: str, reason: str) -> dict:
    """JSON-RPC error object for an HTTP error response from the daemon."""
    if body:
        try:
            parsed = json.loads(body)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict) and isinstance(parsed.get("error"), dict):
            return parsed["error"]
    return {
        "code": -32000,
        "message": "HTTP %d: %s" % (status, (body or reason or "error")[:300]),
    }


def _reply_for(body: str, content_type: str, req_id: object) -> dict:
    """Return the JSON-RPC reply to `req_id` in a JSON or SSE response body, else {}."""
    if "text/event-stream" in content_type:
        candidates: list[str] = []
        data: list[str] = []
        for line in body.splitlines():
            if line.startswith("data:"):
                data.append(line[5:].lstrip())
            elif not line.strip() and data:
                candidates.append("\n".join(data))
                data = []
        if data:
            candidates.append("\n".join(data))
    else:
        candidates = [body]
    for text in candidates:
        msg = _parse_message(text)
        if msg.get("id") == req_id and ("result" in msg or "error" in msg):
            return msg
    return {}


async def _run_bridge(url: str, cwd: str | None = None) -> None:
    session_id: str | None = None
    legacy_version: str | None = None
    # The client's last successful legacy `initialize` and the protocol version it
    # agreed, kept to reopen the session if the daemon forgets it (idle timeout or
    # restart): stdio clients never re-initialize on their own.
    init_message: dict | None = None
    init_version: object = None
    reopen_lock = asyncio.Lock()
    reopen_count = 0
    reopen_failures = 0
    # IDs of legacy requests in flight, and those of them the client cancelled:
    # a cancelled request is never resent on a reopened session.
    legacy_pending: set[int | str] = set()
    legacy_cancelled: set[int | str] = set()
    # Set once the client is gone: from then on nothing more is sent to the daemon
    # but the cancels for what is already in flight.
    closing = False
    client_id = "stdio-" + secrets.token_hex(8)
    write_lock = asyncio.Lock()
    in_flight: set[asyncio.Task[None]] = set()
    modern_requests: dict[int | str, asyncio.Task[None]] = {}
    handshake: asyncio.Task[None] | None = None

    async def emit(payload: str) -> None:
        async with write_lock:
            sys.stdout.write(payload.strip() + "\n")
            sys.stdout.flush()

    async def open_session(client: httpx.AsyncClient) -> tuple[str, str | None] | None:
        """Open a new daemon session with the client's own handshake; (id, version) or None."""
        nonlocal reopen_count
        assert init_message is not None
        reopen_count += 1
        open_id = "hpcport-bridge-reopen-%d" % reopen_count
        request = dict(init_message, id=open_id)
        headers, _ = build_forward_headers(request, cwd=cwd, client_id=client_id)
        notice = {"jsonrpc": "2.0", "method": "notifications/initialized"}
        try:
            resp = await client.post(url, content=json.dumps(request).encode("utf-8"),
                                     headers=headers)
            fresh = resp.headers.get("mcp-session-id")
            version = resp.headers.get("mcp-protocol-version")
            reply = _reply_for(resp.text, resp.headers.get("content-type", ""), open_id)
            result = reply.get("result")
            # Refuse a session the client did not agree to, e.g. after a daemon
            # upgrade that no longer offers the negotiated protocol version.
            if (not resp.is_success or not fresh or not isinstance(result, dict)
                    or result.get("protocolVersion") != init_version):
                return None
            note_headers, _ = build_forward_headers(
                notice, session_id=fresh, cwd=cwd, client_id=client_id)
            if version:
                note_headers.setdefault("MCP-Protocol-Version", version)
            done = await client.post(url, content=json.dumps(notice).encode("utf-8"),
                                     headers=note_headers)
        except httpx.HTTPError:
            return None
        return (fresh, version) if done.is_success else None

    async def reopen_session(client: httpx.AsyncClient, stale: str,
                             failures_seen: int) -> str | None:
        """Replace session `stale`, which the daemon answered 404 for.

        Replays the client's own `initialize` and `notifications/initialized`
        without showing the client either reply. Returns the session to retry
        on, or None if none could be opened; the stale ID is then kept, so a
        later request tries again rather than being sent without a session.
        A request sent before an attempt that failed (`failures_seen` is the
        failure count when it was sent) fails with it instead of trying again.
        """
        nonlocal session_id, legacy_version, reopen_failures
        async with reopen_lock:
            if closing:
                return None
            if session_id != stale:
                # Already replaced by a concurrent request or by the client itself.
                return session_id
            if init_message is None or reopen_failures != failures_seen:
                return None
            try:
                opened = await asyncio.wait_for(open_session(client), _REOPEN_TIMEOUT_S)
            except asyncio.TimeoutError:
                opened = None
            if opened is None:
                reopen_failures += 1
                return None
            if session_id != stale:
                # The client re-initialized meanwhile; keep its session.
                return session_id
            session_id, legacy_version = opened
            try:
                print("hpcport mcp: the daemon had dropped this session; reopened it",
                      file=sys.stderr, flush=True)
            except (OSError, ValueError):
                pass
            return session_id

    async def forward_one(
        client: httpx.AsyncClient,
        raw: str,
        message: dict,
        headers: dict[str, str],
        modern: bool,
        after_handshake: asyncio.Task[None] | None,
    ) -> None:
        nonlocal session_id, legacy_version
        if after_handshake is not None:
            await asyncio.shield(after_handshake)
        has_id = "id" in message
        req_id = message.get("id")
        method = message.get("method")
        # The daemon answers 404 to a request for a session it does not know
        # without running it, so such a request may be sent once more on a
        # reopened session. An `initialize` always opens a new session; the
        # client's replies to the daemon's own requests belong to the old one.
        may_reopen = (not modern and has_id and isinstance(method, str)
                      and method != "initialize")

        def cancelled() -> bool:
            return type(req_id) in (int, str) and req_id in legacy_cancelled
        if not modern:
            if session_id is not None and method != "initialize":
                headers["Mcp-Session-Id"] = session_id
            if legacy_version is not None:
                headers.setdefault("MCP-Protocol-Version", legacy_version)

        def note_initialized(text: str) -> None:
            nonlocal init_message, init_version
            if method != "initialize" or modern or session_id is None:
                return
            reply = _parse_message(text)
            result = reply.get("result")
            if reply.get("id") == req_id and isinstance(result, dict):
                init_message = message
                init_version = result.get("protocolVersion")

        async def relay(resp: httpx.Response) -> None:
            if resp.status_code >= 400:
                body = (await resp.aread()).decode("utf-8", errors="replace").strip()
                if has_id:
                    await emit(json.dumps({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": _http_error(resp.status_code, body, resp.reason_phrase),
                    }))
                return
            ctype = resp.headers.get("content-type", "")
            if "text/event-stream" in ctype:
                data_lines: list[str] = []
                async for sse_line in resp.aiter_lines():
                    if sse_line.startswith("data:"):
                        data_lines.append(sse_line[5:].lstrip())
                    elif sse_line == "" and data_lines:
                        msg = "\n".join(data_lines).strip()
                        data_lines.clear()
                        if msg:
                            note_initialized(msg)
                            await emit(msg)
                if data_lines:
                    msg = "\n".join(data_lines).strip()
                    if msg:
                        note_initialized(msg)
                        await emit(msg)
            else:
                body = (await resp.aread()).decode("utf-8", errors="replace").strip()
                if body:
                    if has_id and req_id is not None:
                        try:
                            parsed = json.loads(body)
                            if (isinstance(parsed, dict) and parsed.get("id") is None
                                    and "error" in parsed):
                                parsed["id"] = req_id
                                body = json.dumps(parsed)
                        except ValueError:
                            pass
                    note_initialized(body)
                    await emit(body)

        try:
            while True:
                if closing:
                    # Covers a first send held back by the handshake and a
                    # resend after a reopen: the client will read no reply.
                    return
                sent_session = None if modern else headers.get("Mcp-Session-Id")
                failures_seen = reopen_failures
                expired: tuple[int, str, str] | None = None
                async with client.stream("POST", url, content=raw.encode("utf-8"),
                                         headers=headers) as resp:
                    if not modern:
                        if resp.status_code == 404 and sent_session is not None:
                            if may_reopen:
                                body = (await resp.aread()).decode("utf-8", errors="replace")
                                expired = (resp.status_code, body.strip(), resp.reason_phrase)
                            elif init_message is None and session_id == sent_session:
                                session_id = None
                        elif method == "initialize" and resp.is_success:
                            session_id = resp.headers.get("mcp-session-id")
                            legacy_version = resp.headers.get("mcp-protocol-version")
                    if expired is None:
                        await relay(resp)
                if expired is None or cancelled():
                    return
                may_reopen = False
                fresh = await reopen_session(client, sent_session, failures_seen)
                if closing or cancelled():
                    # The client gave up on this request; it expects no reply.
                    return
                if fresh is None:
                    status, body, reason = expired
                    await emit(json.dumps({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": _http_error(status, body, reason),
                    }))
                    return
                headers["Mcp-Session-Id"] = fresh
                if legacy_version is not None:
                    headers.setdefault("MCP-Protocol-Version", legacy_version)
        except Exception as e:
            # Return a JSON-RPC internal error if this was a request with an id
            if has_id:
                await emit(json.dumps({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32603, "message": "HPCPort bridge error: %s" % e},
                }))

    async def cancel_in_flight(client: httpx.AsyncClient) -> None:
        """Cancel at the daemon the legacy requests still in flight; the client is gone.

        The daemon does not notice a dropped connection by itself, so without
        this a blocking `wait_for` would hold its thread for its full `wait_s`
        and hand any result to a closed connection. Cancelled, it stops at once
        and its result arrives as a notice instead. Requests not sent yet, or
        waiting to be resent on a reopened session, are never sent.
        """
        nonlocal closing
        closing = True
        sid = session_id
        ids = [i for i in legacy_pending if i not in legacy_cancelled]
        legacy_cancelled.update(legacy_pending)
        if sid is None or not ids:
            return

        async def cancel(request_id: int | str) -> None:
            note = {"jsonrpc": "2.0", "method": "notifications/cancelled",
                    "params": {"requestId": request_id}}
            headers, _ = build_forward_headers(note, session_id=sid, cwd=cwd,
                                               client_id=client_id)
            if legacy_version is not None:
                headers.setdefault("MCP-Protocol-Version", legacy_version)
            await client.post(url, content=json.dumps(note).encode("utf-8"), headers=headers)

        try:
            await asyncio.wait_for(
                asyncio.gather(*(cancel(i) for i in ids), return_exceptions=True),
                _EXIT_CANCEL_TIMEOUT_S)
        except asyncio.TimeoutError:
            pass

    def request_done(task: asyncio.Task[None], request_id: int | str | None,
                     legacy_id: int | str | None) -> None:
        in_flight.discard(task)
        if request_id is not None and modern_requests.get(request_id) is task:
            del modern_requests[request_id]
        if legacy_id is not None:
            legacy_pending.discard(legacy_id)
            legacy_cancelled.discard(legacy_id)

    async with httpx.AsyncClient(trust_env=False, timeout=None) as client:
        loop = asyncio.get_running_loop()
        terminating: list[asyncio.Task[None]] = []

        def die_by_sigterm() -> None:
            # Restore the default action and re-raise, so the process ends
            # exactly as it would have without this handler.
            loop.remove_signal_handler(signal.SIGTERM)
            os.kill(os.getpid(), signal.SIGTERM)

        async def cancel_then_die() -> None:
            try:
                await cancel_in_flight(client)
            finally:
                die_by_sigterm()

        def on_sigterm() -> None:
            if terminating:  # a second SIGTERM: stop waiting
                die_by_sigterm()
                return
            terminating.append(asyncio.ensure_future(cancel_then_die()))

        try:
            loop.add_signal_handler(signal.SIGTERM, on_sigterm)
        except (NotImplementedError, RuntimeError, ValueError):
            pass  # not the main thread: keep the default action

        try:
            while line := await asyncio.to_thread(sys.stdin.readline):
                raw = line.strip()
                if not raw:
                    continue
                message = _parse_message(raw)
                headers, version = build_forward_headers(message, cwd=cwd, client_id=client_id)
                modern = version == _MODERN_PROTOCOL_VERSION
                method = message.get("method")

                if method == "notifications/cancelled":
                    params = message.get("params")
                    target_id = params.get("requestId") if isinstance(params, dict) else None
                    if type(target_id) in (int, str) and target_id in modern_requests:
                        # Modern HTTP cancels by closing the response stream.
                        modern_requests[target_id].cancel()
                        continue
                    if type(target_id) in (int, str) and target_id in legacy_pending:
                        legacy_cancelled.add(target_id)
                    if modern or session_id is None:
                        continue

                # Only legacy requests depend on the ordered handshake.
                task = asyncio.create_task(
                    forward_one(client, raw, message, headers, modern, None if modern else handshake)
                )
                if not modern and method in ("initialize", "notifications/initialized"):
                    handshake = task
                in_flight.add(task)
                req_id = message.get("id")
                tracked_id = req_id if modern and type(req_id) in (int, str) else None
                if tracked_id is not None:
                    modern_requests[tracked_id] = task
                legacy_id = (req_id if not modern and type(req_id) in (int, str)
                             and isinstance(method, str) and method != "initialize"
                             and req_id not in legacy_pending
                             else None)
                if legacy_id is not None:
                    legacy_pending.add(legacy_id)
                task.add_done_callback(partial(request_done, request_id=tracked_id,
                                               legacy_id=legacy_id))
        finally:
            try:
                # stdin closed: the client is gone.
                await cancel_in_flight(client)
            finally:
                tasks = tuple(in_flight)
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)


def serve_stdio(project: str | None = None, port: int | None = None) -> int:
    actual_port = ensure_daemon(port=port)
    cwd = os.getcwd()
    proj = resolve_target(project=project, cwd=cwd)
    if proj:
        url = "http://127.0.0.1:%d/p/%s/mcp" % (actual_port, proj)
        bridge_cwd = None
    else:
        url = "http://127.0.0.1:%d/mcp" % actual_port
        bridge_cwd = cwd
    try:
        asyncio.run(_run_bridge(url, cwd=bridge_cwd))
    except KeyboardInterrupt:
        pass
    return 0
