"""Private HPCPort service for the SciX desktop plugin."""

from __future__ import annotations

import argparse
from contextlib import closing
import dataclasses
import fcntl
import hmac
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import sqlite3
import tempfile
from urllib.parse import unquote

import uvicorn
from starlette.datastructures import MutableHeaders
from starlette.requests import Request
from starlette.responses import JSONResponse

from . import config, messages, slurm
from . import prompts as P
from .cli import _write_atomic
from .daemon import Daemon
from .server import COOKIE_NAME, build_app
from .waits import parse_op_item, wait_items


def tool_definition(tool: dict) -> dict:
    """Adapt one MCP tool definition (name, description, inputSchema) to SciX."""
    name = tool["name"]
    schema = json.loads(json.dumps(tool["inputSchema"]))
    properties = schema.get("properties", {})
    for omitted in P.SCIX_OMITTED_ARGS.get(name, ()):
        properties.pop(omitted, None)
        if omitted in schema.get("required", ()):
            schema["required"].remove(omitted)
    for (owner, argument), description in P.SCIX_ARGS.items():
        if owner == name:
            properties[argument]["description"] = description
    description = tool["description"]
    if name in P.SCIX_TOOLS:
        description = P.SCIX_TOOLS[name].format(settle_s=P.SCIX_SETTLE_S)
    return {"name": name, "description": description, "inputSchema": schema}


class ImportBlocked(Exception):
    """The source contains work that its own daemon still owns."""


def source_summary(source: Path) -> dict:
    projects = list((source / "projects").glob("*.yaml"))
    database = (source / "state.db").is_file()
    return {"available": database or bool(projects), "projects": len(projects), "database": database}


def check_idle(db: sqlite3.Connection) -> None:
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    checks = {
        "jobs": ("state", slurm.ACTIVE),
        "ops": ("state", ("running",)),
        "approvals": ("state", ("pending",)),
        "waits": ("state", ("active",)),
    }
    for table, (column, statuses) in checks.items():
        if table in tables and db.execute(
            f"SELECT 1 FROM {table} WHERE {column} IN ({','.join('?' for _ in statuses)}) LIMIT 1",
            statuses,
        ).fetchone():
            raise ImportBlocked(f"Existing HPCPort has active {table}. Finish them before importing.")


def initialize_data(destination: Path, source: Path, ingest: bool) -> None:
    if destination.exists():
        raise FileExistsError("HPCPort has already been initialized in SciX.")
    if ingest and not source_summary(source)["available"]:
        raise FileNotFoundError("Existing HPCPort data could not be found.")
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".hpcport-import-", dir=destination.parent))
    try:
        if ingest:
            database = source / "state.db"
            if database.is_file():
                # SQLite reads the live WAL without checkpointing or modifying the source.
                with (
                    closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as original,
                    closing(sqlite3.connect(staging / "state.db")) as snapshot,
                ):
                    original.backup(snapshot)
                    check_idle(snapshot)
                    # An old approval is never a capability to execute a command in SciX.
                    if snapshot.execute(
                        "SELECT 1 FROM sqlite_master WHERE name = 'permission_grants'"
                    ).fetchone():
                        with snapshot:
                            snapshot.execute("DELETE FROM permission_grants WHERE used IS NULL")
                    # Historical op paths reference the original remote operation directory.
                    if snapshot.execute(
                        "SELECT 1 FROM sqlite_master WHERE name = 'ops'"
                    ).fetchone():
                        with snapshot:
                            snapshot.execute("UPDATE ops SET cleaned = 1")
            for name in ("projects", "clusters"):
                folder = source / name
                if folder.is_dir():
                    shutil.copytree(folder, staging / name)
            settings = source / "config.yaml"
            if settings.is_file():
                shutil.copyfile(settings, staging / settings.name)
        _write_atomic(staging / ".scix-initialized", "imported\n" if ingest else "new\n", 0o600)
        # Commit the complete snapshot in one rename.
        staging.rename(destination)
    finally:
        if staging.exists():
            shutil.rmtree(staging)


class SessionWatches:
    """Tracks delivery ownership; work and wait result state remain in HPCPort."""

    def __init__(self, daemon):
        self.daemon = daemon
        self.db = daemon.db
        self.identity = self.db.get_meta("scix_delivery_identity")
        if not self.identity:
            self.identity = secrets.token_hex(16)
            self.db.set_meta("scix_delivery_identity", self.identity)
        self.db.run("""
            CREATE TABLE IF NOT EXISTS scix_watches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_key TEXT NOT NULL,
                project TEXT NOT NULL,
                kind TEXT NOT NULL,
                subject TEXT NOT NULL,
                reported_problem INTEGER NOT NULL DEFAULT 0,
                UNIQUE(session_key, project, kind, subject)
            )
        """)
        self.db.run("""
            CREATE TABLE IF NOT EXISTS scix_deliveries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_key TEXT NOT NULL,
                project TEXT NOT NULL,
                kind TEXT NOT NULL,
                subject TEXT NOT NULL,
                status TEXT NOT NULL,
                text TEXT NOT NULL,
                acknowledged INTEGER NOT NULL DEFAULT 0,
                outcome TEXT
            )
        """)
        if "outcome" not in {row["name"] for row in self.db.all("PRAGMA table_info(scix_deliveries)")}:
            self.db.run("ALTER TABLE scix_deliveries ADD COLUMN outcome TEXT")
        self.db.run("""
            CREATE TABLE IF NOT EXISTS scix_cards (
                session_key TEXT NOT NULL,
                call_id TEXT NOT NULL,
                project TEXT NOT NULL,
                kind TEXT NOT NULL,
                subject TEXT NOT NULL,
                approval INTEGER,
                submit_no INTEGER,
                PRIMARY KEY (session_key, call_id)
            )
        """)

    def track(self, project, owner, kind, subject, *, call_id=None, approval=None,
              submit_no=None, wake=True):
        if subject is None:
            return
        subject = str(subject)
        with self.daemon.lock, self.db.transaction():
            if call_id:
                self.db.run(
                    "INSERT INTO scix_cards VALUES(?,?,?,?,?,?,?) "
                    "ON CONFLICT(session_key,call_id) DO UPDATE SET "
                    "project=excluded.project,kind=excluded.kind,subject=excluded.subject,"
                    "approval=excluded.approval,submit_no=excluded.submit_no",
                    (owner, unquote(call_id), project, kind, subject, approval, submit_no),
                )
            if kind == "op" and approval is not None:
                self.db.run(
                    "UPDATE scix_cards SET kind='op', subject=? WHERE session_key=? AND project=? "
                    "AND kind='approval' AND approval=?",
                    (subject, owner, project, approval),
                )
            if wake:
                self.db.run(
                    "INSERT OR IGNORE INTO scix_watches(session_key,project,kind,subject) VALUES(?,?,?,?)",
                    (owner, project, kind, subject),
                )

    def register_wait(self, project, owner, *, call_id, groups, fail_frac, timeout_h, note):
        with self.daemon.lock, self.db.transaction():
            if call_id:
                card = self.card_row(owner, unquote(call_id))
                if card and card["project"] == project and card["kind"] == "wait":
                    return int(card["subject"])
            wait = self.daemon.waits.register(
                project, owner, groups=groups, timeout_h=timeout_h, note=note,
                fail_frac=1.0 if fail_frac is None else fail_frac,
            )
            self.track(project, owner, "wait", wait["id"], call_id=call_id)
            self._claim_wait_members(owner, project, wait["groups"])
            return wait["id"]

    def _claim_wait_members(self, owner, project, groups):
        for item in wait_items(groups):
            op_id = parse_op_item(item)
            key = (owner, project, "batch", item) if op_id is None else (owner, project, "op", str(op_id))
            self.db.run(
                "DELETE FROM scix_watches WHERE session_key=? AND project=? AND kind=? AND subject=?",
                key,
            )
            self.db.run(
                "UPDATE scix_deliveries SET acknowledged=1 "
                "WHERE session_key=? AND project=? AND kind=? AND subject=? AND acknowledged=0",
                key,
            )

    def card_row(self, session, call_id):
        return self.db.one("SELECT * FROM scix_cards WHERE session_key=? AND call_id=?",
                           (session, call_id))

    def card_jobs(self, row):
        jobs = self.daemon.jobs.job_rows(row["project"], row["subject"])
        if row["submit_no"] is not None:
            return [item for item in jobs if item["submit_no"] == row["submit_no"]]
        return jobs

    def card(self, row, include_approval=False):
        project, kind, subject = row["project"], row["kind"], row["subject"]
        with self.daemon.lock:
            result = {"project": project, "kind": kind, "subject": subject, "active": False}
            approval = self.daemon.approvals.get(row["approval"]) if row["approval"] else None
            if approval:
                result["approval"] = {
                    key: approval[key] for key in ("id", "kind", "state", "summary", "comment")
                }
                if include_approval:
                    result["approval"]["detail"] = approval["detail"]
            if kind == "approval":
                result["status"] = approval["state"] if approval else "lost"
                # A gateway request can acquire an op ID after its approval is decided.
                result["active"] = result["status"] in ("pending", "approved")
            elif kind == "batch":
                batch = self.daemon.jobs.summary(project, subject)
                jobs = self.card_jobs(row)
                result["cluster"] = batch["cluster"] if batch else None
                result["title"] = batch["desc"] if batch else None
                result["jobs"] = [
                    {key: job[key] for key in ("id", "slurm_id", "script", "state", "exit_code")}
                    for job in jobs
                ]
                result["active"] = any(job["state"] in slurm.ACTIVE for job in jobs)
                if approval and approval["state"] == "pending":
                    result["status"] = "pending"
                elif not jobs:
                    result["status"] = approval["state"] if approval else "failed"
                elif result["active"]:
                    result["status"] = "running" if any(job["state"] == slurm.RUNNING for job in jobs) else "queued"
                elif any(job["state"] in slurm.FAILURES for job in jobs):
                    result["status"] = "failed"
                else:
                    result["status"] = "cancelled" if any(job["state"] == slurm.CANCELLED for job in jobs) else "completed"
            elif kind == "op":
                op = self.daemon.gateway.op(int(subject))
                if op is None:
                    result["status"] = "lost"
                    return result
                result.update(cluster=op["cluster"], operation=op["kind"], active=op["state"] == "running",
                              logs=op["kind"] == "exec", status=op["state"])
                if op["state"] != "running":
                    result["status"] = self.status(row)[0]
                    if op["kind"] == "transfer":
                        transfer = op["result"] or {}
                        result["detail"] = transfer.get("error") or transfer.get("head")
            else:
                wait = self.db.one("SELECT * FROM waits WHERE id = ? AND project = ?", (subject, project))
                result["active"] = bool(wait and wait["state"] == "active")
                result["status"] = "waiting" if result["active"] else self.status(row)[0]
                result["detail"] = self.daemon.waits.progress_message(wait) if result["active"] else self.status(row)[1]
            return result

    def outcome(self, project, kind, subject, status, revision=None):
        return json.dumps([self.identity, project, kind, str(subject), status, revision],
                          separators=(",", ":"))

    @staticmethod
    def operation_status(op):
        if op["state"] in ("running", "lost"):
            return op["state"]
        result = op["result"] or {}
        if result.get("stopped"):
            return "cancelled"
        if result.get("timeout"):
            return "timeout"
        return "completed" if result.get("rc") == 0 else "failed"

    @staticmethod
    def batch_status(batch):
        return "failed" if batch["fail_rate"] else "cancelled" if batch["jobs"].get(slurm.CANCELLED) else "completed"

    def operation_outcome(self, op):
        if op["state"] != "running":
            return self.outcome(op["project"], "op", op["id"], self.operation_status(op))

    def batch_outcome(self, batch):
        if batch["finished"]:
            return self.outcome(batch["project"], "batch", batch["batch"],
                                self.batch_status(batch), batch["changed"])

    def status(self, row):
        project, kind, subject = row["project"], row["kind"], row["subject"]
        if kind == "wait":
            item = self.db.one("SELECT state,result FROM waits WHERE id = ? AND project = ?", (subject, project))
            if item is None:
                return "lost", "The HPCPort wait record is unavailable."
            if item["state"] == "active":
                return None
            if not item["result"]:
                return item["state"], f"Wait #{subject} is {item['state']}."
            body = json.loads(item["result"])
            return body["reason"], messages.wait_fired(body, self.daemon)
        if kind == "op":
            op = self.daemon.gateway.op(int(subject))
            if op is None or op["project"] != project:
                return "lost", "The HPCPort operation record is unavailable."
            if op["state"] == "running":
                return None
            result = op["result"] or {}
            status = self.operation_status(op)
            return status, P.SCIX_OP_ENDED.format(id=subject, kind=op["kind"], status=status,
                                                  rc=result.get("rc"))
        if kind == "approval":
            item = self.daemon.approvals.get(int(subject))
            if item is None or item["project"] != project:
                return "lost", "The HPCPort approval record is unavailable."
            if item["state"] == "pending":
                return None
            state = item["state"]
            # A gateway approval grants one run of the exact request that asked for it.
            retry = P.SCIX_APPROVAL_RETRY if state == "approved" else ""
            return state, P.SCIX_APPROVAL_DECIDED.format(approval=subject, state=state, retry=retry)
        batch = self.daemon.jobs.summary(project, subject)
        if batch is None:
            return "lost", f"Batch {subject} is unavailable."
        if batch["finished"]:
            return self.batch_status(batch), messages.batch_line(batch)
        if not row["reported_problem"] and batch["cluster"] in self.daemon.unreachable():
            return "problem", f"HPCPort cannot currently reach {batch['cluster']} to check batch {subject}."
        threshold = self.daemon.projects.get(project)
        if threshold and not row["reported_problem"] and batch["fail_rate"] > threshold.fail_frac:
            return "problem", f"Batch {subject} exceeded its failure threshold ({batch['fail_rate']:.0%})."
        return None

    def delivery_outcome(self, row, status):
        project, kind, subject = row["project"], row["kind"], row["subject"]
        if kind == "batch" and status not in ("problem", "lost"):
            batch = self.daemon.jobs.summary(project, subject)
            if batch:
                return self.batch_outcome(batch)
        return self.outcome(project, kind, subject, status)

    def pending(self, session=None):
        with self.daemon.lock, self.db.transaction():
            # A group's members can acquire a watch while the group is open, for
            # example when new jobs are added to one of its batches.
            for wait in self.db.all(
                "SELECT w.session_key,w.project,w.groups FROM scix_watches s "
                "JOIN waits w ON w.id=CAST(s.subject AS INTEGER) AND w.project=s.project "
                "AND w.session_key=s.session_key WHERE s.kind='wait' "
                "AND (? IS NULL OR s.session_key=?)",
                (session, session),
            ):
                self._claim_wait_members(wait["session_key"], wait["project"], json.loads(wait["groups"]))
            for row in self.db.all(
                "SELECT * FROM scix_watches WHERE (? IS NULL OR session_key=?) ORDER BY id",
                (session, session),
            ):
                result = self.status(row)
                if result is None:
                    continue
                status, message = result
                self.db.insert(
                    "scix_deliveries",
                    session_key=row["session_key"],
                    project=row["project"],
                    kind=row["kind"],
                    subject=row["subject"],
                    status=status,
                    text=message[:4000],
                    outcome=self.delivery_outcome(row, status),
                )
                if status == "problem":
                    self.db.update("scix_watches", {"id": row["id"]}, reported_problem=1)
                else:
                    self.db.run("DELETE FROM scix_watches WHERE id = ?", (row["id"],))
            events = self.db.all(
                "SELECT * FROM scix_deliveries WHERE acknowledged=0 AND (? IS NULL OR session_key=?) "
                "ORDER BY id LIMIT 100",
                (session, session),
            )
            for event in events:
                event["delivery_key"] = f"{self.identity}:{event['id']}"
                if event["outcome"] is None:
                    current = self.status(dict(event, reported_problem=0))
                    if current and current == (event["status"], event["text"]):
                        event["outcome"] = self.delivery_outcome(event, event["status"])
                        self.db.update("scix_deliveries", {"id": event["id"]}, outcome=event["outcome"])
            return events

    def acknowledge(self, ids):
        with self.daemon.lock, self.db.transaction():
            for ident in ids:
                self.db.update("scix_deliveries", {"id": ident}, acknowledged=1)


class DesktopTransport:
    """Separate the privileged dashboard from the agent's MCP requests."""

    def __init__(self, daemon, token, start_loop=True):
        self.daemon = daemon
        self.token = token
        self.generation = secrets.token_urlsafe(16)
        self.watches = SessionWatches(daemon)
        daemon.scix_watches = self.watches
        self.app = build_app(daemon, start_loop=start_loop)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = MutableHeaders(scope=dict(scope))
        key = headers.get("x-hpcport-desktop", "")
        if not hmac.compare_digest(key, self.token):
            await JSONResponse({"error": "Unauthorized"}, status_code=401)(scope, receive, send)
            return
        path = scope["path"]
        method = scope["method"]
        if path == "/scix/projects" and method == "GET":
            cwd = Request(scope).query_params.get("cwd")
            with self.daemon.lock:
                self.daemon.settings.scan()
                projects = [
                    {"name": name, "cwd": str(project.local_dir) if project.local_dir else None,
                     "clusters": sorted(project.clusters)}
                    for name, project in sorted(self.daemon.projects.items())
                ]
                project = config.resolve_project_by_cwd(cwd, self.daemon.projects) if cwd and Path(cwd).is_absolute() else None
            await JSONResponse({"projects": projects, "project": project})(scope, receive, send)
            return
        if path in ("/scix/card", "/scix/card/logs", "/scix/card/decision"):
            query = Request(scope).query_params
            result = await self.serve_card(scope, receive, send, headers, path, method, query)
            if result is not None:
                await result(scope, receive, send)
            return
        if path == "/scix/deliveries" and scope["method"] == "GET":
            session = Request(scope).query_params.get("session")
            await JSONResponse(self.watches.pending(session))(scope, receive, send)
            return
        if path == "/scix/deliveries" and scope["method"] == "POST":
            ids = await Request(scope, receive).json()
            if not isinstance(ids, list) or len(ids) > 100 or any(type(ident) is not int for ident in ids):
                await JSONResponse({"error": "Invalid delivery IDs"}, status_code=400)(scope, receive, send)
            else:
                self.watches.acknowledge(ids)
                await JSONResponse({"ok": True})(scope, receive, send)
            return
        if path == "/scix/updates" and method == "GET":
            with self.daemon.lock:
                state = {"generation": self.generation, "revisions": dict(self.daemon.dashboard_revisions)}
            await JSONResponse(state)(scope, receive, send)
            return
        if path == "/mcp":
            headers["x-hpcport-scix-tool"] = "1"
        else:
            if (path.startswith(("/api/auth/pin", "/api/dashboard/open", "/p/"))
                    or not path.startswith(("/api/", "/static/")) and path != "/"):
                await JSONResponse({"error": "Not found"}, status_code=404)(scope, receive, send)
                return
            headers["cookie"] = f"{COOKIE_NAME}={self.daemon._cookie_value()}"
        if "x-hpcport-desktop" in headers:
            del headers["x-hpcport-desktop"]
        await self.app(dict(scope, headers=headers.raw), receive, send)

    async def serve_card(self, scope, receive, send, headers, path, method, query):
        row = self.watches.card_row(query.get("session"), query.get("call"))
        if row is None:
            return JSONResponse({"error": "HPCPort job card not found"}, status_code=404)
        if path == "/scix/card" and method == "GET":
            return JSONResponse(self.watches.card(row, include_approval=query.get("approval") == "1"))
        if path == "/scix/card/logs" and method == "GET":
            job_id = query.get("job", "")
            if row["kind"] == "op" and not job_id:
                endpoint = f"/api/ops/{row['subject']}/output"
            elif row["kind"] == "batch" and any(str(job["id"]) == job_id for job in self.watches.card_jobs(row)):
                endpoint = f"/api/job/{job_id}/files"
            else:
                return JSONResponse({"error": "Job logs not found on this card"}, status_code=404)
        elif path == "/scix/card/decision" and method == "POST":
            decision = query.get("decision")
            if not row["approval"] or decision not in ("approve", "reject"):
                return JSONResponse({"error": "No such approval on this card"}, status_code=404)
            endpoint = f"/api/approvals/{row['approval']}/{decision}"
        else:
            return JSONResponse({"error": "Method not allowed"}, status_code=405)
        headers["cookie"] = f"{COOKIE_NAME}={self.daemon._cookie_value()}"
        del headers["x-hpcport-desktop"]
        return await self.app(dict(scope, path=endpoint, raw_path=endpoint.encode(),
                                   query_string=b"", headers=headers.raw), receive, send)


def serve(home: Path, build: str | None = None):
    if not (home / ".scix-initialized").is_file():
        raise RuntimeError("HPCPort desktop storage is not initialized.")
    os.environ["HPCPORT_HOME"] = str(home)
    instance = config.daemon_instance_lock_file()
    instance.parent.mkdir(mode=0o700, exist_ok=True)
    with instance.open("a") as lock, socket.socket() as sock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        sock.bind(("127.0.0.1", 0))
        sock.listen(128)
        port = sock.getsockname()[1]
        token = secrets.token_urlsafe(32)
        daemon = Daemon(browser_opener=lambda _url: False)
        daemon.global_cfg = dataclasses.replace(daemon.global_cfg, port=port)
        transport = DesktopTransport(daemon, token)
        ready = config.run_dir() / "scix.json"
        record = {"port": port, "token": token, "protocol": 6}
        if build is not None:
            record["build"] = build
        _write_atomic(ready, json.dumps(record), 0o600)
        try:
            uvicorn.Server(uvicorn.Config(
                transport, log_level="warning", access_log=False, timeout_graceful_shutdown=3,
            )).run(sockets=[sock])
        finally:
            ready.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("discover", "initialize", "serve"))
    parser.add_argument("--data", required=True, type=Path)
    parser.add_argument("--source", type=Path, default=Path.home() / ".hpcport")
    parser.add_argument("--import-existing", action="store_true")
    # The plugin bundle this service was started from; the plugin replaces a service from another.
    parser.add_argument("--build")
    args = parser.parse_args()
    try:
        if args.action == "serve":
            serve(args.data, args.build)
            return
        if args.action == "initialize":
            initialize_data(args.data, args.source, args.import_existing)
        initialized = (args.data / ".scix-initialized").is_file()
        print(json.dumps({"initialized": initialized,
                          **(source_summary(args.source) if not initialized else {})}))
    except (ImportBlocked, FileNotFoundError, FileExistsError, sqlite3.DatabaseError) as error:
        print(json.dumps({"error": str(error)}))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
