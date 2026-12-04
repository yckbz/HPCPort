"""Unified wait engine, persistent notices inbox, and MCP Task backing store.

Supports waiting on both Slurm batches ("b001", "sweep-v1") and background
gateway operations ("op:12") with priority groups:
  2  trigger as soon as any item in the group ends
  1  trigger when every item in the group ends
  0  never trigger alone; included in the result when another condition fires

Also triggers on batch failure rate > fail_frac (once per batch) and timeout_h.

For MCP clients supporting `io.modelcontextprotocol/tasks`, each wait backs a
durable row in `mcp_tasks`. For other clients, wait_sync() blocks up to
`config.WAIT_FOR_MAX_S` (with progress heartbeats) on its own thread pool and
falls back to background monitoring plus automatic notice delivery on
subsequent tool calls.
"""

from __future__ import annotations

import json
import math
import secrets
import threading
import time
from concurrent.futures import Executor, ThreadPoolExecutor

from .config import WAIT_FOR_MAX_S

PRIORITIES = (0, 1, 2)
TICK_S = 15.0
# Blocking waits get their own threads so they never starve the default pool,
# which serves every other tool call and the daemon's polling loop.
SYNC_WAIT_THREADS = 32
DEFAULT_POLL_INTERVAL_MS = 15000
DEFAULT_TTL_MS = 7 * 24 * 3600 * 1000


class _ReservedSlot(Executor):
    """Runs one call on the wait pool and frees its reserved slot when the call ends."""

    def __init__(self, waits: "Waits"):
        self._waits = waits
        self._used = False

    def submit(self, fn, /, *args, **kwargs):
        if self._used:
            raise RuntimeError("a reserved wait slot runs a single call")
        self._used = True
        try:
            fut = self._waits.sync_pool().submit(fn, *args, **kwargs)
        except BaseException:
            self._waits._free_slot()
            raise
        fut.add_done_callback(lambda _f: self._waits._free_slot())
        return fut

    def release_unused(self) -> None:
        """Free the slot if no call was ever submitted with it."""
        if not self._used:
            self._used = True
            self._waits._free_slot()


class WaitError(Exception):
    def __init__(self, code: str, **params):
        super().__init__(code)
        self.code = code
        self.params = params


def parse_op_item(item: str) -> int | None:
    if isinstance(item, str) and item.startswith("op:") and item[3:].isdigit():
        return int(item[3:])
    return None


def wait_items(groups: list[dict]) -> list[str]:
    return [i for g in groups for i in g["items"]]


def _due(groups: list[dict], ended: set[str]) -> bool:
    return any(
        (g["priority"] == 2 and any(i in ended for i in g["items"]))
        or (g["priority"] == 1 and all(i in ended for i in g["items"]))
        for g in groups
    )


class WaitService:
    def __init__(self, projects: dict, db, jobs, gateway, lock, clock=time.time):
        self.projects = projects
        self.db = db
        self.jobs = jobs
        self.gateway = gateway
        self.lock = lock
        self.now = clock
        self._cond = threading.Condition()
        self._sync_waiters: dict[int, dict | None] = {}
        self._released = threading.Event()
        self._sync_pool: ThreadPoolExecutor | None = None
        self._pool_lock = threading.Lock()
        self.sync_threads = SYNC_WAIT_THREADS
        self._slots_used = 0
        self.on_change = lambda project=None: None

    # ------------------------------------------------------------------ notices
    def notify(self, project: str, reason: str, subject: str, body: dict) -> int:
        """Record an unread notice for a project (called under or outside lock)."""
        with self.lock:
            nid = self.db.insert(
                "notices",
                project=project,
                reason=reason,
                subject=subject or "",
                body=json.dumps(body, ensure_ascii=False),
                created=self.now(),
            )
        return nid

    def pop_notices(self, project: str, session_key: str) -> list[dict]:
        """Return deduplicated unread notices since this session's cursor and advance it."""
        with self.lock:
            cur = self.db.one(
                "SELECT last_notice_id FROM session_cursors WHERE session_key = ? AND project = ?",
                (session_key, project),
            )
            if cur is None:
                # First contact of a brand-new session: initialize cursor at current head
                head = self.db.one(
                    "SELECT COALESCE(MAX(id), 0) AS m FROM notices WHERE project = ?",
                    (project,),
                )["m"]
                self.db.run(
                    "INSERT INTO session_cursors (session_key, project, last_notice_id, updated) "
                    "VALUES (?, ?, ?, ?) ON CONFLICT(session_key, project) DO NOTHING",
                    (session_key, project, head, self.now()),
                )
                return []
            rows = self.db.all(
                "SELECT id, reason, subject, body, created FROM notices "
                "WHERE project = ? AND id > ? ORDER BY id",
                (project, cur["last_notice_id"]),
            )
            if not rows:
                return []
            newest = rows[-1]["id"]
            self.db.run(
                "INSERT INTO session_cursors (session_key, project, last_notice_id, updated) "
                "VALUES (?, ?, ?, ?) ON CONFLICT(session_key, project) DO UPDATE SET "
                "last_notice_id = excluded.last_notice_id, updated = excluded.updated",
                (session_key, project, newest, self.now()),
            )
        # Keep only the newest notice per (reason, subject)
        dedup: dict[tuple[str, str], dict] = {}
        for r in rows:
            item = {
                "id": r["id"],
                "reason": r["reason"],
                "subject": r["subject"],
                "body": json.loads(r["body"]),
                "created": r["created"],
            }
            dedup[(r["reason"], r["subject"])] = item
        return sorted(dedup.values(), key=lambda x: x["id"])

    def init_cursor(self, project: str, session_key: str) -> None:
        with self.lock:
            cur = self.db.one(
                "SELECT 1 FROM session_cursors WHERE session_key = ? AND project = ?",
                (session_key, project),
            )
            if cur is None:
                head = self.db.one(
                    "SELECT COALESCE(MAX(id), 0) AS m FROM notices WHERE project = ?", (project,)
                )["m"]
                self.db.run(
                    "INSERT INTO session_cursors (session_key, project, last_notice_id, updated) "
                    "VALUES (?, ?, ?, ?)",
                    (session_key, project, head, self.now()),
                )

    # ------------------------------------------------------------------ items
    def _ended(self, project: str, item: str) -> bool:
        op_id = parse_op_item(item)
        if op_id is not None:
            op = self.gateway.op(op_id)
            return op is None or op["project"] != project or op["state"] != "running"
        s = self.jobs.summary(project, item)
        return s is None or s["finished"]

    def _validate_group(self, project: str, g: dict) -> dict:
        if not isinstance(g, dict):
            raise WaitError("bad_groups")
        priority = g.get("priority", 1)
        if isinstance(priority, bool) or priority not in PRIORITIES:
            raise WaitError("bad_priority", priority=priority)
        items = g.get("items")
        if not isinstance(items, (list, tuple)) or not items:
            raise WaitError("empty_group" if isinstance(items, (list, tuple)) else "bad_groups")
        out = []
        for raw in items:
            if not isinstance(raw, str) or not raw.strip():
                raise WaitError("bad_groups")
            item = raw.strip()
            op_id = parse_op_item(item)
            if op_id is not None:
                op = self.gateway.op(op_id)
                if op is None or op["project"] != project:
                    raise WaitError("unknown_op", id=op_id)
            else:
                if self.jobs.summary(project, item) is None:
                    raise WaitError("unknown_batch", batch=item)
            out.append(item)
        return {"items": out, "priority": priority}

    # ------------------------------------------------------------------ register
    def register(self, project: str, session_key: str, groups: list[dict] | None = None,
                 fail_frac: float | None = None, timeout_h: float | None = None,
                 note: str = "", replace_existing: bool = False) -> dict:
        """Register a wait under state lock; returns wait row info."""
        p = self.projects.get(project)
        if p is None:
            raise WaitError("unknown_project", project=project)
        if fail_frac is None:
            fail_frac = p.fail_frac
        else:
            if isinstance(fail_frac, bool):
                raise WaitError("bad_fail_frac")
            try:
                fail_frac = float(fail_frac)
            except (TypeError, ValueError):
                raise WaitError("bad_fail_frac")
        if not 0.0 <= fail_frac <= 1.0:
            raise WaitError("bad_fail_frac")
        explicit_timeout = timeout_h is not None
        if timeout_h is None:
            timeout_h = p.timeout_h
        else:
            if isinstance(timeout_h, bool):
                raise WaitError("bad_timeout")
            try:
                timeout_h = float(timeout_h)
            except (TypeError, ValueError):
                raise WaitError("bad_timeout")
        if not math.isfinite(timeout_h) or timeout_h <= 0:
            raise WaitError("bad_timeout")
        if note is None:
            note = ""
        elif not isinstance(note, str):
            note = str(note)

        if groups is None:
            items = self.jobs.unfinished_batches(project) + [
                "op:%d" % oid for oid in self.gateway.running_ops(project)
            ]
            groups = [{"items": items, "priority": 1}] if items else []
        else:
            if not isinstance(groups, (list, tuple)):
                raise WaitError("bad_groups")
            groups = [self._validate_group(project, g) for g in groups]

        seen: list[str] = []
        for i in wait_items(groups):
            if i in seen:
                raise WaitError("item_twice", item=i)
            seen.append(i)
        ended = {i for i in seen if self._ended(project, i)}
        if seen and len(ended) == len(seen):
            raise WaitError(
                "all_finished",
                summaries=[
                    s for s in (self.jobs.summary(project, i) for i in seen
                                if parse_op_item(i) is None) if s
                ],
                ops=[
                    self.gateway.op(parse_op_item(i)) for i in seen
                    if parse_op_item(i) is not None
                ],
            )
        for g in groups:
            if _due([g], ended):
                raise WaitError("group_ended", items=g["items"], priority=g["priority"])
        if not seen and not explicit_timeout:
            raise WaitError("nothing_to_wait")

        if replace_existing:
            old_waits = self.db.all(
                "SELECT id FROM waits WHERE project = ? AND session_key = ? AND state = 'active' "
                "AND NOT EXISTS (SELECT 1 FROM mcp_tasks t WHERE t.wait_id = waits.id)",
                (project, session_key),
            )
            if old_waits:
                for ow in old_waits:
                    self.db.update("waits", {"id": ow["id"]}, state="cancelled")
                with self._cond:
                    for ow in old_waits:
                        self._sync_waiters.pop(ow["id"], None)
                    self._cond.notify_all()

        now = self.now()
        wid = self.db.insert(
            "waits",
            project=project,
            session_key=session_key,
            groups=json.dumps(groups),
            fail_frac=fail_frac,
            timeout_at=now + timeout_h * 3600.0,
            timeout_h=timeout_h,
            note=note.strip(),
            state="active",
            created=now,
        )
        return {
            "id": wid,
            "project": project,
            "groups": groups,
            "fail_frac": fail_frac,
            "timeout_h": timeout_h,
            "timeout_at": now + timeout_h * 3600.0,
            "note": note.strip(),
        }

    # ------------------------------------------------------------------ evaluate
    def check(self, wait: dict) -> dict | None:
        project = wait["project"]
        groups = json.loads(wait["groups"])
        items = wait_items(groups)
        ended = {i for i in items if self._ended(project, i)}
        batches = [i for i in items if parse_op_item(i) is None]
        ops = [parse_op_item(i) for i in items if parse_op_item(i) is not None]
        body = {
            "wait_id": wait["id"],
            "project": project,
            "note": wait["note"],
            "groups": groups,
            "batches": batches,
            "ops": ops,
        }
        if items and (_due(groups, ended) or all(i in ended for i in items)):
            return dict(body, reason="done", finished=sorted(ended))
        for b in batches:
            s = self.jobs.summary(project, b)
            if s and not s["fail_alerted"] and s["fail_rate"] > wait["fail_frac"]:
                return dict(body, reason="fail", batch=b, rate=s["fail_rate"],
                            threshold=wait["fail_frac"])
        if self.now() >= wait["timeout_at"]:
            return dict(body, reason="timeout", timeout_h=wait["timeout_h"])
        return None

    def progress_message(self, wait: dict) -> str:
        project = wait["project"]
        items = wait_items(json.loads(wait["groups"]))
        parts = []
        for i in items:
            op_id = parse_op_item(i)
            if op_id is not None:
                op = self.gateway.op(op_id)
                parts.append("op:%d %s" % (op_id, op["state"] if op else "unknown"))
            else:
                s = self.jobs.summary(project, i)
                if s:
                    done = s["jobs"].get("done", 0)
                    parts.append("%s %d/%d done" % (i, done, s["n_jobs"]))
        return "; ".join(parts) or "waiting"

    def evaluate(self, render_result=None) -> list[dict]:
        """Evaluate all active waits under state lock; update linked tasks & sync waiters."""
        fired = []
        fail_batches: set[tuple[str, str]] = set()
        for w in self.db.all("SELECT * FROM waits WHERE state = 'active' ORDER BY id"):
            body = self.check(w)
            if body is None:
                # Refresh progress message on any linked MCP task
                task = self.db.one("SELECT task_id FROM mcp_tasks WHERE wait_id = ? "
                                   "AND status = 'working'", (w["id"],))
                if task:
                    self.db.update("mcp_tasks", {"task_id": task["task_id"]},
                                   status_message=self.progress_message(w), updated=self.now())
                continue
            if body["reason"] == "fail":
                fail_batches.add((w["project"], body["batch"]))
            self.db.update("waits", {"id": w["id"]}, state="fired",
                           result=json.dumps(body, ensure_ascii=False))
            rendered = render_result(body) if render_result else json.dumps(body)
            task = self.db.one("SELECT task_id FROM mcp_tasks WHERE wait_id = ? "
                               "AND status = 'working'", (w["id"],))
            if task:
                self.db.update(
                    "mcp_tasks", {"task_id": task["task_id"]},
                    status="completed",
                    status_message="Wait condition met (%s)" % body["reason"],
                    result_json=json.dumps({"text": rendered, "body": body}, ensure_ascii=False),
                    updated=self.now(),
                )
            with self._cond:
                inline = w["id"] in self._sync_waiters
                if inline:
                    self._sync_waiters[w["id"]] = body
                    self._cond.notify_all()
            if not inline and task is None:
                self.notify(
                    w["project"],
                    "wait_" + body["reason"],
                    "wait:%d" % w["id"],
                    body,
                )
            fired.append(body)
        for proj, batch in fail_batches:
            self.db.update("batches", {"project": proj, "batch": batch}, fail_alerted=1)
        return fired

    # ------------------------------------------------------------------ sync short wait
    def arm_sync_wait(self, wait_id: int) -> None:
        with self._cond:
            self._sync_waiters[wait_id] = None

    def sync_pool(self) -> ThreadPoolExecutor:
        """Thread pool reserved for blocking `wait_sync` calls; use it via `reserve_sync_slot()`."""
        with self._pool_lock:
            if self._sync_pool is None:
                self._sync_pool = ThreadPoolExecutor(
                    max_workers=self.sync_threads, thread_name_prefix="hpcport-wait")
            return self._sync_pool

    def reserve_sync_slot(self) -> _ReservedSlot | None:
        """Reserve a wait-pool thread for one blocking call, or None if all are taken.

        Never handing out more slots than the pool has threads means a blocking
        call starts at once instead of queueing behind other waits.
        """
        with self._pool_lock:
            if self._slots_used >= self.sync_threads:
                return None
            self._slots_used += 1
        return _ReservedSlot(self)

    def _free_slot(self) -> None:
        with self._pool_lock:
            self._slots_used -= 1

    def wake_sync_waiters(self) -> None:
        """Make every blocked `wait_sync` re-check its state now."""
        with self._cond:
            self._cond.notify_all()

    def notify_fired(self, body: dict) -> None:
        """Deliver a fired wait's result as a notice (its blocking caller is gone)."""
        self.notify(body["project"], "wait_" + body["reason"],
                    "wait:%d" % body["wait_id"], body)

    def release_sync_waits(self) -> None:
        """End every blocking wait now and from now on (daemon shutting down).

        The waits stay active and keep being monitored, so a restarted daemon
        delivers their results as notices.
        """
        self._released.set()
        self.wake_sync_waiters()

    def wait_sync(self, wait_id: int, wait_s: float, on_tick=None,
                  stop: threading.Event | None = None) -> dict | None:
        """Wait outside state lock up to min(wait_s, WAIT_FOR_MAX_S)s for wait_id to fire.

        Returns early once `stop` is set (the caller gave up; set it, then call
        `wake_sync_waiters()`), with the result if the wait fired meanwhile: a
        caller that gave up passes that to `notify_fired()` so it is not lost.
        Later firings of the disarmed wait are delivered as notices as usual.

        Lock order invariant: NEVER acquire `self.lock` while holding `self._cond`
        (evaluate() acquires `self.lock` -> `self._cond`), and NEVER invoke
        external `on_tick` callbacks while holding any lock.
        """
        limit = max(0.0, min(float(wait_s), WAIT_FOR_MAX_S))
        t0 = time.monotonic()
        deadline = t0 + limit
        with self._cond:
            if wait_id not in self._sync_waiters:
                self._sync_waiters[wait_id] = None

        while True:
            if stop is not None and stop.is_set():
                with self._cond:
                    return self._sync_waiters.pop(wait_id, None)
            # 1. Check in-memory wakeup first without acquiring self.lock
            with self._cond:
                val = self._sync_waiters.get(wait_id)
                if val is not None:
                    self._sync_waiters.pop(wait_id, None)
                    return val

            # 2. Check DB outside self._cond in case evaluate() fired or wait was cancelled
            with self.lock:
                w = self.db.one("SELECT state, result FROM waits WHERE id = ?", (wait_id,))
                if w and w["state"] == "fired" and w["result"]:
                    with self._cond:
                        self._sync_waiters.pop(wait_id, None)
                    return json.loads(w["result"])
                if w is None or w["state"] == "cancelled":
                    with self._cond:
                        self._sync_waiters.pop(wait_id, None)
                    return None

            left = deadline - time.monotonic()
            if left <= 0 or self._released.is_set():
                with self._cond:
                    return self._sync_waiters.pop(wait_id, None)

            with self._cond:
                if (self._sync_waiters.get(wait_id) is None and not self._released.is_set()
                        and not (stop is not None and stop.is_set())):
                    self._cond.wait(min(left, TICK_S))
                val = self._sync_waiters.get(wait_id)
                if val is not None:
                    self._sync_waiters.pop(wait_id, None)
                    return val

            if on_tick is not None and time.monotonic() < deadline:
                try:
                    with self.lock:
                        w = self.db.one("SELECT * FROM waits WHERE id = ?", (wait_id,))
                        msg = self.progress_message(w) if w else "waiting"
                    on_tick(time.monotonic() - t0, limit, msg)
                except Exception:
                    pass

    # ------------------------------------------------------------------ MCP Tasks store
    def create_task(self, project: str, wait_id: int,
                    poll_interval_ms: int = DEFAULT_POLL_INTERVAL_MS,
                    ttl_ms: int = DEFAULT_TTL_MS) -> dict:
        now = self.now()
        tid = "hpcp_" + secrets.token_hex(12)
        with self.lock:
            w = self.db.one("SELECT * FROM waits WHERE id = ?", (wait_id,))
            msg = self.progress_message(w) if w else "waiting"
            self.db.insert(
                "mcp_tasks",
                task_id=tid,
                project=project,
                wait_id=wait_id,
                status="working",
                status_message=msg,
                result_json=None,
                poll_interval_ms=poll_interval_ms,
                ttl_ms=ttl_ms,
                created=now,
                updated=now,
                expires_at=now + ttl_ms / 1000.0,
            )
            return self.get_task(tid)

    def get_task(self, task_id: str) -> dict | None:
        with self.lock:
            row = self.db.one("SELECT * FROM mcp_tasks WHERE task_id = ?", (task_id,))
            if row is None:
                return None
            if row["expires_at"] < self.now():
                return None
            if row["result_json"]:
                row["result"] = json.loads(row["result_json"])
            else:
                row["result"] = None
            return row

    def cancel_task(self, task_id: str) -> dict | None:
        with self.lock:
            row = self.db.one("SELECT * FROM mcp_tasks WHERE task_id = ?", (task_id,))
            if row is None:
                return None
            if row["status"] == "working":
                self.db.update("mcp_tasks", {"task_id": task_id}, status="cancelled",
                               status_message="Cancelled by client", updated=self.now())
                self.db.update("waits", {"id": row["wait_id"]}, state="cancelled")
            return self.get_task(task_id)

    def purge_expired_tasks(self) -> None:
        self.db.run("DELETE FROM mcp_tasks WHERE expires_at < ?", (self.now(),))
