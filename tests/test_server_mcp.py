"""Integration tests for MCP HTTP routing, MCP Tasks extension, notices, auth, and REST API."""

from __future__ import annotations

import asyncio
import json
import os
import re
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from threading import Event, Thread

import httpx
import pytest
import uvicorn
from starlette.testclient import TestClient

from hpcport import config
from hpcport.daemon import Daemon
from hpcport.server import build_app
from hpcport.stdio_bridge import resolve_target
from tests.fake_slurm import FakeSlurmExecutor


def _make_app(hpc_home, tmp_path):
    remote = tmp_path / "remote"
    remote.mkdir()
    local_dir = tmp_path / "local"
    local_dir.mkdir()
    ex = FakeSlurmExecutor(tmp_path / "bin")
    opened = []
    d = Daemon(executors={"gpu01": ex}, browser_opener=lambda url: opened.append(url) or True)
    d.cli_token = "secret-cli-token"
    d.settings.create_preset("gpu01", {
        "connect": "local", "scheduler": "slurm", "partitions": ["a100"],
        "max_jobs": 4, "projects_root": str(remote),
    })
    d.settings.create_preset("bare1", {
        "connect": "local", "scheduler": "none", "projects_root": str(remote),
    })
    d.settings.create_project("demo", local_dir=str(local_dir))
    d.attach_cluster("demo", "gpu01", root=str(remote / "demo_slurm"))
    d.attach_cluster("demo", "bare1", root=str(remote / "demo_bare"))
    app = build_app(d, start_loop=False)
    return d, ex, app, opened, remote, local_dir


def _mcp_init_legacy(client: TestClient, path: str) -> str:
    r = client.post(
        path,
        headers={"Accept": "application/json, text/event-stream"},
        json={
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "test-legacy-client", "version": "1.0"},
            },
        },
    )
    assert r.status_code == 200, r.text
    sid = r.headers.get("mcp-session-id")
    assert sid
    r2 = client.post(
        path,
        headers={"Accept": "application/json, text/event-stream", "Mcp-Session-Id": sid},
        json={"jsonrpc": "2.0", "method": "notifications/initialized"},
    )
    assert r2.status_code in (200, 202)
    return sid


def _mcp_call_modern(client: TestClient, path: str, req_id: int, method: str,
                     params: dict, with_tasks: bool = True, sid: str | None = None):
    meta = {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientInfo": {"name": "test-modern", "version": "1.0"},
    }
    if with_tasks:
        meta["io.modelcontextprotocol/clientCapabilities"] = {
            "extensions": {"io.modelcontextprotocol/tasks": {}}
        }
    p = dict(params)
    p["_meta"] = meta
    headers = {
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": "2026-07-28",
        "MCP-Method": method,
    }
    if method == "tools/call" and "name" in p:
        headers["MCP-Name"] = p["name"]
    if sid:
        headers["Mcp-Session-Id"] = sid
    r = client.post(
        path,
        headers=headers,
        json={"jsonrpc": "2.0", "id": req_id, "method": method, "params": p},
    )
    assert r.status_code == 200, r.text
    return r.json(), r.headers.get("mcp-session-id") or sid


def test_mcp_discover_advertises_tasks_extension(hpc_home, tmp_path):
    _, _, app, _, _, _ = _make_app(hpc_home, tmp_path)
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        body, _ = _mcp_call_modern(client, "/p/demo/mcp", 1, "server/discover", {})
        caps = body["result"]["capabilities"]
        assert "io.modelcontextprotocol/tasks" in (caps.get("extensions") or {})


def _mcp_call(client: TestClient, path: str, sid: str, req_id: int, method: str,
              params: dict):
    r = client.post(
        path,
        headers={"Accept": "application/json, text/event-stream", "Mcp-Session-Id": sid},
        json={"jsonrpc": "2.0", "id": req_id, "method": method, "params": params},
    )
    assert r.status_code == 200, r.text
    return r.json()


def test_mcp_tools_tasks_extension_and_notices(hpc_home, tmp_path):
    d, ex, app, opened, remote, _ = _make_app(hpc_home, tmp_path)
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        # 1. Modern 2026-07-28 Tasks-capable client
        _, sid_tasks = _mcp_call_modern(client, "/p/demo/mcp", 1, "server/discover", {})

        # Run a background command on bare1
        r_exec, sid_tasks = _mcp_call_modern(client, "/p/demo/mcp", 2, "tools/call", {
            "name": "remote_exec",
            "arguments": {"cluster": "bare1", "command": "sleep 20", "background": True},
        }, sid=sid_tasks)
        text = r_exec["result"]["content"][0]["text"]
        assert "op:1" in text

        # wait_for on Tasks-capable client returns durable task handle!
        r_wait, sid_tasks = _mcp_call_modern(client, "/p/demo/mcp", 3, "tools/call", {
            "name": "wait_for",
            "arguments": {"groups": [{"items": ["op:1"], "priority": 1}]},
        }, sid=sid_tasks)
        res = r_wait["result"]
        assert res["resultType"] == "task"
        assert res["status"] == "working"
        tid = res["taskId"]

        # Poll tasks/get -> still working
        r_get, _ = _mcp_call_modern(client, "/p/demo/mcp", 4, "tasks/get",
                                    {"taskId": tid}, sid=sid_tasks)
        assert r_get["result"]["status"] == "working"

        # Stop op:1 -> evaluate -> tasks/get transitions to completed with text payload!
        d.gateway.stop("demo", 1, by="user")
        r_get2, _ = _mcp_call_modern(client, "/p/demo/mcp", 5, "tasks/get",
                                     {"taskId": tid}, sid=sid_tasks)
        assert r_get2["result"]["status"] == "completed"
        assert "Wait #" in r_get2["result"]["result"]["content"][0]["text"]

        # Test tasks/cancel on another background op
        r_exec_c, sid_tasks = _mcp_call_modern(client, "/p/demo/mcp", 6, "tools/call", {
            "name": "remote_exec",
            "arguments": {"cluster": "bare1", "command": "sleep 20", "background": True},
        }, sid=sid_tasks)
        assert "op:2" in r_exec_c["result"]["content"][0]["text"]
        r_wait_c, sid_tasks = _mcp_call_modern(client, "/p/demo/mcp", 7, "tools/call", {
            "name": "wait_for",
            "arguments": {"groups": [{"items": ["op:2"], "priority": 1}]},
        }, sid=sid_tasks)
        tid_c = r_wait_c["result"]["taskId"]
        r_cancel, _ = _mcp_call_modern(client, "/p/demo/mcp", 8, "tasks/cancel",
                                       {"taskId": tid_c}, sid=sid_tasks)
        assert r_cancel["result"]["status"] == "cancelled"
        d.gateway.stop("demo", 2, by="user")

        # 2. Legacy / Non-Tasks client (Codex/OpenCode/DSH style): short-wait falls back + notices
        sid_plain = _mcp_init_legacy(client, "/p/demo/mcp")
        r_bg3 = _mcp_call(client, "/p/demo/mcp", sid_plain, 10, "tools/call", {
            "name": "remote_exec",
            "arguments": {"cluster": "bare1", "command": "sleep 20", "background": True},
        })
        assert "op:3" in r_bg3["result"]["content"][0]["text"]

        r_sw = _mcp_call(client, "/p/demo/mcp", sid_plain, 11, "tools/call", {
            "name": "wait_for",
            "arguments": {"groups": [{"items": ["op:3"], "priority": 1}], "wait_s": 0.05},
        })
        assert "Still running" in r_sw["result"]["content"][0]["text"]

        # User stops op:3 -> next tool call automatically prepends [HPCPort notices]!
        d.gateway.stop("demo", 3, by="user")
        r_jobs = _mcp_call(client, "/p/demo/mcp", sid_plain, 12, "tools/call", {
            "name": "jobs", "arguments": {},
        })
        jobs_text = r_jobs["result"]["content"][0]["text"]
        assert "[HPCPort notices]" in jobs_text
        assert "op:3" in jobs_text

        # 3. info tool returns attached servers, roots, and budget status
        r_info = _mcp_call(client, "/p/demo/mcp", sid_plain, 121, "tools/call", {
            "name": "info", "arguments": {},
        })
        info_text = r_info["result"]["content"][0]["text"]
        assert "gpu01 (slurm)" in info_text
        assert "bare1 (bare SSH" in info_text

        # 4. propose_preset via MCP queues a preset approval
        r_prop = _mcp_call(client, "/p/demo/mcp", sid_plain, 13, "tools/call", {
            "name": "propose_preset",
            "arguments": {
                "cluster": "gpu01",
                "changes": {"guide": "Use module load cuda/12.2"},
                "summary": "verified on login node",
            },
        })
        assert "Proposed preset update" in r_prop["result"]["content"][0]["text"]

        # 4. open_dashboard opens authenticated URL in daemon without leaking code to agent
        r_dash = _mcp_call(client, "/p/demo/mcp", sid_plain, 14, "tools/call", {
            "name": "open_dashboard", "arguments": {"tab": "approvals"},
        })
        dash_text = r_dash["result"]["content"][0]["text"]
        assert "Opened the HPCPort Web dashboard" in dash_text
        assert "code=" not in dash_text
        assert len(opened) >= 1 and "code=" in opened[-1]


def test_stdio_bridge_resolve_and_headers(hpc_home, tmp_path):
    from hpcport.stdio_bridge import build_forward_headers, resolve_target

    d, _, _, _, _, local_dir = _make_app(hpc_home, tmp_path)
    sub = local_dir / "nested" / "subdir"
    sub.mkdir(parents=True)
    assert resolve_target(cwd=str(sub)) == "demo"
    assert resolve_target(project="explicit", cwd=str(sub)) == "explicit"
    assert resolve_target(cwd=str(tmp_path)) is None

    hdrs, ver = build_forward_headers(json.dumps({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {
            "name": "wait_for",
            "arguments": {},
            "_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28"},
        },
    }))
    assert ver == "2026-07-28"
    assert hdrs["MCP-Protocol-Version"] == "2026-07-28"
    assert hdrs["MCP-Method"] == "tools/call"
    assert hdrs["MCP-Name"] == "wait_for"

    # Non-ASCII working directories travel percent-encoded (header values are
    # Latin-1 on the wire); ASCII ones also keep the plain header for old daemons.
    from hpcport import config as cfg
    for cwd, plain in (("/Users/me/\u9879\u76ee a%b", False), ("/Users/me/proj a", True)):
        hdrs, _ = build_forward_headers('{"jsonrpc": "2.0", "id": 1, "method": "ping"}', cwd=cwd)
        for value in hdrs.values():
            value.encode("ascii")
        assert ("X-HPCPort-Cwd" in hdrs) is plain
        assert cfg.cwd_from_headers(lambda name: {k.lower(): v for k, v in hdrs.items()}.get(name)) == cwd


def test_retire_project_preserves_history_and_reserves_name(hpc_home, tmp_path):
    d, ex, app, _, remote, local = _make_app(hpc_home, tmp_path)
    d.settings.create_project("parent", str(tmp_path))
    nested = local / "nested"
    nested.mkdir()
    d.settings.create_project("nested", str(nested))
    local_file = local / "data.txt"
    local_file.write_text("local sample")
    workdir = remote / "demo_slurm"
    script = workdir / "train.sh"
    script_text = "#!/bin/bash\n#SBATCH -p a100\n#SBATCH -n 2\n#SBATCH -t 00:05:00\necho sample\n"
    script.write_text(script_text)
    vf = config.project_file("demo")
    saved_config = vf.read(), vf.versions()
    header = {"X-HPCPort-UI": "1"}
    url = "/api/projects/demo/retirement"

    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        assert client.get(url).status_code == 401
        assert client.post(url, headers={"Authorization": "Bearer secret-cli-token"}).status_code == 403
        assert client.post("/api/auth/pin", json={"pin": d.pairing_pin}, headers=header).status_code == 200
        assert client.post(url, json={}).status_code == 403
        assert client.post(url, json={}, headers=header).status_code == 400
        sid = _mcp_init_legacy(client, "/p/demo/mcp")
        args = {"cluster": "gpu01", "workdir": str(workdir), "scripts": ["train.sh"],
                "desc": "research job", "batch": "experiment", "wait_s": 0}
        _mcp_call(client, "/p/demo/mcp", sid, 2, "tools/call", {"name": "submit", "arguments": args})
        approval = d.approvals.list(project="demo")[0]
        preview = client.get(url).json()
        assert preview["binding"] == {"local_dir": str(local.resolve()), "next_project": "parent"}
        assert set(preview["blockers"]) == {"jobs", "approvals"}
        conflict = client.post(url, json={"binding": preview["binding"]}, headers=header)
        assert conflict.status_code == 409 and conflict.json()["code"] == "project_busy"
        assert client.post(
            f"/api/approvals/{approval['id']}/approve",
            json={"always": True, "comment": "approved experiment"}, headers=header,
        ).status_code == 200
        d.cycle(force=True)
        job = d.jobs.job_rows("demo", "experiment")[0]
        assert job["slurm_id"] and "jobs" in client.get(url).json()["blockers"]
        ex.finish(job["slurm_id"], "COMPLETED", "0:0", run_s=5.0)
        d.cycle(force=True)
        assert d.submits.standing("demo")
        assert d.jobs.job_rows("demo", "experiment")[0]["state"] == "done"

        for index in range(31):
            batch = f"older-{index:02d}"
            d.db.insert("batches", project="demo", batch=batch, cluster="gpu01",
                        workdir=str(workdir), desc=batch, created=index + 1)
            d.db.insert("jobs", project="demo", batch=batch, cluster="gpu01",
                        submit_no=index + 2, workdir=str(workdir), script="train.sh",
                        state="done", t_register=index + 1, changed=index + 1)
        shared = d.approvals.request(None, "proposal", "unrelated global edit", {})
        assert len(client.get("/api/jobs?project=demo").json()["batches"]) == 30
        assert resolve_target(cwd=str(local)) == "demo"
        assert client.get(url).json()["blockers"] == []
        binding = {"binding": preview["binding"]}
        assert client.post(url, json=binding, headers=header).json() == {"retired": "demo"}
        assert client.post(url, json=binding, headers=header).json() == {"retired": "demo"}

        state = client.get("/api/state").json()
        assert state["retired_projects"] == ["demo"]
        assert {p["name"] for p in state["projects"]} == {"parent", "nested"}
        assert d.submits.standing("demo") is None
        assert d.approvals.get(shared)["state"] == "pending"
        history = client.get("/api/jobs?project=demo").json()
        assert len(history["batches"]) == 32 and history["standing"] is None
        assert history["truncated"] == {"batches": None, "ops": None}
        assert client.get("/api/jobs/demo/experiment").json()["jobs"][0]["id"] == job["id"]
        assert "echo sample" in client.get(f"/api/job/{job['id']}/files").json()["script"]
        decisions = client.get("/api/approvals?project=demo&all=1").json()["approvals"]
        assert [a["id"] for a in decisions] == [approval["id"]]
        assert decisions[0]["comment"] == "approved experiment"
        for req_id, tool in enumerate(("info", "jobs", "submit"), start=3):
            body = _mcp_call(client, "/p/demo/mcp", sid, req_id, "tools/call", {
                "name": tool, "arguments": args if tool == "submit" else {},
            })
            assert body["result"]["isError"] is True
            assert "has been retired" in body["result"]["content"][0]["text"]
        assert resolve_target(cwd=str(local)) == "parent"
        assert resolve_target(cwd=str(nested)) == "nested"
        assert client.get("/api/projects/demo/mcp-snippets").status_code == 404

    assert (vf.read(), vf.versions()) == saved_config
    assert local_file.read_text() == "local sample"
    assert script.read_text() == script_text
    d.db.close()
    restarted = Daemon(executors={"gpu01": ex})
    with TestClient(build_app(restarted, start_loop=False), base_url="http://127.0.0.1:8765") as client:
        assert client.post("/api/auth/pin", json={"pin": restarted.pairing_pin}, headers=header).status_code == 200
        for name in ("demo", "Demo"):
            recreate = client.post("/api/projects", json={"name": name}, headers=header)
            assert recreate.status_code == 409 and recreate.json()["code"] == "project_retired"
        assert "demo" not in restarted.projects
        assert client.get("/api/state").json()["retired_projects"] == ["demo"]
        assert len(client.get("/api/jobs?project=demo").json()["batches"]) == 32
        assert restarted.submits.standing("demo") is None
        assert resolve_target(cwd=str(local)) == "parent"
    restarted.db.close()


def test_retire_project_revalidates_binding_and_waits_for_in_flight_request(hpc_home, tmp_path, monkeypatch):
    d, _, app, _, _, local = _make_app(hpc_home, tmp_path)
    header = {"X-HPCPort-UI": "1"}
    url = "/api/projects/demo/retirement"
    entered, release = Event(), Event()
    run = d.gateway.exec

    def paused_exec(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return run(*args, **kwargs)

    monkeypatch.setattr(d.gateway, "exec", paused_exec)
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        assert client.post("/api/auth/pin", json={"pin": d.pairing_pin}, headers=header).status_code == 200
        before = client.get(url).json()
        assert before["binding"]["next_project"] is None
        assert client.post("/api/projects", json={"name": "parent", "local_dir": str(tmp_path)},
                           headers=header).status_code == 200
        changed = client.post(url, json={"binding": before["binding"]}, headers=header)
        assert changed.status_code == 409 and changed.json()["code"] == "binding_changed"
        binding = changed.json()["preview"]["binding"]
        assert binding == {"local_dir": str(local.resolve()), "next_project": "parent"}

        sid = _mcp_init_legacy(client, "/p/demo/mcp")
        with ThreadPoolExecutor(max_workers=1) as pool:
            task = pool.submit(_mcp_call, client, "/p/demo/mcp", sid, 2, "tools/call", {
                "name": "remote_exec", "arguments": {"cluster": "bare1", "command": "echo completed"},
            })
            try:
                assert entered.wait(5)
                assert d.db.one("SELECT 1 FROM ops WHERE project = 'demo'") is None
                denied = client.post(url, json={"binding": binding}, headers=header)
                assert denied.status_code == 409
                assert denied.json()["preview"]["blockers"] == ["requests"]
            finally:
                release.set()
            assert "completed" in task.result(timeout=5)["result"]["content"][0]["text"]
        assert client.post(url, json={"binding": binding}, headers=header).status_code == 200


def test_retire_project_checks_durable_blockers_and_rolls_back_on_failure(hpc_home, tmp_path, monkeypatch):
    d, _, _, _, _, _ = _make_app(hpc_home, tmp_path)
    d.settings.create_project("plain")
    assert d.project_retirement_preview("plain") == {
        "binding": {"local_dir": None, "next_project": None}, "blockers": [],
    }
    op = d.db.insert("ops", project="demo", kind="transfer", cluster="bare1", spec="{}",
                     limit_s=120, state="running", started=d.now())
    detection = {"cluster": "gpu01", "slurm_id": "123456"}
    d.db.insert("unregistered", **detection, project="demo", workdir="/work",
                first_seen=d.now(), active=1)
    with d.lock:
        wait = d.waits.register("demo", "test", timeout_h=0.25)
        task = d.waits.create_task("demo", wait["id"])
    preview = d.project_retirement_preview("demo")
    assert set(preview["blockers"]) == {"unregistered", "operations", "waits"}
    d.db.update("ops", {"id": op}, state="ended")
    d.db.update("unregistered", detection, active=0)
    assert d.project_retirement_preview("demo")["blockers"] == ["waits"]
    d.waits.cancel_task(task["task_id"])
    assert d.project_retirement_preview("demo")["blockers"] == []
    standing = {"limits": {"total_jobs": 50}, "after_job": 0}
    d.db.set_meta("standing:demo", json.dumps(standing))

    def fail_clear(*args, **kwargs):
        raise OSError("injected failure")

    with monkeypatch.context() as patch:
        patch.setattr(d.jobs, "clear_roots", fail_clear)
        with pytest.raises(OSError, match="injected failure"):
            d.retire_project("demo", preview["binding"])
    assert d.submits.standing("demo") == standing
    assert d.db.one("SELECT 1 FROM retired_projects WHERE name = 'demo'") is None
    assert d.submits.history("demo") == []
    assert "demo" in d.projects and "demo" in config.list_project_names()
    assert d.retire_project("demo", preview["binding"]) == {"retired": "demo"}
    assert d.submits.standing("demo") is None
    assert [(e["action"], e["origin"]) for e in d.submits.history("demo")] == [("revoked", "retire")]
    assert d.db.one("SELECT 1 FROM notices WHERE reason = 'standing_changed'") is None



def test_web_standing_budget_api(hpc_home, tmp_path):
    d, ex, app, opened, remote, _ = _make_app(hpc_home, tmp_path)
    limits = {"core_hours": 50, "gpu_hours": None, "total_jobs": 10,
              "total_core_hours": 500, "total_gpu_hours": None}
    ui = {"X-HPCPort-UI": "1"}
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        d.open_dashboard(tab="jobs")
        client.get(opened[-1].split("127.0.0.1:8765")[1], follow_redirects=False)

        def put(body, c=client, headers=ui):
            rev = c.get("/api/standing/demo", headers=headers).json()["rev"]
            return c.put("/api/standing/demo", json=dict({"rev": rev}, **body), headers=headers)

        budget = client.get("/api/state").json()["budgets"]["demo"]
        assert budget["standing"] is None and budget["approval"] is True
        assert budget["defaults"]["total_jobs"] == 500 and budget["rev"] == 0

        r = put({"mode": "adjust", "limits": limits})
        assert r.status_code == 400 and r.json()["code"] == "standing_missing"
        r = put({"mode": "grant", "limits": limits})
        assert r.status_code == 200, r.text
        assert r.json()["standing"]["limits"] == limits and r.json()["rev"] > 0
        r = put({"mode": "grant", "limits": limits})
        assert r.status_code == 400 and r.json()["code"] == "standing_exists"
        r = put({"mode": "adjust", "limits": {"total_jobs": 3}})
        assert r.status_code == 400 and r.json()["code"] == "bad_limits"
        r = client.put("/api/standing/demo", json={"mode": "adjust", "limits": limits}, headers=ui)
        assert r.status_code == 400 and r.json()["code"] == "bad_option"     # rev is required
        r = client.put("/api/standing/demo", json={"mode": "adjust", "limits": limits, "rev": 0},
                       headers=ui)
        assert r.status_code == 400 and r.json()["code"] == "budget_stale"

        # Out-of-range numbers are refused with 400 before anything is written
        raw = ('{"mode":"adjust","rev":%d,"limits":{"core_hours":1e400,"gpu_hours":null,'
               '"total_jobs":10,"total_core_hours":NaN,"total_gpu_hours":null}}'
               % client.get("/api/standing/demo").json()["rev"])
        r = client.put("/api/standing/demo", content=raw,
                       headers=dict(ui, **{"Content-Type": "application/json"}))
        assert r.status_code == 400 and r.json()["code"] == "bad_limit"
        assert d.submits.standing("demo")["limits"] == limits

        # Web users adjust without resetting; the history says who changed what
        r = put({"mode": "adjust", "limits": dict(limits, total_jobs=20)})
        assert r.json()["changed"] is True
        hist = client.get("/api/standing/demo").json()["history"]
        assert [(h["action"], h["origin"]) for h in hist] == [("adjusted", "web"), ("granted", "web")]
        assert client.get("/api/jobs?project=demo").json()["standing"]["history"] == hist
        state_budget = client.get("/api/state").json()["budgets"]["demo"]
        assert state_budget["standing"]["limits"]["total_jobs"] == 20

        cli = TestClient(app)
        cli_hdr = {"Authorization": "Bearer secret-cli-token"}
        r = put({"mode": "adjust", "limits": limits}, c=cli, headers=cli_hdr)
        assert r.status_code == 200 and d.submits.history("demo")[0]["origin"] == "cli"

        # With web_only_approval, the CLI token (reachable by local agents) cannot grant budget
        client.patch("/api/config", json={"web_only_approval": True}, headers=ui)
        rev = d.submits.rev("demo")
        assert cli.put("/api/standing/demo", json={"mode": "adjust", "limits": limits, "rev": rev},
                       headers=cli_hdr).status_code == 403
        assert cli.delete("/api/standing/demo", headers=cli_hdr).status_code == 403
        assert client.delete("/api/standing/demo", headers=ui).json() == {"revoked": True}
        assert d.submits.history("demo")[0]["action"] == "revoked"

        r = client.put("/api/standing/ghost", json={"mode": "grant", "limits": limits, "rev": 0},
                       headers=ui)
        assert r.status_code == 400 and r.json()["code"] == "unknown_project"


def test_web_auth_csrf_and_web_only_approval(hpc_home, tmp_path):
    d, ex, app, opened, remote, _ = _make_app(hpc_home, tmp_path)
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        # Unauthenticated API denied
        assert client.get("/api/state").status_code == 401

        # Daemon opens browser with single-use code -> exchange sets HttpOnly cookie
        d.open_dashboard(tab="settings")
        exchange_path = opened[-1].split("127.0.0.1:8765")[1]
        r_ex = client.get(exchange_path, follow_redirects=False)
        assert r_ex.status_code == 302
        assert re.fullmatch(r"/\?v=[0-9a-f]{16}#settings", r_ex.headers["location"])
        assert "hpcport_session" in client.cookies

        # Authenticated GET succeeds
        st = client.get("/api/state")
        assert st.status_code == 200
        assert len(st.json()["projects"]) == 1

        # Mutating Web POST without X-HPCPort-UI header is blocked (CSRF protection)
        assert client.post("/api/poll", json={}).status_code == 403
        assert client.post("/api/poll", json={}, headers={"X-HPCPort-UI": "1"}).status_code == 200

        # MCP config snippets endpoint works for all target agents
        snips = client.get("/api/projects/demo/mcp-snippets").json()["snippets"]
        for key in ("codex", "opencode", "antigravity", "dsh", "claude_code"):
            assert key in snips
            assert snips[key]["scope"] in ("global", "project")
        # Global snippets rely on cwd matching: one entry serves every project, so the
        # project name must not be baked into the copied config.
        for key in ("codex", "opencode", "claude_code"):
            assert snips[key]["scope"] == "global"
            assert "demo" not in snips[key]["code"]
            assert "--project" not in snips[key]["code"]
            assert "demo" in snips[key]["alt"]
        assert snips["dsh"]["scope"] == "project"
        assert "/p/demo/mcp" in snips["dsh"]["code"]
        # Antigravity may start servers outside the workspace, so it stays pinned.
        assert snips["antigravity"]["scope"] == "project"
        assert json.loads(snips["antigravity"]["code"])["mcpServers"]["hpcport"]["args"][-3:] == [
            "mcp", "--project", "demo"]

        # Enable web_only_approval -> CLI token cannot approve, read PIN, OR weaken config/policies!
        client.patch("/api/config", json={"web_only_approval": True},
                     headers={"X-HPCPort-UI": "1"})
        aid = d.settings.propose_preset("demo", "gpu01", {"guide": "new"}, "add note")["approval"]
        cli_client = TestClient(app)
        cli_hdr = {"Authorization": "Bearer secret-cli-token"}
        r_cli_pin = cli_client.get("/api/auth/pin", headers=cli_hdr)
        assert r_cli_pin.status_code == 403
        assert "hpcport daemon" in r_cli_pin.json()["error"]
        # CLI cannot disable web_only_approval or mutate project/preset policies
        assert cli_client.patch(
            "/api/config", json={"web_only_approval": False}, headers=cli_hdr,
        ).status_code == 403
        assert d.global_cfg.web_only_approval is True
        assert cli_client.patch(
            "/api/projects/demo", json={"changes": {"submit": {"approval": False}}}, headers=cli_hdr,
        ).status_code == 403
        assert cli_client.patch(
            "/api/presets/gpu01", json={"changes": {"gateway_allow": ["outside"]}}, headers=cli_hdr,
        ).status_code == 403
        r_cli = cli_client.post(
            "/api/approvals/%d/approve" % aid, json={}, headers=cli_hdr,
        )
        assert r_cli.status_code == 403
        r_web = client.post(
            "/api/approvals/%d/approve" % aid,
            json={"comment": "ok"},
            headers={"X-HPCPort-UI": "1"},
        )
        assert r_web.status_code == 200
        assert r_web.json()["state"] == "approved"
        # Web session CAN still toggle web_only_approval back off
        assert client.patch(
            "/api/config", json={"web_only_approval": False}, headers={"X-HPCPort-UI": "1"},
        ).status_code == 200
        assert d.global_cfg.web_only_approval is False


def test_cli_blocks_agent_env(hpc_home):
    p = subprocess.run(
        [sys.executable, "-m", "hpcport.cli", "approvals"],
        env={"PATH": "/usr/bin:/bin", "PYTHONPATH": "src", "HPCPORT_AGENT": "1",
             "HPCPORT_HOME": str(hpc_home)},
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True,
    )
    assert p.returncode != 0
    assert "not for agents" in p.stderr


def test_cli_doctor_ports_and_aliases(hpc_home):
    from hpcport.cli import build_parser

    p = build_parser()
    # --port accepted both before and after subcommand
    assert p.parse_args(["--port", "9001", "daemon", "--open"]).port == 9001
    assert p.parse_args(["daemon", "--port", "9002", "--open"]).port == 9002
    assert p.parse_args(["daemon", "--open"]).open is True
    assert p.parse_args(["ui", "--tab", "settings"]).tab == "settings"
    assert p.parse_args(["pin", "--port", "9003"]).port == 9003
    assert p.parse_args(["snippets", "demo", "--agent", "codex"]).agent == "codex"
    assert p.parse_args(["project", "add", "demo", "--local-dir", "/tmp"]).dir == "/tmp"
    assert p.parse_args(["preset", "list"]).sub == "list"
    assert p.parse_args(["cluster", "detach", "demo", "gpu01"]).sub == "detach"

    r = subprocess.run(
        [sys.executable, "-m", "hpcport.cli", "doctor", "--json"],
        env={"PATH": "/usr/bin:/bin", "PYTHONPATH": "src", "HPCPORT_HOME": str(hpc_home)},
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True,
    )
    assert r.returncode == 0, r.stderr
    info = json.loads(r.stdout)
    assert info["home"] == str(hpc_home)
    assert "python" in info and "port" in info


def test_unbound_dynamic_cwd_detach_and_internal_job_cancel(hpc_home, tmp_path):
    d, ex, app, opened, remote, local_dir = _make_app(hpc_home, tmp_path)
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        # 1. Dynamic X-HPCPort-Cwd resolution on unbound /mcp endpoint
        r_init = client.post(
            "/mcp",
            headers={"Accept": "application/json, text/event-stream",
                     "X-HPCPort-Cwd": str(local_dir)},
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize",
                  "params": {"protocolVersion": "2025-11-25", "capabilities": {},
                             "clientInfo": {"name": "cwd-test", "version": "1.0"}}},
        )
        assert r_init.status_code == 200
        sid = r_init.headers["mcp-session-id"]
        client.post(
            "/mcp",
            headers={"Accept": "application/json, text/event-stream", "Mcp-Session-Id": sid},
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
        )
        r_info = client.post(
            "/mcp",
            headers={"Accept": "application/json, text/event-stream",
                     "Mcp-Session-Id": sid, "X-HPCPort-Cwd": str(local_dir)},
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                  "params": {"name": "info", "arguments": {}}},
        )
        assert r_info.status_code == 200
        assert "project `demo`" in r_info.json()["result"]["content"][0]["text"]

        # A client that starts the bridge outside every project (e.g. from $HOME) is told
        # which directory it sent and how to pin the project, by info and by project tools.
        elsewhere = str(tmp_path / "not-a-project")
        for rid, name in ((3, "info"), (4, "jobs")):
            r = client.post(
                "/mcp",
                headers={"Accept": "application/json, text/event-stream",
                         "Mcp-Session-Id": sid, "X-HPCPort-Cwd": elsewhere},
                json={"jsonrpc": "2.0", "id": rid, "method": "tools/call",
                      "params": {"name": name, "arguments": {}}},
            )
            text = r.json()["result"]["content"][0]["text"]
            assert "`%s`" % elsewhere in text, (name, text)
            assert "--project <name>" in text, (name, text)

        # Non-ASCII directories (sent percent-encoded) are matched and reported intact.
        from urllib.parse import quote
        cn_dir = tmp_path / "\u4e2d\u6587\u9879\u76ee"
        cn_dir.mkdir()
        d.settings.create_project("cn", str(cn_dir))
        for rid, cwd, expect in ((5, cn_dir / "\u5b50\u76ee\u5f55", "project `cn`"),
                                 (6, tmp_path / "\u672a\u767b\u8bb0", "`%s`" % (tmp_path / "\u672a\u767b\u8bb0"))):
            r = client.post(
                "/mcp",
                headers={"Accept": "application/json, text/event-stream",
                         "Mcp-Session-Id": sid, "X-HPCPort-Cwd-Encoded": quote(str(cwd))},
                json={"jsonrpc": "2.0", "id": rid, "method": "tools/call",
                      "params": {"name": "info", "arguments": {}}},
            )
            assert expect in r.json()["result"]["content"][0]["text"]

        # 2. Authenticate Web client
        client.post("/api/auth/pin", json={"pin": d.pairing_pin}, headers={"X-HPCPort-UI": "1"})

        # 3. Trying to delete an in-use preset returns human-readable error message
        r_inuse = client.delete("/api/presets/bare1", headers={"X-HPCPort-UI": "1"})
        assert r_inuse.status_code == 400
        assert "still attached to project" in r_inuse.json()["error"]

        # 4. Detaching a cluster with an active unapproved job is blocked (cluster_busy),
        #    cancelling that job via #<internal_id> works, then detach succeeds!
        wd = remote / "demo_slurm" / "run2"
        wd.mkdir(parents=True, exist_ok=True)
        (wd / "job.sh").write_text(
            "#!/bin/bash\n#SBATCH --partition=a100\n#SBATCH --cpus-per-task=2\n"
            "#SBATCH --time=00:30:00\necho ok\n",
            encoding="utf-8",
        )
        d.jobs.submit("demo", "gpu01", str(wd), ["job.sh"], "pending job", wait_s=0)
        jrow = d.db.one("SELECT * FROM jobs ORDER BY id DESC LIMIT 1")
        assert jrow["slurm_id"] is None

        r_busy = client.delete("/api/projects/demo/clusters/gpu01", headers={"X-HPCPort-UI": "1"})
        assert r_busy.status_code == 400
        assert "Cannot detach" in r_busy.json()["error"]

        # Cancel unapproved job by #<internal_id>
        r_can = client.post(
            "/api/cancel",
            json={"project": "demo", "job_ids": ["#%d" % jrow["id"]], "comment": "cancel test"},
            headers={"X-HPCPort-UI": "1"},
        )
        assert r_can.status_code == 200
        assert "#%d" % jrow["id"] in r_can.json()["result"]["cancelled"]

        # Now detach gpu01 & bare1 cleanly!
        r_det = client.delete("/api/projects/demo/clusters/gpu01", headers={"X-HPCPort-UI": "1"})
        assert r_det.status_code == 200
        r_det2 = client.delete("/api/projects/demo/clusters/bare1", headers={"X-HPCPort-UI": "1"})
        assert r_det2.status_code == 200
        assert client.delete("/api/presets/bare1", headers={"X-HPCPort-UI": "1"}).status_code == 200


def test_web_ui_static_assets_and_rest_lifecycle(hpc_home, tmp_path):
    d, ex, app, opened, remote, _ = _make_app(hpc_home, tmp_path)
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        # Static assets served publicly (auth is enforced on /api/*)
        r_idx = client.get("/")
        assert r_idx.status_code == 200
        assert "HPCPort" in r_idx.text
        assert r_idx.headers["cache-control"] == "no-cache"
        assets = dict(re.findall(r'(/static/app\.(?:css|js))\?v=([0-9a-f]{16})', r_idx.text))
        assert set(assets) == {"/static/app.css", "/static/app.js"}
        assert len(set(assets.values())) == 1
        revision = assets["/static/app.js"]
        for asset in ("/static/app.css", "/static/app.js", "/static/i18n.js"):
            asset += "?v=" + revision
            ra = client.get(asset)
            assert ra.status_code == 200, asset

        # Authenticate via PIN
        r_pin = client.post("/api/auth/pin", json={"pin": d.pairing_pin},
                            headers={"X-HPCPort-UI": "1"})
        assert r_pin.status_code == 200
        assert client.get("/api/auth/status").json()["authenticated"] is True

        # Create, test, update, restore, and delete a bare SSH preset via Web API
        r_cp = client.post(
            "/api/presets",
            json={"name": "lab4090", "data": {
                "connect": "local", "scheduler": "none", "projects_root": str(remote),
            }},
            headers={"X-HPCPort-UI": "1"},
        )
        assert r_cp.status_code == 200
        r_test = client.post("/api/presets/lab4090/test", json={},
                             headers={"X-HPCPort-UI": "1"})
        assert r_test.status_code == 200
        assert r_test.json()["ok"] is True

        r_up = client.patch(
            "/api/presets/lab4090",
            json={"changes": {"guide": "4x RTX 4090 workstation"}},
            headers={"X-HPCPort-UI": "1"},
        )
        assert r_up.status_code == 200
        assert r_up.json()["version"] == 2

        r_rest = client.post(
            "/api/presets/lab4090/restore",
            json={"version": 1},
            headers={"X-HPCPort-UI": "1"},
        )
        assert r_rest.status_code == 200
        assert r_rest.json()["version"] == 3

        r_del = client.delete("/api/presets/lab4090", headers={"X-HPCPort-UI": "1"})
        assert r_del.status_code == 200

        # Submit a job, approve it, write fake stdout, and verify /api/job/{id}/files
        wd = remote / "demo_slurm" / "run1"
        wd.mkdir(parents=True, exist_ok=True)
        (wd / "job.sh").write_text(
            "#!/bin/bash\n#SBATCH --partition=a100\n#SBATCH --cpus-per-task=4\n"
            "#SBATCH --time=01:00:00\necho hi\n",
            encoding="utf-8",
        )
        r_sub = d.jobs.submit("demo", "gpu01", str(wd), ["job.sh"], "test run", wait_s=0)
        client.post(
            "/api/approvals/%d/approve" % r_sub["approval"],
            json={}, headers={"X-HPCPort-UI": "1"},
        )
        d.cycle(force=True)
        jrow = d.db.one("SELECT * FROM jobs ORDER BY id DESC LIMIT 1")
        assert jrow and jrow["slurm_id"]
        (wd / ("slurm-%s.out" % jrow["slurm_id"])).write_text("hello from slurm\n", encoding="utf-8")
        r_files = client.get("/api/job/%d/files" % jrow["id"])
        assert r_files.status_code == 200
        jf = r_files.json()
        assert "#SBATCH --cpus-per-task=4" in jf["script"]
        assert "hello from slurm" in jf["stdout"]

        # Jobs & Audit endpoints respond cleanly
        assert client.get("/api/jobs?project=demo").status_code == 200
        assert client.get("/api/audit?project=demo").status_code == 200


def test_web_jobs_list_reports_entries_left_out(hpc_home, tmp_path):
    d, _, app, _, remote, _ = _make_app(hpc_home, tmp_path)
    workdir = str(remote / "demo_slurm")

    def add_batch(name, state, changed):
        d.db.insert("batches", project="demo", batch=name, cluster="gpu01",
                    workdir=workdir, desc=name, created=changed)
        d.db.insert("jobs", project="demo", batch=name, cluster="gpu01", submit_no=1,
                    workdir=workdir, script="run.sh", state=state,
                    t_register=changed, changed=changed)

    def add_op():
        d.db.insert("ops", project="demo", kind="exec", cluster="bare1",
                    spec=json.dumps({"command": "true"}), limit_s=60, state="ended",
                    started=1)

    add_batch("live", "running", 1)
    for i in range(30):
        add_batch(f"done-{i:02d}", "done", i + 2)
    for _ in range(100):
        add_op()
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        assert client.post("/api/auth/pin", json={"pin": d.pairing_pin},
                           headers={"X-HPCPort-UI": "1"}).status_code == 200
        # Exactly at the caps: everything is listed and nothing is reported missing.
        r = client.get("/api/jobs?project=demo").json()
        assert len(r["batches"]) == 31 and len(r["ops"]) == 100
        assert r["truncated"] == {"batches": None, "ops": None}

        # One past the caps: the oldest finished batch and the oldest op (id 1) are left
        # out, while the unfinished batch stays listed first.
        add_batch("oldest", "failed", 0)
        add_op()
        r = client.get("/api/jobs?project=demo").json()
        names = [b["batch"] for b in r["batches"]]
        assert names[:2] == ["live", "done-29"] and len(names) == 31 and "oldest" not in names
        assert [o["id"] for o in r["ops"]] == list(range(101, 1, -1))
        assert r["truncated"] == {"batches": 30, "ops": 100}
        # The CLI text is built from the same capped lists.
        assert "oldest" not in r["text"]


@contextmanager
def _live_mcp_server(app, port=0):
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", port))
        port = listener.getsockname()[1]
        cfg = uvicorn.Config(app, log_level="error", timeout_graceful_shutdown=2)
        server = uvicorn.Server(cfg)
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 5
            while not server.started and thread.is_alive() and time.monotonic() < deadline:
                time.sleep(0.01)
            assert server.started, "MCP test server did not start"
            yield port
        finally:
            server.should_exit = True
            thread.join(timeout=5)
            assert not thread.is_alive(), "MCP test server did not stop"


@asynccontextmanager
async def _stdio_process(port, hpc_home, reopen_timeout_s=None):
    source_dir = Path(__file__).resolve().parents[1] / "src"
    env = dict(os.environ, PYTHONPATH=str(source_dir), HPCPORT_HOME=str(hpc_home))
    args = ["mcp", "--project", "demo", "--port", str(port)]
    if reopen_timeout_s is None:
        launch = ["-m", "hpcport.cli"]
    else:
        launch = ["-c", "import sys; from hpcport import cli, stdio_bridge; "
                  "stdio_bridge._REOPEN_TIMEOUT_S = %r; cli.main(sys.argv[1:])" % reopen_timeout_s]
    proc = await asyncio.create_subprocess_exec(
        sys.executable, *launch, *args,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, env=env,
    )
    try:
        yield proc
    finally:
        if proc.returncode is None:
            proc.kill()
            await asyncio.wait_for(proc.wait(), timeout=5)


async def _stdio_send(proc, **message):
    proc.stdin.write(json.dumps({"jsonrpc": "2.0", **message}).encode() + b"\n")
    await proc.stdin.drain()


async def _stdio_receive(proc):
    line = await asyncio.wait_for(proc.stdout.readline(), timeout=5)
    assert line, "stdio bridge closed before replying"
    return json.loads(line)


async def _stdio_close(proc):
    proc.stdin.close()
    assert await asyncio.wait_for(proc.wait(), timeout=5) == 0
    assert await proc.stdout.read() == b""


def test_stdio_bridge_modern_subscription_lifecycle(hpc_home, tmp_path, monkeypatch):
    from mcp.server.subscriptions import ListenHandler

    _, _, app, _, _, _ = _make_app(hpc_home, tmp_path)
    closed = {1: Event(), "1": Event()}
    listen = ListenHandler.__call__

    async def observe_listen(self, ctx, params):
        try:
            return await listen(self, ctx, params)
        finally:
            closed[ctx.request_id].set()

    monkeypatch.setattr(ListenHandler, "__call__", observe_listen)
    meta = {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
    }

    async def subscribe(proc, request_id):
        await _stdio_send(proc, id=request_id, method="subscriptions/listen",
                          params={"_meta": meta, "notifications": {"toolsListChanged": True}})
        ack = await _stdio_receive(proc)
        assert ack["method"] == "notifications/subscriptions/acknowledged"
        assert ack["params"]["_meta"]["io.modelcontextprotocol/subscriptionId"] == request_id
        assert ack["params"]["notifications"]["toolsListChanged"] is True

    async def list_tools(proc, request_id):
        await _stdio_send(proc, id=request_id, method="tools/list", params={"_meta": meta})
        reply = await _stdio_receive(proc)
        assert reply["id"] == request_id
        assert any(tool["name"] == "info" for tool in reply["result"]["tools"])

    async def exercise(port):
        # DSH discovers capabilities in a disposable bridge process.
        async with _stdio_process(port, hpc_home) as probe:
            await _stdio_send(probe, id=0, method="server/discover", params={"_meta": meta})
            reply = await _stdio_receive(probe)
            assert reply["id"] == 0
            assert reply["result"]["capabilities"]["tools"]["listChanged"] is True
            await _stdio_close(probe)

        async with _stdio_process(port, hpc_home) as proc:
            await subscribe(proc, 1)
            await list_tools(proc, 2)
            assert not closed[1].is_set()

            await subscribe(proc, "1")
            await _stdio_send(proc, method="notifications/cancelled", params={"requestId": "1"})
            assert await asyncio.to_thread(closed["1"].wait, 5)
            assert not closed[1].is_set()
            await list_tools(proc, 3)

            await _stdio_close(proc)
            assert await asyncio.to_thread(closed[1].wait, 5)

    with _live_mcp_server(app) as port:
        asyncio.run(exercise(port))


def test_stdio_bridge_concurrent_ping_not_blocked_by_wait_for(hpc_home, tmp_path):
    """Real `hpcport mcp` stdio bridge must answer `ping` immediately while `wait_for` runs."""
    import os
    import socket
    import threading
    import time
    import uvicorn

    d, ex, app, _, _, _ = _make_app(hpc_home, tmp_path)
    # Find an ephemeral free local port
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]

    cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(cfg)
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    try:
        # Wait until live HTTP daemon is reachable
        import httpx
        deadline = time.monotonic() + 5.0
        with httpx.Client(trust_env=False, timeout=0.5) as hc:
            while time.monotonic() < deadline:
                try:
                    if hc.get("http://127.0.0.1:%d/api/health" % port).status_code == 200:
                        break
                except Exception:
                    time.sleep(0.05)

        # Start a background op so wait_for(wait_s=2.0) blocks for ~2s
        op = d.gateway.exec("demo", "bare1", "sleep 20", background=True)
        oid = op["op"]["id"]

        env = dict(os.environ, PYTHONPATH="src", HPCPORT_HOME=str(hpc_home))
        proc = subprocess.Popen(
            [sys.executable, "-m", "hpcport.cli", "mcp", "--project", "demo", "--port", str(port)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, bufsize=1, env=env, cwd=Path(__file__).resolve().parents[1],
        )
        try:
            def send(obj):
                proc.stdin.write(json.dumps(obj) + "\n")
                proc.stdin.flush()

            send({
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": {
                    "protocolVersion": "2025-11-25", "capabilities": {},
                    "clientInfo": {"name": "stdio-conc", "version": "1.0"},
                },
            })
            r1 = json.loads(proc.stdout.readline())
            assert r1["id"] == 1
            send({"jsonrpc": "2.0", "method": "notifications/initialized"})

            # Fire a 2.0s wait_for, then immediately fire ping
            t0 = time.monotonic()
            send({
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {
                    "name": "wait_for",
                    "arguments": {"groups": [{"items": ["op:%d" % oid], "priority": 1}], "wait_s": 2.0},
                },
            })
            time.sleep(0.05)
            t_ping = time.monotonic()
            send({"jsonrpc": "2.0", "id": 3, "method": "ping", "params": {}})

            first = json.loads(proc.stdout.readline())
            ping_dt = time.monotonic() - t_ping
            second = json.loads(proc.stdout.readline())
            total_dt = time.monotonic() - t0

            assert first["id"] == 3, "ping was blocked behind wait_for: first=%r" % (first,)
            assert ping_dt < 0.8, "ping took %.2fs (head-of-line blocked)" % ping_dt
            assert second["id"] == 2
            assert total_dt >= 1.8
        finally:
            proc.stdin.close()
            proc.wait(timeout=5)
            d.gateway.stop("demo", oid, by="user")
    finally:
        server.should_exit = True
        t.join(timeout=5)


def test_pin_auth_requires_ui_header_and_rate_limits(hpc_home, tmp_path):
    now = [1000.0]
    d = Daemon(clock=lambda: now[0], browser_opener=lambda url: True)
    app = build_app(d, start_loop=False)

    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        # PIN unlock without X-HPCPort-UI header is rejected (403)
        r_no_hdr = client.post("/api/auth/pin", json={"pin": d.pairing_pin})
        assert r_no_hdr.status_code == 403

        # Five wrong PIN attempts trigger 429 cooldown that blocks even the real PIN
        wrong = "000000" if d.pairing_pin != "000000" else "999999"
        for _ in range(4):
            assert client.post(
                "/api/auth/pin", json={"pin": wrong}, headers={"X-HPCPort-UI": "1"},
            ).status_code == 401
        r_fifth = client.post(
            "/api/auth/pin", json={"pin": wrong}, headers={"X-HPCPort-UI": "1"},
        )
        assert r_fifth.status_code == 429
        assert int(r_fifth.headers["retry-after"]) >= 1
        assert client.post(
            "/api/auth/pin", json={"pin": d.pairing_pin}, headers={"X-HPCPort-UI": "1"},
        ).status_code == 429

        # After cooldown elapses, valid PIN succeeds
        now[0] += 61.0
        r_ok = client.post(
            "/api/auth/pin", json={"pin": d.pairing_pin}, headers={"X-HPCPort-UI": "1"},
        )
        assert r_ok.status_code == 200


def test_user_cancel_delivers_notice_and_shows_note(hpc_home, tmp_path):
    now = [1000.0]
    remote = tmp_path / "remote"
    remote.mkdir()
    local_dir = tmp_path / "local"
    local_dir.mkdir()
    ex = FakeSlurmExecutor(tmp_path / "bin")
    d = Daemon(executors={"gpu01": ex}, clock=lambda: now[0], browser_opener=lambda url: True)
    d.cli_token = "secret-cli-token"
    d.settings.create_preset("gpu01", {
        "connect": "local", "scheduler": "slurm", "partitions": ["a100"],
        "max_jobs": 4, "projects_root": str(remote),
    })
    d.settings.create_project("demo", local_dir=str(local_dir), data={"submit": {"approval": False}})
    d.attach_cluster("demo", "gpu01", root=str(remote / "demo_slurm"))
    app = build_app(d, start_loop=False)

    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        assert client.post(
            "/api/auth/pin", json={"pin": d.pairing_pin}, headers={"X-HPCPort-UI": "1"},
        ).status_code == 200

        sid = _mcp_init_legacy(client, "/p/demo/mcp")
        wd = remote / "demo_slurm" / "run_cancel"
        wd.mkdir(parents=True, exist_ok=True)
        (wd / "train.sh").write_text(
            "#!/bin/bash\n#SBATCH -p a100\n#SBATCH -n 2\n#SBATCH -t 01:00:00\necho go\n",
            encoding="utf-8",
        )
        sub = d.jobs.submit("demo", "gpu01", str(wd), ["train.sh"], "train run", batch="b_note", wait_s=0)
        assert sub["n_sent"] == 1
        _mcp_call(client, "/p/demo/mcp", sid, 2, "tools/call", {"name": "jobs", "arguments": {}})

        with d.lock:
            w = d.waits.register("demo", sid, groups=[{"items": ["b_note"], "priority": 1}])

        r_can = client.post(
            "/api/cancel",
            json={"project": "demo", "batch": "b_note", "comment": "lr too high, use 1e-4"},
            headers={"X-HPCPort-UI": "1"},
        )
        assert r_can.status_code == 200
        wrow = d.db.one("SELECT state FROM waits WHERE id = ?", (w["id"],))
        assert wrow["state"] == "fired"

        r_det = _mcp_call(client, "/p/demo/mcp", sid, 3, "tools/call", {
            "name": "jobs", "arguments": {"id": "b_note"},
        })
        txt = r_det["result"]["content"][0]["text"]
        assert "[HPCPort notices]" in txt
        assert "lr too high, use 1e-4" in txt
        assert "note=lr too high, use 1e-4" in txt
        assert "cancel note: lr too high, use 1e-4" in txt


def test_wait_for_replace_and_tasks_validation_isolation(hpc_home, tmp_path):
    d, ex, app, opened, remote, local_dir = _make_app(hpc_home, tmp_path)
    d.settings.create_project("other")
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        # 1. Non-Tasks wait_for replaces prior active non-Tasks wait (no notice storm)
        sid = _mcp_init_legacy(client, "/p/demo/mcp")
        op = d.gateway.exec("demo", "bare1", "sleep 20", background=True)
        oid = op["op"]["id"]
        _mcp_call(client, "/p/demo/mcp", sid, 2, "tools/call", {
            "name": "wait_for",
            "arguments": {"groups": [{"items": ["op:%d" % oid], "priority": 1}], "wait_s": 0.02},
        })
        _mcp_call(client, "/p/demo/mcp", sid, 3, "tools/call", {
            "name": "wait_for",
            "arguments": {"groups": [{"items": ["op:%d" % oid], "priority": 1}], "wait_s": 0.02},
        })
        # Invalid call must NOT cancel the active wait
        r_bad = _mcp_call(client, "/p/demo/mcp", sid, 4, "tools/call", {
            "name": "wait_for",
            "arguments": {"groups": [{"items": ["nonexistent"], "priority": 1}], "wait_s": 0.02},
        })
        assert r_bad["result"]["isError"] is True
        active_waits = d.db.all("SELECT id FROM waits WHERE project = 'demo' AND state = 'active'")
        assert len(active_waits) == 1

        # 2. TasksExtension invalid argument types return tool isError (not 500)
        _, sid_t = _mcp_call_modern(client, "/p/demo/mcp", 10, "server/discover", {})
        r_bad_g, sid_t = _mcp_call_modern(client, "/p/demo/mcp", 11, "tools/call", {
            "name": "wait_for",
            "arguments": {"groups": "op:1"},
        }, sid=sid_t)
        assert r_bad_g["result"]["isError"] is True
        r_bad_ff, sid_t = _mcp_call_modern(client, "/p/demo/mcp", 12, "tools/call", {
            "name": "wait_for",
            "arguments": {"groups": [{"items": ["op:%d" % oid]}], "fail_frac": "not_a_num"},
        }, sid=sid_t)
        assert r_bad_ff["result"]["isError"] is True

        # 3. TasksExtension isolates tasks across projects (and rejects unbound /mcp)
        r_task, sid_t = _mcp_call_modern(client, "/p/demo/mcp", 13, "tools/call", {
            "name": "wait_for",
            "arguments": {"groups": [{"items": ["op:%d" % oid], "priority": 1}]},
        }, sid=sid_t)
        tid = r_task["result"]["taskId"]
        _, sid_o = _mcp_call_modern(client, "/p/other/mcp", 20, "server/discover", {})
        r_cross_get, _ = _mcp_call_modern(client, "/p/other/mcp", 21, "tasks/get",
                                          {"taskId": tid}, sid=sid_o)
        assert r_cross_get["result"]["status"] == "failed"
        r_cross_cancel, _ = _mcp_call_modern(client, "/p/other/mcp", 22, "tasks/cancel",
                                             {"taskId": tid}, sid=sid_o)
        assert r_cross_cancel["result"]["status"] == "failed"
        _, sid_u = _mcp_call_modern(client, "/mcp", 23, "server/discover", {})
        r_unbound_get, _ = _mcp_call_modern(client, "/mcp", 24, "tasks/get",
                                            {"taskId": tid}, sid=sid_u)
        assert r_unbound_get["result"]["status"] == "failed"
        # Original project still sees working task
        r_own, _ = _mcp_call_modern(client, "/p/demo/mcp", 14, "tasks/get",
                                    {"taskId": tid}, sid=sid_t)
        assert r_own["result"]["status"] == "working"
        d.gateway.stop("demo", oid, by="user")


_INIT_PARAMS = {
    "protocolVersion": "2025-11-25", "capabilities": {},
    "clientInfo": {"name": "stdio-reopen", "version": "1.0"},
}


async def _stdio_open(proc, req_id=1):
    await _stdio_send(proc, id=req_id, method="initialize", params=_INIT_PARAMS)
    reply = await _stdio_receive(proc)
    assert reply["id"] == req_id and "result" in reply, reply
    await _stdio_send(proc, method="notifications/initialized")


def _short_idle_sessions(monkeypatch, idle_s=1.0):
    """Make the daemon drop idle MCP sessions after `idle_s`; return the opened-session count."""
    from mcp.server.streamable_http_manager import StreamableHTTPSessionManager

    from hpcport import server as server_mod

    build = server_mod.MCPServer.streamable_http_app
    admit = StreamableHTTPSessionManager._admit_session
    opened = []

    def short_idle(self, **kwargs):
        kwargs["session_idle_timeout"] = idle_s
        return build(self, **kwargs)

    def counting_admit(self, requestor):
        transport = admit(self, requestor)
        if transport is not None:
            opened.append(transport.mcp_session_id)
        return transport

    monkeypatch.setattr(server_mod.MCPServer, "streamable_http_app", short_idle)
    monkeypatch.setattr(StreamableHTTPSessionManager, "_admit_session", counting_admit)
    return opened


def test_stdio_bridge_reopens_idle_expired_session_and_keeps_notices(hpc_home, tmp_path, monkeypatch):
    opened = _short_idle_sessions(monkeypatch)
    d, _, app, _, _, _ = _make_app(hpc_home, tmp_path)

    async def exercise(port):
        async with _stdio_process(port, hpc_home) as proc:
            await _stdio_open(proc)
            await _stdio_send(proc, id=2, method="tools/call",
                              params={"name": "jobs", "arguments": {}})
            assert "result" in await _stdio_receive(proc)

            await asyncio.sleep(2.5)  # the daemon drops the idle session
            d.waits.notify("demo", "preset_updated", "cluster:gpu01",
                           {"cluster": "gpu01", "version": 7})
            # Concurrent requests on the dropped session share one reopened session.
            await _stdio_send(proc, id=10, method="tools/list")
            await _stdio_send(proc, id=11, method="tools/call",
                              params={"name": "jobs", "arguments": {}})
            await _stdio_send(proc, id=12, method="ping")
            replies = {}
            for _ in range(3):
                reply = await _stdio_receive(proc)
                replies[reply["id"]] = reply
            assert set(replies) == {10, 11, 12}
            assert all("result" in r for r in replies.values()), replies
            text = replies[11]["result"]["content"][0]["text"]
            # The notice raised while no session existed still reaches the agent.
            assert "[HPCPort notices]" in text and "gpu01" in text
            await _stdio_close(proc)

    with _live_mcp_server(app) as port:
        asyncio.run(exercise(port))
    assert len(opened) == 2


def test_stdio_bridge_reopens_session_after_daemon_restart(hpc_home, tmp_path):
    d, _, app, _, _, _ = _make_app(hpc_home, tmp_path)
    restarted = build_app(d, start_loop=False)
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    async def exercise():
        first = _live_mcp_server(app, port)
        await asyncio.to_thread(first.__enter__)
        try:
            async with _stdio_process(port, hpc_home) as proc:
                await _stdio_open(proc)
                await _stdio_send(proc, id=2, method="tools/list")
                assert "result" in await _stdio_receive(proc)
                await asyncio.to_thread(first.__exit__, None, None, None)
                first = None

                second = _live_mcp_server(restarted, port)
                await asyncio.to_thread(second.__enter__)
                try:
                    await _stdio_send(proc, id=3, method="tools/call",
                                      params={"name": "jobs", "arguments": {}})
                    reply = await _stdio_receive(proc)
                    assert reply["id"] == 3 and "result" in reply, reply
                    await _stdio_close(proc)
                finally:
                    await asyncio.to_thread(second.__exit__, None, None, None)
        finally:
            if first is not None:
                await asyncio.to_thread(first.__exit__, None, None, None)

    asyncio.run(exercise())


def _fake_session_daemon():
    """A daemon stand-in whose sessions the test can drop, plus the requests it saw."""
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse, PlainTextResponse, Response
    from starlette.routing import Route

    state = {"live": set(), "count": 0, "init_fail": False, "init_delay": 0.0,
             "ready_delay": 0.0, "stale_delay": 0.0, "version": "2025-11-25",
             "always_404": False, "cancel_delay": 0.0, "received": []}

    async def health(request):
        return JSONResponse({"ok": True})

    async def fake_mcp(request):
        msg = await request.json()
        sid = request.headers.get("mcp-session-id")
        state["received"].append((msg.get("method"), msg.get("id"), sid, msg.get("params")))
        if msg.get("method") == "notifications/cancelled" and state["cancel_delay"]:
            await asyncio.sleep(state["cancel_delay"])
        if msg.get("method") == "initialize":
            if sid is not None:
                return PlainTextResponse("initialize must not carry a session", status_code=400)
            if state["init_delay"]:
                await asyncio.sleep(state["init_delay"])
            if state["init_fail"]:
                return PlainTextResponse("daemon busy", status_code=500)
            state["count"] += 1
            new = "s%d" % state["count"]
            state["live"].add(new)
            return JSONResponse(
                {"jsonrpc": "2.0", "id": msg["id"],
                 "result": {"protocolVersion": state["version"], "capabilities": {},
                            "serverInfo": {"name": "fake", "version": "1"}}},
                headers={"Mcp-Session-Id": new},
            )
        if sid not in state["live"] or (state["always_404"] and "id" in msg):
            if state["stale_delay"] and "id" in msg:
                await asyncio.sleep(state["stale_delay"])
            return JSONResponse(
                {"jsonrpc": "2.0", "id": None,
                 "error": {"code": -32600, "message": "Session not found"}},
                status_code=404,
            )
        if "id" not in msg:
            if msg.get("method") == "notifications/initialized" and state["ready_delay"]:
                await asyncio.sleep(state["ready_delay"])
            return Response(status_code=202)
        return JSONResponse({"jsonrpc": "2.0", "id": msg["id"],
                             "result": {"session": sid, "params": msg.get("params")}})

    app = Starlette(routes=[
        Route("/api/health", health),
        Route("/p/demo/mcp", fake_mcp, methods=["POST"]),
    ])
    return app, state


def test_stdio_bridge_reopen_edge_cases(hpc_home):
    app, state = _fake_session_daemon()
    received = state["received"]

    def since(mark):
        return [(m, i, s) for m, i, s, _ in received[mark:]]

    async def exercise(port):
        async with _stdio_process(port, hpc_home) as proc:
            await _stdio_open(proc)
            await _stdio_send(proc, id=2, method="tools/list")
            assert (await _stdio_receive(proc))["result"]["session"] == "s1"

            # 1. A dropped session is reopened with the client's own initialize and
            #    the request is resent unchanged; the client sees only its reply.
            state["live"].clear()
            mark = len(received)
            params = {"name": "jobs", "arguments": {"x": 1}}
            await _stdio_send(proc, id=3, method="tools/call", params=params)
            reply = await _stdio_receive(proc)
            assert reply == {"jsonrpc": "2.0", "id": 3,
                             "result": {"session": "s2", "params": params}}
            assert since(mark) == [
                ("tools/call", 3, "s1"),
                ("initialize", "hpcport-bridge-reopen-1", None),
                ("notifications/initialized", None, "s2"),
                ("tools/call", 3, "s2"),
            ]
            assert received[mark + 1][3] == _INIT_PARAMS

            # 2. If no session can be opened, the client gets the daemon's error and
            #    the bridge keeps the stale ID, so it never falls back to sending
            #    requests without a session ("Missing session ID").
            state["live"].clear()
            state["init_fail"] = True
            mark = len(received)
            for req_id in (4, 5):
                await _stdio_send(proc, id=req_id, method="tools/list")
                reply = await _stdio_receive(proc)
                assert reply["id"] == req_id
                assert reply["error"]["message"] == "Session not found"
            assert since(mark) == [
                ("tools/list", 4, "s2"), ("initialize", "hpcport-bridge-reopen-2", None),
                ("tools/list", 5, "s2"), ("initialize", "hpcport-bridge-reopen-3", None),
            ]
            # ...and recovers once the daemon accepts sessions again.
            state["init_fail"] = False
            await _stdio_send(proc, id=6, method="tools/list")
            assert (await _stdio_receive(proc))["result"]["session"] == "s3"

            # 3. A session on a protocol version the client did not agree to is not used.
            state["live"].clear()
            state["version"] = "2099-01-01"
            mark = len(received)
            await _stdio_send(proc, id=7, method="tools/list")
            reply = await _stdio_receive(proc)
            assert reply["id"] == 7 and reply["error"]["message"] == "Session not found"
            assert since(mark) == [
                ("tools/list", 7, "s3"), ("initialize", "hpcport-bridge-reopen-5", None),
            ]
            state["version"] = "2025-11-25"

            # 4. A notification on a dropped session is dropped without reopening,
            #    and the next request still recovers.
            mark = len(received)
            await _stdio_send(proc, method="notifications/roots/list_changed")
            await _stdio_send(proc, id=8, method="tools/list")
            assert (await _stdio_receive(proc))["result"]["session"] == "s5"
            assert since(mark) == [
                ("notifications/roots/list_changed", None, "s3"),
                ("tools/list", 8, "s3"),
                ("initialize", "hpcport-bridge-reopen-6", None),
                ("notifications/initialized", None, "s5"),
                ("tools/list", 8, "s5"),
            ]

            # 5. A request is resent at most once.
            state["always_404"] = True
            mark = len(received)
            await _stdio_send(proc, id=9, method="tools/list")
            reply = await _stdio_receive(proc)
            assert reply["id"] == 9 and reply["error"]["message"] == "Session not found"
            assert [m for m, _, _ in since(mark)] == [
                "tools/list", "initialize", "notifications/initialized", "tools/list",
            ]
            state["always_404"] = False

            # 6. A client that re-initializes by itself gets a fresh session: its
            #    initialize never carries the stale ID, and the bridge adopts it.
            state["live"].clear()
            mark = len(received)
            await _stdio_open(proc, req_id=10)
            await _stdio_send(proc, id=11, method="tools/list")
            assert (await _stdio_receive(proc))["result"]["session"] == "s7"
            assert since(mark) == [
                ("initialize", 10, None),
                ("notifications/initialized", None, "s7"),
                ("tools/list", 11, "s7"),
            ]

            # 7. Requests queued behind a failed reopen fail with it rather than
            #    each trying again in turn.
            state["live"].clear()
            state["init_fail"] = True
            state["init_delay"] = 0.5
            mark = len(received)
            for req_id in (12, 13, 14):
                await _stdio_send(proc, id=req_id, method="tools/list")
            replies = [await _stdio_receive(proc) for _ in range(3)]
            assert sorted(r["id"] for r in replies) == [12, 13, 14]
            assert all(r["error"]["message"] == "Session not found" for r in replies)
            assert [m for m, _, _ in since(mark)].count("initialize") == 1
            state["init_fail"] = False
            state["init_delay"] = 0.0

            # 8. The client's reply to a daemon request is never resent on a new session.
            mark = len(received)
            await _stdio_send(proc, id="srv-1", result={})
            assert (await _stdio_receive(proc))["id"] == "srv-1"
            assert since(mark) == [(None, "srv-1", "s7")]
            await _stdio_send(proc, id=15, method="tools/list")
            assert (await _stdio_receive(proc))["result"]["session"] == "s8"
            await _stdio_close(proc)

    with _live_mcp_server(app) as port:
        asyncio.run(exercise(port))


def test_stdio_bridge_reopen_honours_cancel_and_deadline(hpc_home):
    app, state = _fake_session_daemon()
    received = state["received"]

    def resent(req_id):
        return [s for m, i, s, _ in received if i == req_id]

    async def exercise(port):
        async with _stdio_process(port, hpc_home, reopen_timeout_s=1.0) as proc:
            await _stdio_open(proc)

            # 1. Cancelled while the session is being reopened: never resent, no reply.
            state["live"].clear()
            state["init_delay"] = 0.5
            await _stdio_send(proc, id=2, method="tools/call",
                              params={"name": "submit", "arguments": {}})
            await asyncio.sleep(0.2)
            await _stdio_send(proc, method="notifications/cancelled",
                              params={"requestId": 2, "reason": "user interrupt"})
            await asyncio.sleep(0.6)
            state["init_delay"] = 0.0
            await _stdio_send(proc, id=3, method="tools/list")
            assert (await _stdio_receive(proc))["id"] == 3
            assert resent(2) == ["s1"]

            # 2. Cancelled while the request is still in flight on the dropped
            #    session, before its 404 arrives: likewise never resent.
            state["live"].clear()
            state["stale_delay"] = 0.4
            await _stdio_send(proc, id=4, method="tools/call",
                              params={"name": "submit", "arguments": {}})
            await asyncio.sleep(0.1)
            await _stdio_send(proc, method="notifications/cancelled", params={"requestId": 4})
            await asyncio.sleep(0.6)
            state["stale_delay"] = 0.0
            await _stdio_send(proc, id=5, method="tools/list")
            assert (await _stdio_receive(proc))["id"] == 5
            assert resent(4) == ["s2"]

            # 3. One deadline bounds the whole reopen: each step alone is shorter
            #    than it, together they are longer, so the reopen fails in time.
            state["live"].clear()
            state["init_delay"] = 0.7
            state["ready_delay"] = 0.7
            started = time.monotonic()
            await _stdio_send(proc, id=6, method="tools/list")
            reply = await _stdio_receive(proc)
            assert reply["id"] == 6 and reply["error"]["message"] == "Session not found"
            assert time.monotonic() - started < 1.35
            state["init_delay"] = state["ready_delay"] = 0.0
            await _stdio_send(proc, id=7, method="tools/list")
            assert (await _stdio_receive(proc))["id"] == 7
            await _stdio_close(proc)

    with _live_mcp_server(app) as port:
        asyncio.run(exercise(port))


@pytest.mark.parametrize("how", ["stdin_closed", "sigterm"])
def test_bridge_exit_never_resends_a_request_held_for_a_reopen(hpc_home, how):
    """A request whose session is being reopened as the client leaves is never sent again."""
    import signal

    app, state = _fake_session_daemon()
    received = state["received"]

    async def exercise(port):
        async with _stdio_process(port, hpc_home) as proc:
            await _stdio_open(proc)
            # The reopen completes while the exit cancels are still in flight.
            state["live"].clear()
            state["init_delay"] = 0.3
            state["cancel_delay"] = 1.0
            await _stdio_send(proc, id=2, method="tools/call",
                              params={"name": "submit", "arguments": {}})
            await _until(lambda: any(m == "initialize" and i != 1 for m, i, _, _ in received),
                         3, "the bridge never tried to reopen")
            if how == "stdin_closed":
                proc.stdin.close()
            else:
                proc.send_signal(signal.SIGTERM)
            code = await asyncio.wait_for(proc.wait(), 5)
            assert code == (0 if how == "stdin_closed" else -signal.SIGTERM)
            assert [s for m, i, s, _ in received if i == 2] == ["s1"]

    with _live_mcp_server(app) as port:
        asyncio.run(exercise(port))


async def _until(predicate, timeout_s, what):
    deadline = time.monotonic() + timeout_s
    while not predicate():
        assert time.monotonic() < deadline, what
        await asyncio.sleep(0.05)


def test_wait_for_cancel_ends_blocking_and_result_arrives_as_notice(hpc_home, tmp_path):
    """An agent that abandons a long `wait_for` frees its thread at once, and the result still arrives."""
    d, _, app, _, _, _ = _make_app(hpc_home, tmp_path)
    d.gateway.poll_s = 0.01
    op = d.gateway.exec("demo", "bare1", "sleep 1.5", background=True)["op"]["id"]

    def fire():
        d.gateway.poll()
        with d.lock:
            d.waits.evaluate()
        return d.db.one("SELECT state FROM waits WHERE id = ?", (wid,))["state"]

    async def exercise(port):
        nonlocal wid
        async with _stdio_process(port, hpc_home) as proc:
            await _stdio_open(proc)
            await _stdio_send(proc, id=2, method="tools/call", params={
                "name": "wait_for",
                "arguments": {"groups": [{"items": ["op:%d" % op]}], "wait_s": 1500}})
            await _until(lambda: d.waits._sync_waiters, 5, "wait_for never started blocking")
            wid = next(iter(d.waits._sync_waiters))
            await _stdio_send(proc, method="notifications/cancelled",
                              params={"requestId": 2, "reason": "user interrupt"})
            await _until(lambda: wid not in d.waits._sync_waiters, 3,
                         "cancelled wait_for kept blocking")

            deadline = time.monotonic() + 10
            while await asyncio.to_thread(fire) != "fired":
                assert time.monotonic() < deadline, "wait never fired"
                await asyncio.sleep(0.1)
            await _stdio_send(proc, id=3, method="tools/call",
                              params={"name": "jobs", "arguments": {}})
            reply = await _stdio_receive(proc)
            if reply["id"] == 2:  # the SDK's own answer to the cancelled request
                assert reply["error"]["code"] == -32800, reply
                reply = await _stdio_receive(proc)
            assert reply["id"] == 3, reply
            text = reply["result"]["content"][0]["text"]
            assert "[HPCPort notices]" in text and ("#%d" % wid) in text, text
            await _stdio_close(proc)

    wid = None
    with _live_mcp_server(app) as port:
        asyncio.run(exercise(port))


@pytest.mark.parametrize("race", ["fires_while_abandoning", "fires_just_before_abandoning",
                                  "fires_just_before_disconnecting"])
def test_wait_for_result_racing_an_abandon_becomes_a_notice(hpc_home, tmp_path, monkeypatch, race):
    """A result that fires as the agent abandons `wait_for` is delivered as a notice, never lost."""
    from hpcport import messages as messages_mod

    d, _, app, _, _, _ = _make_app(hpc_home, tmp_path)
    op = d.gateway.exec("demo", "bare1", "sleep 30", background=True)["op"]["id"]
    seen = {}
    real_wait_sync = d.waits.wait_sync
    real_fired = messages_mod.wait_fired

    def body_for(wait_id):
        return {"wait_id": wait_id, "project": "demo", "note": "", "reason": "done",
                "finished": ["op:%d" % op], "groups": [], "batches": [], "ops": [op]}

    def wait_sync(wait_id, wait_s, on_tick=None, stop=None):
        seen["wid"] = wait_id
        if race == "fires_while_abandoning":
            # The wait fires while the caller is giving up: the worker sees `stop`.
            assert stop.wait(10)
            return body_for(wait_id)
        return body_for(wait_id)

    def slow_fired(fired, daemon):
        # The worker took the result; the call is abandoned before it returns.
        seen["taken"] = True
        time.sleep(1.0)
        return real_fired(fired, daemon)

    monkeypatch.setattr(d.waits, "wait_sync", wait_sync)
    monkeypatch.setattr(messages_mod, "wait_fired", slow_fired)

    async def exercise(port):
        async with _stdio_process(port, hpc_home) as proc:
            await _stdio_open(proc)
            await _stdio_send(proc, id=2, method="tools/call", params={
                "name": "wait_for",
                "arguments": {"groups": [{"items": ["op:%d" % op]}], "wait_s": 1500}})
            key = "wid" if race == "fires_while_abandoning" else "taken"
            await _until(lambda: key in seen, 5, "wait_for never reached the race")
            if race == "fires_just_before_disconnecting":
                # The client vanishes after the result was taken for its reply.
                proc.kill()
                await proc.wait()
                await _until(lambda: d.db.one(
                    "SELECT COUNT(*) AS n FROM notices WHERE subject = ?",
                    ("wait:%d" % seen["wid"],))["n"] == 1, 4, "the result was lost")
                await asyncio.sleep(1.0)  # the reply to nobody adds no second notice
                assert d.db.one("SELECT COUNT(*) AS n FROM notices WHERE subject = ?",
                                ("wait:%d" % seen["wid"],))["n"] == 1
                return
            await _stdio_send(proc, method="notifications/cancelled", params={"requestId": 2})
            await asyncio.sleep(1.5)
            await _stdio_send(proc, id=3, method="tools/call",
                              params={"name": "jobs", "arguments": {}})
            reply = await _stdio_receive(proc)
            if reply["id"] == 2:
                assert reply["error"]["code"] == -32800, reply
                reply = await _stdio_receive(proc)
            assert reply["id"] == 3, reply
            text = reply["result"]["content"][0]["text"]
            assert "[HPCPort notices]" in text and ("#%d" % seen["wid"]) in text, text
            await _stdio_close(proc)

    try:
        with _live_mcp_server(app) as port:
            asyncio.run(exercise(port))
    finally:
        monkeypatch.setattr(d.waits, "wait_sync", real_wait_sync)
        d.gateway.stop("demo", op, by="user")


async def _blocking_wait_for(proc, d, op, req_id=2, wait_s=1500):
    """Start a blocking `wait_for` on `op` through the bridge; return its wait ID once blocked."""
    armed = set(d.waits._sync_waiters)
    await _stdio_send(proc, id=req_id, method="tools/call", params={
        "name": "wait_for",
        "arguments": {"groups": [{"items": ["op:%d" % op]}], "wait_s": wait_s}})
    await _until(lambda: set(d.waits._sync_waiters) - armed, 5, "wait_for never blocked")
    return next(iter(set(d.waits._sync_waiters) - armed))


@pytest.mark.parametrize("how", ["stdin_closed", "sigterm"])
def test_bridge_exit_cancels_blocking_wait_for(hpc_home, tmp_path, how):
    """The daemon does not notice a dropped client, so the bridge cancels its requests on exit."""
    import signal

    d, _, app, _, _, _ = _make_app(hpc_home, tmp_path)
    op = d.gateway.exec("demo", "bare1", "sleep 30", background=True)["op"]["id"]

    async def exercise(port):
        async with _stdio_process(port, hpc_home) as proc:
            await _stdio_open(proc)
            wid = await _blocking_wait_for(proc, d, op)
            started = time.monotonic()
            if how == "stdin_closed":
                proc.stdin.close()
            else:
                proc.send_signal(signal.SIGTERM)
            await _until(lambda: wid not in d.waits._sync_waiters, 3,
                         "the daemon kept blocking for a client that is gone")
            code = await asyncio.wait_for(proc.wait(), 5)
            assert time.monotonic() - started < 3
            assert code == (0 if how == "stdin_closed" else -signal.SIGTERM)
            # The wait itself stays active; its result will arrive as a notice.
            assert d.db.one("SELECT state FROM waits WHERE id = ?", (wid,))["state"] == "active"

    try:
        with _live_mcp_server(app) as port:
            asyncio.run(exercise(port))
    finally:
        d.gateway.stop("demo", op, by="user")


@pytest.mark.parametrize("how", ["http_client_gone", "bridge_killed"])
def test_dropped_connection_ends_blocking_wait_for(hpc_home, tmp_path, how):
    """With nobody left to send a cancel, the daemon notices the dropped connection itself."""
    d, _, app, _, _, _ = _make_app(hpc_home, tmp_path)
    d.gateway.poll_s = 0.01
    op = d.gateway.exec("demo", "bare1", "sleep 1.5", background=True)["op"]["id"]

    def fire():
        d.gateway.poll()
        with d.lock:
            d.waits.evaluate()
        return d.db.one("SELECT state FROM waits WHERE id = ?", (wid,))["state"]

    async def released(started):
        await _until(lambda: wid not in d.waits._sync_waiters, 4,
                     "the daemon kept blocking for a connection that is gone")
        await _until(lambda: d.waits._slots_used == 0, 2, "the wait thread was not freed")
        assert time.monotonic() - started < 4
        assert d.db.one("SELECT state FROM waits WHERE id = ?", (wid,))["state"] == "active"

    async def exercise(port):
        nonlocal wid
        if how == "bridge_killed":
            async with _stdio_process(port, hpc_home) as proc:
                await _stdio_open(proc)
                wid = await _blocking_wait_for(proc, d, op)
                proc.kill()  # no chance to cancel anything
                await proc.wait()
                await released(time.monotonic())
            return
        url = "http://127.0.0.1:%d/p/demo/mcp" % port
        headers = {"Accept": "application/json, text/event-stream",
                   "Content-Type": "application/json"}
        async with httpx.AsyncClient(trust_env=False, timeout=10) as client:
            resp = await client.post(url, headers=headers, json={
                "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
                    "protocolVersion": "2025-11-25", "capabilities": {},
                    "clientInfo": {"name": "direct", "version": "1"}}})
            headers["Mcp-Session-Id"] = resp.headers["mcp-session-id"]
            await client.post(url, headers=headers,
                              json={"jsonrpc": "2.0", "method": "notifications/initialized"})
            async with httpx.AsyncClient(trust_env=False, timeout=None) as doomed:
                call = asyncio.ensure_future(doomed.post(url, headers=headers, json={
                    "jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
                        "name": "wait_for", "arguments": {
                            "groups": [{"items": ["op:%d" % op]}], "wait_s": 1500}}}))
                await _until(lambda: d.waits._sync_waiters, 5, "wait_for never blocked")
                wid = next(iter(d.waits._sync_waiters))
                call.cancel()  # the client drops its connection without a cancel
                with pytest.raises(asyncio.CancelledError):
                    await call
            await released(time.monotonic())

            # The result still reaches the session, as a notice on its next call.
            deadline = time.monotonic() + 10
            while await asyncio.to_thread(fire) != "fired":
                assert time.monotonic() < deadline, "wait never fired"
                await asyncio.sleep(0.1)
            resp = await client.post(url, headers=headers, json={
                "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": {"name": "jobs", "arguments": {}}})
            text = resp.json()["result"]["content"][0]["text"]
            assert "[HPCPort notices]" in text and ("#%d" % wid) in text, text

    wid = None
    with _live_mcp_server(app) as port:
        asyncio.run(exercise(port))


def test_dropped_call_leaves_unread_notices_for_the_session(hpc_home, tmp_path):
    """A reply that reaches nobody does not consume the session's unread notices."""
    d, _, app, _, _, _ = _make_app(hpc_home, tmp_path)
    d.gateway.poll_s = 0.01
    long_op = d.gateway.exec("demo", "bare1", "sleep 30", background=True)["op"]["id"]

    async def exercise(port):
        url = "http://127.0.0.1:%d/p/demo/mcp" % port
        headers = {"Accept": "application/json, text/event-stream",
                   "Content-Type": "application/json"}

        async def call(client, req_id, name, arguments):
            resp = await client.post(url, headers=headers, json={
                "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
                "params": {"name": name, "arguments": arguments}})
            return resp.json()["result"]["content"][0]["text"]

        async with httpx.AsyncClient(trust_env=False, timeout=10) as client:
            resp = await client.post(url, headers=headers, json={
                "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
                    "protocolVersion": "2025-11-25", "capabilities": {},
                    "clientInfo": {"name": "direct", "version": "1"}}})
            sid = headers["Mcp-Session-Id"] = resp.headers["mcp-session-id"]
            await client.post(url, headers=headers,
                              json={"jsonrpc": "2.0", "method": "notifications/initialized"})
            await call(client, 2, "jobs", {})  # the session's notice cursor starts here

            # An unread notice: a short background command ends.
            short_op = d.gateway.exec("demo", "bare1", "sleep 0.5", background=True)["op"]["id"]

            def ended():
                d.gateway.poll()
                return d.db.one("SELECT id FROM notices WHERE subject = ?",
                                ("op:%d" % short_op,))
            await _until(lambda: ended() is not None, 10, "the short command never ended")
            notice_id = ended()["id"]

            # A blocking wait_for whose client drops its connection.
            async with httpx.AsyncClient(trust_env=False, timeout=None) as doomed:
                dropped = asyncio.ensure_future(doomed.post(url, headers=headers, json={
                    "jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {
                        "name": "wait_for", "arguments": {
                            "groups": [{"items": ["op:%d" % long_op]}], "wait_s": 1500}}}))
                await _until(lambda: d.waits._sync_waiters, 5, "wait_for never blocked")
                dropped.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await dropped
            audited = "SELECT COUNT(*) AS n FROM audit WHERE tool = 'wait_for'"
            await _until(lambda: d.db.one(audited)["n"] == 1, 5,
                         "the dropped wait_for never finished")
            await asyncio.sleep(0.5)  # past where its reply would take the notices
            cursor = d.db.one("SELECT last_notice_id FROM session_cursors "
                              "WHERE session_key = ? AND project = 'demo'", (sid,))
            assert cursor["last_notice_id"] < notice_id

            text = await call(client, 4, "jobs", {})
            assert "[HPCPort notices]" in text and ("`op:%d`" % short_op) in text, text

    try:
        with _live_mcp_server(app) as port:
            asyncio.run(exercise(port))
    finally:
        d.gateway.stop("demo", long_op, by="user")


def test_wait_for_never_queues_for_a_wait_thread(hpc_home, tmp_path):
    """`wait_s=0` skips the wait pool, and a full pool answers at once instead of queueing."""
    d, _, app, _, _, _ = _make_app(hpc_home, tmp_path)
    d.waits.sync_threads = 1
    op = d.gateway.exec("demo", "bare1", "sleep 30", background=True)["op"]["id"]

    async def timed_wait_for(proc, req_id, wait_s):
        started = time.monotonic()
        await _stdio_send(proc, id=req_id, method="tools/call", params={
            "name": "wait_for",
            "arguments": {"groups": [{"items": ["op:%d" % op]}], "wait_s": wait_s}})
        reply = await _stdio_receive(proc)
        assert reply["id"] == req_id and not reply["result"]["isError"], reply
        assert "Still running" in reply["result"]["content"][0]["text"]
        return time.monotonic() - started

    async def exercise(port):
        async with _stdio_process(port, hpc_home) as holder, \
                _stdio_process(port, hpc_home) as other:
            await _stdio_open(holder)
            await _stdio_open(other)
            await _blocking_wait_for(holder, d, op)  # takes the only wait thread
            assert await timed_wait_for(other, 2, 0) < 2
            assert await timed_wait_for(other, 3, 60) < 2  # full pool: no queueing
            await _stdio_send(holder, method="notifications/cancelled", params={"requestId": 2})
            await _until(lambda: d.waits._slots_used == 0, 3, "the wait thread was not freed")
            assert await timed_wait_for(other, 4, 1) >= 0.9  # a free thread blocks again
            assert d.waits._slots_used == 0

    try:
        with _live_mcp_server(app) as port:
            asyncio.run(exercise(port))
    finally:
        d.gateway.stop("demo", op, by="user")


def test_daemon_shutdown_releases_blocking_wait_for(hpc_home, tmp_path):
    """SIGTERM must not wait out an agent's long `wait_for`; the agent gets an answer."""
    import signal

    from hpcport import stdio_bridge

    remote = tmp_path / "remote"
    remote.mkdir()
    local_dir = tmp_path / "local"
    local_dir.mkdir()
    setup = Daemon(browser_opener=lambda url: True)
    setup.settings.create_preset("bare1", {
        "connect": "local", "scheduler": "none", "projects_root": str(remote),
    })
    setup.settings.create_project("demo", local_dir=str(local_dir))
    setup.attach_cluster("demo", "bare1", root=str(remote / "demo_bare"))
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    stdio_bridge.ensure_daemon(port=port, wait_s=10.0)
    pid = int(config.daemon_pid_file().read_text(encoding="utf-8").strip())

    async def exercise():
        async with _stdio_process(port, hpc_home) as proc:
            await _stdio_open(proc)
            await _stdio_send(proc, id=2, method="tools/call", params={
                "name": "remote_exec",
                "arguments": {"cluster": "bare1", "command": "sleep 5", "background": True}})
            text = (await _stdio_receive(proc))["result"]["content"][0]["text"]
            op = re.search(r"op:(\d+)", text).group(1)
            await _stdio_send(proc, id=3, method="tools/call", params={
                "name": "wait_for",
                "arguments": {"groups": [{"items": ["op:" + op]}], "wait_s": 1500}})
            await asyncio.sleep(1.0)
            started = time.monotonic()
            os.kill(pid, signal.SIGTERM)
            reply = await asyncio.wait_for(proc.stdout.readline(), timeout=10)
            reply = json.loads(reply)
            assert reply["id"] == 3, reply
            assert "Still running" in reply["result"]["content"][0]["text"]
            assert time.monotonic() - started < 5

    try:
        asyncio.run(exercise())
        deadline = time.monotonic() + 10
        while stdio_bridge._daemon_alive(port):
            assert time.monotonic() < deadline, "daemon did not exit"
            time.sleep(0.1)
    finally:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


def test_stdio_bridge_without_reopen_preserves_id_on_404_and_skips_notifications(hpc_home):
    """A failed initialize leaves nothing to replay: the 404 is relayed with the request id."""
    app, state = _fake_session_daemon()
    state["init_fail"] = True

    async def exercise(port):
        async with _stdio_process(port, hpc_home) as proc:
            await _stdio_send(proc, id=41, method="initialize", params=_INIT_PARAMS)
            reply = await _stdio_receive(proc)
            assert reply["id"] == 41 and "daemon busy" in reply["error"]["message"]
            await _stdio_send(proc, method="notifications/initialized")
            await _stdio_send(proc, id=42, method="tools/list")
            reply = await _stdio_receive(proc)
            assert reply["id"] == 42 and reply["error"]["message"] == "Session not found"
            await _stdio_close(proc)

    with _live_mcp_server(app) as port:
        asyncio.run(exercise(port))
    assert [(m, i, s) for m, i, s, _ in state["received"]] == [
        ("initialize", 41, None),
        ("notifications/initialized", None, None),
        ("tools/list", 42, None),
    ]


def test_server_auth_token_exchange_tab_and_audit_n_validation(hpc_home, tmp_path):
    d, ex, app, opened, remote, _ = _make_app(hpc_home, tmp_path)
    # 1. Dead "test-cli" token must never grant auth when cli_token is unset
    d.cli_token = None
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        assert client.get("/api/state", headers={"Authorization": "Bearer test-cli"}).status_code == 401

        # 2. /auth/exchange validates tab whitelist and preserves stored_tab when omitted/invalid
        code1 = d.issue_exchange_code(tab="settings")
        r_no_tab = client.get("/auth/exchange?code=%s" % code1, follow_redirects=False)
        assert r_no_tab.status_code == 302
        assert re.fullmatch(r"/\?v=[0-9a-f]{16}#settings", r_no_tab.headers["location"])

        code2 = d.issue_exchange_code(tab="jobs")
        r_bad_tab = client.get("/auth/exchange?code=%s&tab=evil" % code2, follow_redirects=False)
        assert r_bad_tab.status_code == 302
        assert re.fullmatch(r"/\?v=[0-9a-f]{16}#jobs", r_bad_tab.headers["location"])

        # 3. /api/audit?n= rejects non-int with 400 and clamps <=0 to 1 (no SQLite LIMIT -1)
        for i in range(3):
            d.db.insert("audit", ts="2026-01-01T00:00:0%dZ" % i, project="demo",
                        session_key="s", tool="jobs", args="{}", result="ok")
        assert client.get("/api/audit?n=abc").status_code == 400
        r_neg = client.get("/api/audit?n=-1")
        assert r_neg.status_code == 200
        assert len(r_neg.json()["audit"]) == 1
        r_zero = client.get("/api/audit?n=0")
        assert r_zero.status_code == 200
        assert len(r_zero.json()["audit"]) == 1


def test_cli_port_flag_consistency_and_zero_cores_per_node(monkeypatch):
    from hpcport import cli

    p = cli.build_parser()
    assert p.parse_args(["jobs", "--port", "9010"]).port == 9010
    assert p.parse_args(["approvals", "--port", "9011"]).port == 9011
    assert p.parse_args(["poll", "--port", "9012"]).port == 9012
    assert p.parse_args(["project", "list", "--port", "9013"]).port == 9013
    assert p.parse_args(["project", "--port", "9014", "init", "demo"]).port == 9014
    assert p.parse_args(["cluster", "add", "c1", "--port", "9015", "--cores-per-node", "0"]).port == 9015
    assert p.parse_args(["cluster", "attach", "demo", "c1", "--port", "9016"]).port == 9016

    captured = {}
    monkeypatch.setattr(cli.stdio_bridge, "ensure_daemon", lambda port=None: port or 8765)

    def fake_api(port, method, path, payload=None):
        captured["port"] = port
        captured["path"] = path
        captured["payload"] = payload
        return {"name": "c1", "version": 1}

    monkeypatch.setattr(cli, "_api", fake_api)
    args = p.parse_args(["cluster", "add", "c1", "--port", "9015", "--cores-per-node", "0"])
    cli._cmd_cluster(args)
    assert captured["port"] == 9015
    assert captured["payload"]["data"]["cores_per_node"] == 0


def test_approval_decide_hardening_and_client_header_notice_isolation(hpc_home, tmp_path):
    from hpcport.stdio_bridge import build_forward_headers

    d, ex, app, opened, remote, _ = _make_app(hpc_home, tmp_path)
    hdrs, _ = build_forward_headers('{"jsonrpc":"2.0","id":1,"method":"ping"}',
                                    client_id="stdio-abc123")
    assert hdrs["X-HPCPort-Client"] == "stdio-abc123"

    with TestClient(app, base_url="http://127.0.0.1:8765", raise_server_exceptions=False) as client:
        assert client.post(
            "/api/auth/pin", json={"pin": d.pairing_pin}, headers={"X-HPCPort-UI": "1"},
        ).status_code == 200

        # 1. Colliding parameter names or non-string comment return 400 (never 500)
        aid = d.settings.propose_preset("demo", "gpu01", {"guide": "x"}, "note")["approval"]
        r_col = client.post(
            "/api/approvals/%d/approve" % aid,
            json={"approved": False},
            headers={"X-HPCPort-UI": "1"},
        )
        assert r_col.status_code == 400
        assert "approved" in r_col.json()["error"]

        r_aid = client.post(
            "/api/approvals/%d/approve" % aid,
            json={"aid": 999},
            headers={"X-HPCPort-UI": "1"},
        )
        assert r_aid.status_code == 400

        r_cmt = client.post(
            "/api/approvals/%d/approve" % aid,
            json={"comment": 12345},
            headers={"X-HPCPort-UI": "1"},
        )
        assert r_cmt.status_code == 400
        assert "comment" in r_cmt.json()["error"]

        # Dashboard open still succeeds cleanly via worker thread
        r_open = client.post("/api/dashboard/open", json={"tab": "jobs"},
                             headers={"X-HPCPort-UI": "1"})
        assert r_open.status_code == 200
        assert r_open.json()["opened"] is True

        # 2. Modern 2026-07-28 clients without Mcp-Session-Id isolate notice cursors via X-HPCPort-Client
        def call_with_client(cid: str, req_id: int, tool_name: str):
            r = client.post(
                "/p/demo/mcp",
                headers={
                    "Accept": "application/json, text/event-stream",
                    "MCP-Protocol-Version": "2026-07-28",
                    "MCP-Method": "tools/call",
                    "MCP-Name": tool_name,
                    "X-HPCPort-Client": cid,
                },
                json={
                    "jsonrpc": "2.0", "id": req_id, "method": "tools/call",
                    "params": {
                        "name": tool_name, "arguments": {},
                        "_meta": {
                            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                            "io.modelcontextprotocol/clientInfo": {"name": "c", "version": "1"},
                            "io.modelcontextprotocol/clientCapabilities": {},
                        },
                    },
                },
            )
            assert r.status_code == 200, r.text
            return r.json()["result"]["content"][0]["text"]

        # Initialize both clients' cursors
        call_with_client("stdio-client-A", 1, "jobs")
        call_with_client("stdio-client-B", 2, "jobs")

        # Emit a project notice; BOTH client A and client B must receive it independently
        d.waits.notify("demo", "preset_updated", "cluster:gpu01", {"cluster": "gpu01", "version": 2})
        txt_a = call_with_client("stdio-client-A", 3, "jobs")
        txt_b = call_with_client("stdio-client-B", 4, "jobs")
        assert "[HPCPort notices]" in txt_a and "gpu01" in txt_a
        assert "[HPCPort notices]" in txt_b and "gpu01" in txt_b


def test_snippets_launch_hpcport_by_absolute_path():
    import shlex

    from hpcport import server

    tomllib = pytest.importorskip("tomllib")  # Python 3.11+

    cmd = ["/opt/My Tools/bin/hpcport"]
    snips = server._mcp_snippets("demo", 8765, command=cmd)
    codex = tomllib.loads(snips["codex"]["code"])["mcp_servers"]["hpcport"]
    assert codex == {"command": cmd[0], "args": ["mcp"]}
    assert json.loads(snips["opencode"]["code"])["mcp"]["hpcport"]["command"] == cmd + ["mcp"]
    anti = json.loads(snips["antigravity"]["code"])["mcpServers"]["hpcport"]
    assert anti == {"command": cmd[0], "args": ["mcp", "--project", "demo"]}
    claude = shlex.split(snips["claude_code"]["code"])
    assert claude[claude.index("--") + 1:] == cmd + ["mcp"]

    # Interpreter fallback: the module invocation is split into command + args.
    py = ["/usr/bin/python3", "-m", "hpcport.cli"]
    snips = server._mcp_snippets("demo", 8765, command=py)
    codex = tomllib.loads(snips["codex"]["code"])["mcp_servers"]["hpcport"]
    assert codex == {"command": py[0], "args": py[1:] + ["mcp"]}
    anti = json.loads(snips["antigravity"]["code"])["mcpServers"]["hpcport"]
    assert anti["args"] == py[1:] + ["mcp", "--project", "demo"]


def test_hpcport_command_never_relies_on_path(tmp_path, monkeypatch):
    from hpcport import config

    venv_bin = tmp_path / "venv" / "bin"
    venv_bin.mkdir(parents=True)
    python = venv_bin / "python"
    python.write_text("")
    monkeypatch.setattr(sys, "executable", str(python))

    # Nothing next to the interpreter and nothing on PATH: run the module.
    monkeypatch.setattr(config.shutil, "which", lambda name: None)
    assert config.hpcport_command() == [str(python), "-m", "hpcport.cli"]

    # The console script beside the interpreter.
    script = venv_bin / "hpcport"
    script.write_text("#!%s\n" % python)
    script.chmod(0o755)
    assert config.hpcport_command() == [str(script)]

    # A PATH entry of the same install wins (shorter, e.g. ~/.local/bin/hpcport).
    link_dir = tmp_path / "local" / "bin"
    link_dir.mkdir(parents=True)
    (link_dir / "hpcport").symlink_to(script)
    monkeypatch.setattr(config.shutil, "which", lambda name: str(link_dir / "hpcport"))
    assert config.hpcport_command() == [str(link_dir / "hpcport")]

    # A PATH entry of another install is ignored.
    other = tmp_path / "other-hpcport"
    other.write_text("#!/somewhere/else/python\n")
    other.chmod(0o755)
    monkeypatch.setattr(config.shutil, "which", lambda name: str(other))
    assert config.hpcport_command() == [str(script)]
    assert all(Path(p).is_absolute() for p in config.hpcport_command()[:1])


def test_initialize_reports_hpcport_version(hpc_home, tmp_path):
    from hpcport import __version__

    d, ex, app, opened, remote, local_dir = _make_app(hpc_home, tmp_path)
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        r = client.post(
            "/p/demo/mcp",
            headers={"Accept": "application/json, text/event-stream"},
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize",
                  "params": {"protocolVersion": "2025-11-25", "capabilities": {},
                             "clientInfo": {"name": "version-test", "version": "1.0"}}},
        )
        assert r.status_code == 200, r.text
        info = r.json()["result"]["serverInfo"]
    assert info["name"] == "hpcport"
    assert info["version"] == __version__ != ""


def test_doctor_shows_the_command_snippets_use(hpc_home, tmp_path, monkeypatch, capsys):
    import argparse
    import shlex

    from hpcport import cli, stdio_bridge

    monkeypatch.setattr(stdio_bridge, "_daemon_alive", lambda port: False)
    venv_bin = tmp_path / "venv" / "bin"
    venv_bin.mkdir(parents=True)
    python = venv_bin / "python"
    python.write_text("")
    monkeypatch.setattr(sys, "executable", str(python))
    monkeypatch.setattr(config.shutil, "which", lambda name: None)

    def doctor() -> dict:
        cli._cmd_doctor(argparse.Namespace(port=8765, json=True))
        return json.loads(capsys.readouterr().out)

    # Not on PATH (e.g. a venv install): the console script beside the
    # interpreter, not the interpreter itself.
    script = venv_bin / "hpcport"
    script.write_text("#!%s\n" % python)
    script.chmod(0o755)
    assert doctor()["hpcport_bin"] == str(script)

    # No console script at all: the module invocation, ready to paste.
    script.unlink()
    assert doctor()["hpcport_bin"] == shlex.join([str(python), "-m", "hpcport.cli"])


def test_project_patch_refuses_stale_base_version(hpc_home, tmp_path):
    d, _, app, _, remote, _ = _make_app(hpc_home, tmp_path)
    auth = {"Authorization": "Bearer secret-cli-token"}
    dirs = {"clusters": {"bare1": {"extra_roots": [{"path": str(remote), "mode": "ro"}]}}}
    with TestClient(app, base_url="http://127.0.0.1:8765") as client:
        loaded = client.get("/api/projects/demo", headers=auth).json()["version"]
        r = client.patch("/api/projects/demo", headers=auth,
                         json={"changes": {"wake": {"timeout_h": 12}}})
        assert r.status_code == 200
        r = client.patch("/api/projects/demo", headers=auth,
                         json={"changes": dirs, "base_version": loaded})
        assert r.status_code == 400 and r.json()["code"] == "setting_stale"
        assert d.projects["demo"].clusters["bare1"].extra_roots == ()
        r = client.patch("/api/projects/demo", headers=auth,
                         json={"changes": dirs, "base_version": True})
        assert r.status_code == 400
        current = client.get("/api/projects/demo", headers=auth).json()["version"]
        r = client.patch("/api/projects/demo", headers=auth,
                         json={"changes": dirs, "base_version": current})
        assert r.status_code == 200
        assert d.projects["demo"].clusters["bare1"].extra_roots[0].mode == "ro"
