"""Regression coverage for isolated SciX bootstrap and durable session delivery."""

from __future__ import annotations

import json
import shlex

import pytest
from starlette.testclient import TestClient

from hpcport import config
from hpcport.scix import DesktopTransport, ImportBlocked, SessionWatches, initialize_data
from tests.test_server_mcp import _make_app, _mcp_call, _mcp_init_legacy


def test_import_and_skip_leave_existing_state_untouched(hpc_home, tmp_path):
    daemon, _, _, _, _, _ = _make_app(hpc_home, tmp_path)
    daemon.db.set_meta("test-history", "source record")
    daemon.db.insert(
        "permission_grants", project="demo", tool="transfer",
        input_sha256="unused", approval=42, created=1.0,
    )
    imported = tmp_path / "scix" / "hpcport"
    initialize_data(imported, hpc_home, True)
    assert (imported / "projects" / "demo.yaml").read_bytes() == (
        hpc_home / "projects" / "demo.yaml"
    ).read_bytes()
    assert not (imported / "run").exists()
    with config.state_db_path().open("rb") as original:
        assert original.read(16) == b"SQLite format 3\x00"
    from hpcport.db import DB

    copied = DB(imported / "state.db")
    assert copied.get_meta("test-history") == "source record"
    assert copied.all("SELECT * FROM permission_grants") == []
    assert daemon.db.all("SELECT approval FROM permission_grants") == [{"approval": 42}]
    copied.close()

    fresh = tmp_path / "other" / "hpcport"
    initialize_data(fresh, hpc_home, False)
    assert (fresh / ".scix-initialized").is_file()
    assert not (fresh / "state.db").exists()

    daemon.approvals.request("demo", "permission", "Pending test", {})
    blocked = tmp_path / "blocked" / "hpcport"
    with pytest.raises(ImportBlocked, match="active approvals"):
        initialize_data(blocked, hpc_home, True)
    assert not blocked.exists()


def test_desktop_transport_uses_existing_approval_service(hpc_home, tmp_path):
    daemon, _, _, _, _, local = _make_app(hpc_home, tmp_path)
    desktop = DesktopTransport(daemon, "test-secret", start_loop=False)
    with TestClient(desktop, base_url="http://127.0.0.1:8765") as client:
        assert client.get("/api/state").status_code == 401
        client.headers.update({"x-hpcport-desktop": "test-secret",
                               "x-hpcport-client": "session-one",
                               "x-hpcport-scix-call": "approval-call",
                               **config.cwd_headers(str(local))})
        sid = _mcp_init_legacy(client, "/mcp")
        result = _mcp_call(client, "/mcp", sid, 2, "tools/call", {
            "name": "remote_exec",
            "arguments": {"cluster": "bare1", "command": f"rm -f {shlex.quote(str(tmp_path / 'outside'))}", "background": True},
        })["result"]
        assert result["isError"] and "approval" in result["content"][0]["text"].lower()
        requests = client.get("/api/approvals").json()["approvals"]
        assert len(requests) == 1
        approval = requests[0]["id"]
        card_path = "/scix/card?session=session-one&call=approval-call"
        card = client.get(card_path + "&approval=1").json()
        assert card["status"] == "pending"
        assert card["approval"]["detail"]["input"]["command"].startswith("rm -f ")
        assert client.get(card_path.replace("session-one", "other-session")).status_code == 404
        assert client.get("/scix/deliveries").json() == []
        assert client.post(f"/api/approvals/{approval}/reject", json={}).status_code == 403
        decision_path = card_path.replace("/card?", "/card/decision?") + "&decision=reject"
        assert client.post(decision_path, json={}).status_code == 403
        response = client.post(decision_path, json={},
                               headers={"x-hpcport-ui": "1"})
        assert response.status_code == 200
        assert client.get(card_path).json()["status"] == "rejected"
        [event] = client.get("/scix/deliveries").json()
        assert (event["session_key"], event["kind"], event["status"]) == (
            "session-one", "approval", "rejected",
        )
        assert client.get("/scix/deliveries").json() == [event]
        assert client.post("/scix/deliveries", json=[event["id"]]).status_code == 200
        assert client.get("/scix/deliveries").json() == []


def test_native_wait_and_terminal_operation_survive_bridge_reload(hpc_home, tmp_path):
    daemon, _, _, _, _, local = _make_app(hpc_home, tmp_path)
    desktop = DesktopTransport(daemon, "test-secret", start_loop=False)
    with TestClient(
        desktop, base_url="http://127.0.0.1:8765",
        headers={"x-hpcport-desktop": "test-secret", "x-hpcport-client": "session-one",
                 **config.cwd_headers(str(local))},
    ) as client:
        sid = _mcp_init_legacy(client, "/mcp")
        result = _mcp_call(client, "/mcp", sid, 2, "tools/call", {
            "name": "remote_exec",
            "arguments": {"cluster": "bare1", "command": "sleep 30", "background": True},
        })
        assert not result["result"].get("isError", False)
        result = _mcp_call(client, "/mcp", sid, 3, "tools/call", {
            "name": "wait_for", "arguments": {"groups": [{"items": ["op:1"], "priority": 1}]},
        })
        assert "Registered background wait" in result["result"]["content"][0]["text"]
        assert desktop.watches.pending() == []
        with daemon.lock:
            daemon.db.update("ops", {"id": 1}, state="ended", result=json.dumps({"rc": 0}))
            daemon.waits.evaluate()
        restored = SessionWatches(daemon)
        events = restored.pending()
        assert [(event["session_key"], event["kind"]) for event in events] == [
            ("session-one", "op"), ("session-one", "wait"),
        ]
        result = _mcp_call(client, "/mcp", sid, 4, "tools/call", {
            "name": "jobs", "arguments": {"id": "op:1"},
        })["result"]
        assert result["_meta"]["hpcportOutcomes"] == [events[0]["outcome"]]
        restored.acknowledge([event["id"] for event in events])
        assert restored.pending() == []
        daemon.gateway._status(daemon.gateway.op(1), stop=True)


def test_native_slurm_submission_waits_for_human_then_delivers_completion(hpc_home, tmp_path):
    daemon, scheduler, _, _, remote, local = _make_app(hpc_home, tmp_path)
    workdir = remote / "demo_slurm"
    (workdir / "run.sh").write_text(
        "#!/bin/bash\n#SBATCH -p a100\n#SBATCH -n 2\n#SBATCH -t 01:00:00\necho finished\n",
        encoding="utf-8",
    )
    desktop = DesktopTransport(daemon, "test-secret", start_loop=False)
    with TestClient(
        desktop, base_url="http://127.0.0.1:8765",
        headers={"x-hpcport-desktop": "test-secret", "x-hpcport-client": "slurm-session",
                 "x-hpcport-scix-call": "submit-call",
                 **config.cwd_headers(str(local))},
    ) as client:
        sid = _mcp_init_legacy(client, "/mcp")
        result = _mcp_call(client, "/mcp", sid, 2, "tools/call", {
            "name": "submit",
            "arguments": {"cluster": "gpu01", "workdir": str(workdir), "scripts": ["run.sh"],
                          "desc": "isolated regression", "batch": "scix-batch"},
        })["result"]
        assert "approval" in result["content"][0]["text"].lower()
        assert scheduler.sbatch_calls == 0
        card_path = "/scix/card?session=slurm-session&call=submit-call"
        card = client.get(card_path + "&approval=1").json()
        assert card["status"] == "pending" and card["active"]
        assert "#SBATCH" in card["approval"]["detail"]["submission"]["script_texts"]["run.sh"]
        assert client.post(card_path.replace("/card?", "/card/decision?") + "&decision=approve", json={},
                           headers={"x-hpcport-ui": "1"}).status_code == 200
        daemon.cycle(force=True)
        [job] = scheduler.jobs
        first = client.get("/scix/updates").json()
        card = client.get(card_path).json()
        assert card["status"] == "queued" and card["jobs"][0]["slurm_id"] == job
        assert client.get(card_path.replace("/card?", "/card/logs?") + "&job=99999").status_code == 404
        assert client.get(card_path.replace("/card?", "/card/logs?") + f"&job={card['jobs'][0]['id']}").status_code == 200
        scheduler.finish(job)
        daemon.cycle(force=True)
        current = client.get("/scix/updates").json()
        assert current["generation"] == first["generation"]
        assert current["revisions"]["jobs_changed"] > first["revisions"]["jobs_changed"]
        assert client.get(card_path).json()["status"] == "completed"
        [event] = client.get("/scix/deliveries").json()
        assert (event["session_key"], event["kind"], event["subject"], event["status"]) == (
            "slurm-session", "batch", "scix-batch", "completed",
        )


def test_approved_gateway_card_follows_the_operation_started_on_retry(hpc_home, tmp_path):
    daemon, _, _, _, _, local = _make_app(hpc_home, tmp_path)
    desktop = DesktopTransport(daemon, "test-secret", start_loop=False)
    with TestClient(
        desktop, base_url="http://127.0.0.1:8765",
        headers={"x-hpcport-desktop": "test-secret", "x-hpcport-client": "session-one",
                 "x-hpcport-scix-call": "approval-call", **config.cwd_headers(str(local))},
    ) as client:
        sid = _mcp_init_legacy(client, "/mcp")
        arguments = {"cluster": "bare1", "command":
                     f"rm -f {shlex.quote(str(tmp_path / 'missing'))}; printf result"}
        first = _mcp_call(client, "/mcp", sid, 2, "tools/call", {
            "name": "remote_exec", "arguments": arguments,
        })["result"]
        assert first["isError"]
        path = "/scix/card?session=session-one&call=approval-call"
        decision = path.replace("/card?", "/card/decision?") + "&decision=approve"
        assert client.post(decision, headers={"x-hpcport-ui": "1"}, json={}).status_code == 200
        assert client.get(path).json()["status"] == "approved"
        client.headers["x-hpcport-scix-call"] = "approved-retry"
        _mcp_call(client, "/mcp", sid, 3, "tools/call", {"name": "remote_exec", "arguments": arguments})
        card = client.get(path).json()
        assert card == client.get(path.replace("approval-call", "approved-retry")).json()
        assert card["kind"] == "op" and card["status"] == "completed"
        output = client.get(path.replace("/card?", "/card/logs?")).json()["output"]
        assert output.strip() == "result"


def test_management_opens_with_the_origin_projects_canonical_binding(hpc_home, tmp_path):
    daemon, _, _, _, _, local = _make_app(hpc_home, tmp_path)
    child = local / "results"
    child.mkdir()
    alias = tmp_path / "project-link"
    alias.symlink_to(local, target_is_directory=True)
    desktop = DesktopTransport(daemon, "test-secret", start_loop=False)
    with TestClient(
        desktop, base_url="http://127.0.0.1:8765", headers={"x-hpcport-desktop": "test-secret"},
    ) as client:
        for cwd in (local, child, alias):
            response = client.get("/scix/projects", params={"cwd": str(cwd)})
            assert response.status_code == 200
            assert response.json()["project"] == "demo"
        projects = client.get("/scix/projects").json()
        assert projects["project"] is None
        assert projects["projects"] == [{"name": "demo", "cwd": str(local), "clusters": ["bare1", "gpu01"]}]
