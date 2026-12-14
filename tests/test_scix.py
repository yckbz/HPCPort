"""Regression coverage for isolated SciX bootstrap and durable session delivery."""

from __future__ import annotations

import asyncio
import importlib.util
import json
from pathlib import Path
import shlex
import stat
import subprocess
import tarfile
import zipfile

import pytest
from starlette.testclient import TestClient

from hpcport import config
from hpcport import prompts as P
from hpcport.scix import DesktopTransport, ImportBlocked, SessionWatches, initialize_data, tool_definition
from hpcport.server import build_mcp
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


@pytest.mark.parametrize("condition", ["all", "any", "timeout", "prequeued"])
def test_native_wait_owns_its_operations_through_resolution_and_reload(
    hpc_home, tmp_path, monkeypatch, condition,
):
    daemon, _, _, _, _, local = _make_app(hpc_home, tmp_path)
    desktop = DesktopTransport(daemon, "test-secret", start_loop=False)
    a, b = [daemon.db.insert(
        "ops", project="demo", kind="exec", cluster="bare1", spec="{}",
        limit_s=60, state="running", started=daemon.now(),
    ) for _ in range(2)]
    owner = "group-session"
    desktop.watches.track("demo", owner, "op", a, call_id="first")
    desktop.watches.track("demo", owner, "op", b, call_id="second")
    desktop.watches.track("demo", "other-session", "op", a, call_id="other")

    def finish(ident):
        with daemon.lock:
            daemon.db.update("ops", {"id": ident}, state="ended", result=json.dumps({"rc": 0}))
            daemon.waits.evaluate()

    with TestClient(
        desktop, base_url="http://127.0.0.1:8765",
        headers={"x-hpcport-desktop": "test-secret", "x-hpcport-client": owner,
                 "x-hpcport-scix-call": "wait-call", **config.cwd_headers(str(local))},
    ) as client:
        sid = _mcp_init_legacy(client, "/mcp")
        queue = f"/scix/deliveries?session={owner}"
        if condition == "prequeued":
            finish(a)
            [stale] = client.get(queue).json()
            assert stale["kind"] == "op" and stale["subject"] == str(a)

        args = {
            "name": "wait_for", "arguments": {
                "groups": [{"items": [f"op:{a:02d}", f"op:{b}"], "priority": 2 if condition == "any" else 1}],
                "timeout_h": 1,
            },
        }
        for req_id in (2, 3):
            result = _mcp_call(client, "/mcp", sid, req_id, "tools/call", args)["result"]
            assert "Registered wait #1" in result["content"][0]["text"]
        assert client.get(queue).json() == []

        if condition != "prequeued":
            finish(a)
        assert client.get(f"/scix/card?session={owner}&call=first").json()["status"] == "completed"
        assert client.get(f"/scix/card?session={owner}&call=second").json()["status"] == "running"
        restored = SessionWatches(daemon)
        if condition != "any":
            assert restored.pending(owner) == []
        [other] = restored.pending("other-session")
        assert other["kind"] == "op" and other["subject"] == str(a)

        if condition == "timeout":
            deadline = daemon.db.one("SELECT timeout_at FROM waits WHERE id=1")["timeout_at"]
            monkeypatch.setattr(daemon.waits, "now", lambda: deadline)
            with daemon.lock:
                daemon.waits.evaluate()
        elif condition != "any":
            finish(b)

        [event] = restored.pending(owner)
        assert (event["kind"], event["status"]) == ("wait", "timeout" if condition == "timeout" else "done")
        assert restored.pending(owner) == [event]
        restored.acknowledge([event["id"]])
        finish(b)
        assert client.get(f"/scix/card?session={owner}&call=second").json()["status"] == "completed"
        assert client.get(queue).json() == []

        result = _mcp_call(client, "/mcp", sid, 4, "tools/call", {
            "name": "jobs", "arguments": {"id": f"op:{a}"},
        })["result"]
        assert result["_meta"]["hpcportOutcomes"] == [other["outcome"]]


@pytest.mark.parametrize("fail_frac,status", [(None, None), (0.25, "fail")])
def test_native_group_failure_is_a_wake_condition_only_when_requested(hpc_home, tmp_path, fail_frac, status):
    daemon, _, _, _, _, _ = _make_app(hpc_home, tmp_path)
    desktop = DesktopTransport(daemon, "test-secret", start_loop=False)
    owner = "batch-group"
    daemon.db.insert("batches", project="demo", batch="grouped", cluster="gpu01",
                     workdir="/grouped", desc="test", created=daemon.now())
    for state in ("queued", "failed"):
        daemon.db.insert("jobs", project="demo", batch="grouped", submit_no=1, cluster="gpu01",
                         workdir="/grouped", script=f"{state}.sh", state=state,
                         t_register=daemon.now())
    desktop.watches.track("demo", owner, "batch", "grouped", call_id="batch")
    desktop.watches.register_wait("demo", owner, call_id="group",
                                  groups=[{"items": ["grouped"]}], timeout_h=None,
                                  fail_frac=fail_frac, note="")
    with daemon.lock:
        daemon.waits.evaluate()
    events = desktop.watches.pending(owner)
    assert [(event["kind"], event["status"]) for event in events] == ([("wait", status)] if status else [])
    assert desktop.watches.card(desktop.watches.card_row(owner, "batch"))["active"]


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


def test_conversation_exec_returns_short_output_and_wakes_only_for_long_work(hpc_home, tmp_path, monkeypatch):
    daemon, _, _, _, _, local = _make_app(hpc_home, tmp_path)
    monkeypatch.setattr(P, "SCIX_SETTLE_S", 0.5)
    desktop = DesktopTransport(daemon, "test-secret", start_loop=False)
    owner = "exec-session"
    with TestClient(
        desktop, base_url="http://127.0.0.1:8765",
        headers={"x-hpcport-desktop": "test-secret", "x-hpcport-client": owner,
                 "x-hpcport-scix-call": "short-call", **config.cwd_headers(str(local))},
    ) as client:
        sid = _mcp_init_legacy(client, "/mcp")
        short = _mcp_call(client, "/mcp", sid, 2, "tools/call", {
            "name": "remote_exec", "arguments": {"cluster": "bare1", "command": "echo QUICK"},
        })["result"]
        assert not short["isError"] and "QUICK" in short["content"][0]["text"]
        assert short["_meta"]["hpcportOutcomes"]
        watched = "SELECT kind FROM scix_watches WHERE session_key = ?"
        assert daemon.db.all(watched, (owner,)) == []

        client.headers["x-hpcport-scix-call"] = "long-call"
        long = _mcp_call(client, "/mcp", sid, 3, "tools/call", {
            "name": "remote_exec", "arguments": {"cluster": "bare1", "command": "sleep 30"},
        })["result"]
        text = long["content"][0]["text"]
        assert "still running" in text and "woken when it ends" in text
        op = daemon.db.one("SELECT * FROM ops ORDER BY id DESC LIMIT 1")
        # The settled command keeps the background time limit instead of the 120 s foreground one.
        assert op["state"] == "running" and op["limit_s"] == daemon.projects["demo"].clusters["bare1"].exec_timeout_s
        spec = json.loads(op["spec"])
        assert spec["background"] is False and spec["settle"] is True
        assert daemon.db.all(watched, (owner,)) == [{"kind": "op"}]
        daemon.gateway.stop("demo", op["id"], by="agent")


def test_conversation_tool_definitions_describe_the_conversation_behaviour(hpc_home):
    from hpcport.daemon import Daemon

    tools = [tool_definition(tool.model_dump(by_alias=True, include={"name", "description", "input_schema"}))
             for tool in asyncio.run(build_mcp(Daemon()).list_tools())]
    by_name = {tool["name"]: tool for tool in tools}
    assert len(by_name) == 10 and set(P.SCIX_TOOLS) <= set(by_name)
    for (name, argument) in P.SCIX_ARGS:
        assert argument in by_name[name]["inputSchema"]["properties"]
    for name, omitted in P.SCIX_OMITTED_ARGS.items():
        assert not set(omitted) & set(by_name[name]["inputSchema"]["properties"])
    for tool in tools:
        description = tool["description"]
        assert "Web dashboard" not in description and "{" not in description
    assert f"Waits up to {P.SCIX_SETTLE_S}s" in by_name["remote_exec"]["description"]
    assert by_name["remote_exec"]["inputSchema"]["properties"]["background"]["default"] is False


def test_conversation_info_and_errors_use_conversation_texts(hpc_home, tmp_path):
    daemon, _, _, _, _, local = _make_app(hpc_home, tmp_path)
    desktop = DesktopTransport(daemon, "test-secret", start_loop=False)
    with TestClient(
        desktop, base_url="http://127.0.0.1:8765",
        headers={"x-hpcport-desktop": "test-secret", "x-hpcport-client": "info-session",
                 **config.cwd_headers(str(local))},
    ) as client:
        sid = _mcp_init_legacy(client, "/mcp")
        text = _mcp_call(client, "/mcp", sid, 2, "tools/call", {"name": "info", "arguments": {}})["result"]["content"][0]["text"]
        assert "HPCPort in SciX for project `demo`" in text and "bare1" in text
        assert "Web dashboard" not in text and "hpcport_submit" in text

        client.headers.update(config.cwd_headers(str(tmp_path)))
        unbound = _mcp_call(client, "/mcp", sid, 3, "tools/call", {"name": "jobs", "arguments": {}})["result"]
        assert unbound["isError"] and "HPCPort management page" in unbound["content"][0]["text"]
        assert "hpcport mcp" not in unbound["content"][0]["text"]


def _load_scix_build():
    path = Path(__file__).resolve().parents[1] / "scix" / "build.py"
    spec = importlib.util.spec_from_file_location("scix_build", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_build_resolve_output_infers_format_and_rejects_mismatches(tmp_path):
    build = _load_scix_build()
    assert build.resolve_output(None, None) == (build.ROOT / "dist" / "hpcport-scix.zip", "zip")
    assert build.resolve_output(None, "tgz") == (build.ROOT / "dist" / "hpcport-scix.tgz", "tgz")
    assert build.resolve_output(tmp_path / "pkg.zip", None) == (tmp_path / "pkg.zip", "zip")
    assert build.resolve_output(tmp_path / "pkg.tgz", None) == (tmp_path / "pkg.tgz", "tgz")
    assert build.resolve_output(tmp_path / "pkg.tar.gz", None) == (tmp_path / "pkg.tar.gz", "tgz")
    assert build.resolve_output(tmp_path / "PKG.TGZ", None) == (tmp_path / "PKG.TGZ", "tgz")
    assert build.resolve_output(tmp_path / "pkg.bundle", "tgz") == (tmp_path / "pkg.bundle", "tgz")

    for bad_args in (
        (tmp_path / "pkg.zip", "tgz"),
        (tmp_path / "pkg.tgz", "zip"),
        (tmp_path / "pkg.tar.gz", "zip"),
        (tmp_path / "pkg.bundle", None),
        (tmp_path, "tgz"),
    ):
        with pytest.raises(ValueError):
            build.resolve_output(*bad_args)


def test_build_write_archive_produces_matching_zip_and_npm_tgz(tmp_path):
    build = _load_scix_build()
    bundle = tmp_path / "bundle"
    (bundle / "python").mkdir(parents=True)
    (bundle / "package.json").write_text('{"name":"@yckbz/hpcport-scix","version":"0.5.0"}\n', encoding="utf-8")
    mod = bundle / "python" / "mod.py"
    mod.write_text("VALUE = 1\n", encoding="utf-8")
    script = bundle / "python" / "run.sh"
    script.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
    script.chmod(0o755)
    (bundle / "python" / "alias.py").symlink_to(mod)

    zip_out = tmp_path / "out" / "bundle.zip"
    tgz_out = tmp_path / "out" / "bundle.tgz"
    build.write_archive(bundle, zip_out, "zip")
    build.write_archive(bundle, tgz_out, "tgz")

    with zipfile.ZipFile(zip_out) as archive:
        assert archive.testzip() is None
        zip_names = sorted(archive.namelist())
        assert zip_names == ["package.json", "python/alias.py", "python/mod.py", "python/run.sh"]
        assert archive.read("python/alias.py") == b"VALUE = 1\n"

    with tarfile.open(tgz_out, "r:gz") as archive:
        members = archive.getmembers()
        assert [m.name for m in members] == [f"package/{name}" for name in zip_names]
        by_name = {m.name: m for m in members}
        assert all(m.isreg() and m.uid == 0 and m.gid == 0 and m.uname == "" and m.gname == "" for m in members)
        assert stat.S_IMODE(by_name["package/python/run.sh"].mode) & 0o111 == 0o111
        assert archive.extractfile(by_name["package/python/alias.py"]).read() == b"VALUE = 1\n"

    assert stat.S_IMODE(zip_out.stat().st_mode) == 0o644
    assert stat.S_IMODE(tgz_out.stat().st_mode) == 0o644
    assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["bundle.tgz", "bundle.zip"]


def test_build_id_follows_bundle_contents_and_is_written_to_the_bundle(tmp_path):
    build = _load_scix_build()
    bundle = tmp_path / "bundle"
    (bundle / "python").mkdir(parents=True)
    (bundle / "host.js").write_text("export {};\n", encoding="utf-8")
    (bundle / "python" / "mod.py").write_text("VALUE = 1\n", encoding="utf-8")

    first = build.write_build_id(bundle)
    assert json.loads((bundle / build.BUILD_FILE).read_text(encoding="utf-8")) == {"build": first}
    # The identity file does not take part in the identity it records.
    assert build.bundle_id(bundle) == first

    (bundle / "python" / "mod.py").write_text("VALUE = 2\n", encoding="utf-8")
    changed = build.bundle_id(bundle)
    assert changed != first
    (bundle / "python" / "mod.py").rename(bundle / "python" / "other.py")
    assert build.bundle_id(bundle) not in (first, changed)


def test_build_find_native_binaries_detects_shared_libraries(tmp_path):
    build = _load_scix_build()
    bundle = tmp_path / "bundle"
    (bundle / "python" / "pkg").mkdir(parents=True)
    (bundle / "python" / "pkg" / "pure.py").write_text("x = 1\n", encoding="utf-8")
    assert build.find_native_binaries(bundle) == []
    (bundle / "python" / "pkg" / "ext.cpython-312-darwin.so").write_bytes(b"\x00")
    (bundle / "native.node").write_bytes(b"\x00")
    assert build.find_native_binaries(bundle) == ["native.node", "python/pkg/ext.cpython-312-darwin.so"]


def test_engine_installs_locked_dependencies_on_demand_and_caches_them(tmp_path):
    engine_path = Path(__file__).resolve().parents[1] / "scix" / "engine.js"
    data_dir = tmp_path / "home" / "hpcport"
    calls_log = tmp_path / "pip-calls.log"
    fail_flag = tmp_path / "fail-pip"
    abi_file = tmp_path / "abi-tag"
    abi_file.write_text("cpython-312 macosx-11.0-arm64\n", encoding="utf-8")
    fake_python = tmp_path / "fake-python"
    fake_python.write_text(
        "#!/bin/sh\n"
        f"if [ \"$1\" = '-B' ] && [ \"$2\" = '-c' ]; then\n"
        f"  cat {shlex.quote(str(abi_file))}\n"
        "  exit 0\n"
        "fi\n"
        f"echo \"$*\" >> {shlex.quote(str(calls_log))}\n"
        f"if [ -f {shlex.quote(str(fail_flag))} ]; then\n"
        "  echo 'simulated offline error' >&2\n"
        "  exit 1\n"
        "fi\n"
        "target=''\n"
        "while [ $# -gt 0 ]; do\n"
        "  if [ \"$1\" = '--target' ]; then target=\"$2\"; shift 2; else shift; fi\n"
        "done\n"
        "mkdir -p \"$target\"\n"
        "printf 'installed\\n' > \"$target/marker.py\"\n",
        encoding="utf-8",
    )
    fake_python.chmod(0o755)

    # 1. Offline bundle without requirements.lock: never runs pip and keeps single PYTHONPATH entry.
    offline_pkg = tmp_path / "offline-pkg"
    (offline_pkg / "python").mkdir(parents=True)

    # 2. Pure-source bundle with requirements.lock: installs atomically beside data_dir,
    #    cleans staging on failure, coalesces concurrent calls, caches across calls, and
    #    reinstalls into a separate directory when the Python ABI changes at the same path.
    source_pkg = tmp_path / "source-pkg"
    (source_pkg / "python").mkdir(parents=True)
    (source_pkg / "requirements.lock").write_text("demo==1.0.0 --hash=sha256:00\n", encoding="utf-8")

    script = f"""
import assert from "node:assert/strict";
import {{ access, readdir, unlink, writeFile }} from "node:fs/promises";
import {{ delimiter, join }} from "node:path";
import {{ pathToFileURL }} from "node:url";
const {{ Engine }} = await import(pathToFileURL({json.dumps(str(engine_path))}).href);

const stop = new AbortController();
const resolvePython = async () => ({{ python: {json.dumps(str(fake_python))}, env: {{}} }});

const offline = new Engine({{
  data: {json.dumps(str(data_dir))},
  legacy: {json.dumps(str(tmp_path / "legacy"))},
  python: resolvePython,
  signal: stop.signal,
  packageRoot: {json.dumps(str(offline_pkg))},
}});
const offlineEnv = await offline.python();
assert.equal(offlineEnv.env.PYTHONPATH, {json.dumps(str(offline_pkg / "python"))});

const source = new Engine({{
  data: {json.dumps(str(data_dir))},
  legacy: {json.dumps(str(tmp_path / "legacy"))},
  python: resolvePython,
  signal: stop.signal,
  packageRoot: {json.dumps(str(source_pkg))},
}});

// Failed install cleans up staging and leaves data_dir untouched.
await writeFile({json.dumps(str(fail_flag))}, "1");
await assert.rejects(() => source.python(), /simulated offline error/);
const depsRoot = {json.dumps(str(tmp_path / "home" / "hpcport-deps"))};
assert.deepEqual(await readdir(depsRoot), []);
await assert.rejects(() => access({json.dumps(str(data_dir))}));

// Subsequent concurrent calls succeed with a single pip invocation and keep data_dir absent.
await unlink({json.dumps(str(fail_flag))});
const [first, second] = await Promise.all([source.python(), source.python()]);
assert.equal(first.env.PYTHONPATH, second.env.PYTHONPATH);
const parts = first.env.PYTHONPATH.split(delimiter);
assert.equal(parts.length, 2);
assert.equal(parts[0], {json.dumps(str(source_pkg / "python"))});
assert.ok(parts[1].startsWith(depsRoot + "/"));
await access(join(parts[1], "marker.py"));
await access(join(parts[1], ".ready"));
await assert.rejects(() => access({json.dumps(str(data_dir))}));

// Third call reuses the cached directory without invoking pip again.
const third = await source.python();
assert.equal(third.env.PYTHONPATH, first.env.PYTHONPATH);

// An upgraded Python ABI at the same path gets its own cache directory and installs fresh wheels.
await writeFile({json.dumps(str(abi_file))}, "cpython-313 macosx-11.0-arm64\\n");
const upgraded = new Engine({{
  data: {json.dumps(str(data_dir))},
  legacy: {json.dumps(str(tmp_path / "legacy"))},
  python: resolvePython,
  signal: stop.signal,
  packageRoot: {json.dumps(str(source_pkg))},
}});
const upgradedEnv = await upgraded.python();
const upgradedParts = upgradedEnv.env.PYTHONPATH.split(delimiter);
assert.equal(upgradedParts.length, 2);
assert.notEqual(upgradedParts[1], parts[1]);
await access(join(upgradedParts[1], ".ready"));
"""
    subprocess.run(["node", "--input-type=module", "-e", script], check=True)
    calls = calls_log.read_text(encoding="utf-8").splitlines()
    # One failed attempt + one coalesced 3.12 install + one 3.13 ABI upgrade install.
    assert len(calls) == 3
    for line in calls:
        assert "-m pip install" in line
        assert "--no-deps" in line and "--only-binary :all:" in line and "--require-hashes" in line
