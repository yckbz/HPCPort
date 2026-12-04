"""Tests for per-project extra remote directories (read-write and read-only)."""

from __future__ import annotations

import pytest

from hpcport import config, guard, messages, remote_dirs
from hpcport.config import ConfigError
from hpcport.daemon import Daemon
from hpcport.gateway import GatewayError, NeedsApproval
from hpcport.jobs import JobError
from tests.fake_slurm import FakeSlurmExecutor
from tests.test_jobs_submits import _write_script


def _dirs(tmp_path):
    remote = tmp_path / "remote"
    scratch = tmp_path / "scratch"          # read-write extra
    share = tmp_path / "share"              # read-only extra
    for p in (remote, scratch, share):
        p.mkdir()
    (share / "data.txt").write_text("shared data", encoding="utf-8")
    return remote, scratch, share


def _setup(hpc_home, tmp_path):
    remote, scratch, share = _dirs(tmp_path)
    local = tmp_path / "workspace"
    local.mkdir()
    ex = FakeSlurmExecutor(tmp_path / "bin")
    d = Daemon(executors={"hpc": ex}, browser_opener=lambda url: True)
    d.settings.create_preset("hpc", {
        "connect": "local", "scheduler": "slurm", "projects_root": str(remote),
        "exec_timeout_s": 60,
    })
    d.settings.create_project("p1", local_dir=str(local))
    d.attach_cluster("p1", "hpc")
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [
        {"path": str(scratch), "mode": "rw"},
        {"path": str(share), "mode": "ro"},
    ]}}})
    return d, ex, local, remote / "p1", scratch, share


# ------------------------------------------------------------------ config
def _parse(extra, root="/work/p"):
    return config.parse_project("p", {"clusters": {"c": {"root": root, "extra_roots": extra}}},
                                "p.yaml", presets={"c": config.ClusterPreset(name="c")})


def test_extra_roots_parse_validate_and_serialize():
    p = _parse([{"path": "/scratch/u/", "mode": "rw"}, {"path": "/share/data", "mode": "ro"},
                {"path": "/share/data/mine", "mode": "rw"}])
    cl = p.clusters["c"]
    assert cl.dirs == (("/work/p", "rw"), ("/scratch/u", "rw"), ("/share/data", "ro"),
                       ("/share/data/mine", "rw"))
    assert config.project_to_dict(p)["clusters"]["c"]["extra_roots"] == [
        {"path": "/scratch/u", "mode": "rw"}, {"path": "/share/data", "mode": "ro"},
        {"path": "/share/data/mine", "mode": "rw"},
    ]
    # Primary root may lie inside an extra directory
    assert _parse([{"path": "/work", "mode": "ro"}]).clusters["c"].extra_roots[0].path == "/work"
    assert "extra_roots" not in config.project_to_dict(_parse(None))["clusters"]["c"]

    bad = [
        "not a list",
        ["/scratch"],
        [{"path": "/scratch"}],
        [{"path": "/scratch", "mode": "rwx"}],
        [{"path": "/scratch", "mode": "rw", "extra": 1}],
        [{"path": "scratch", "mode": "rw"}],
        [{"path": "/", "mode": "ro"}],
        [{"path": "/a/../b", "mode": "ro"}],
        [{"path": "/a//b", "mode": "ro"}],
        [{"path": "/a\nb", "mode": "ro"}],
        [{"path": "/a\n", "mode": "ro"}],
        [{"path": "/my data", "mode": "ro"}],       # transfers cannot carry spaces
        [{"path": "/caf\u00e9", "mode": "ro"}],
        [{"path": "/work/p/sub", "mode": "ro"}],           # inside remote root
        [{"path": "/work/p", "mode": "rw"}],               # equals remote root
        [{"path": "/s", "mode": "rw"}, {"path": "/s/x", "mode": "rw"}],
        [{"path": "/s", "mode": "rw"}, {"path": "/s/x", "mode": "ro"}],
        [{"path": "/s", "mode": "ro"}, {"path": "/s/x", "mode": "ro"}],
        [{"path": "/s", "mode": "ro"}, {"path": "/s", "mode": "rw"}],
    ]
    for extra in bad:
        with pytest.raises(ConfigError):
            _parse(extra)


def test_extra_roots_survive_yaml_edits_and_preset_updates(hpc_home, tmp_path):
    d, _, _, _, scratch, share = _setup(hpc_home, tmp_path)
    reloaded = config.load_project("p1", presets=d.presets)
    assert reloaded.clusters["hpc"].dirs[1:] == ((str(scratch), "rw"), (str(share), "ro"))
    # A preset update rebuilds attached clusters without dropping project directories
    d.settings.update_preset("hpc", {"guide": "use module load"})
    assert d.projects["p1"].clusters["hpc"].extra_roots == reloaded.clusters["hpc"].extra_roots
    # Clearing the list removes the key
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": None}}})
    assert d.projects["p1"].clusters["hpc"].extra_roots == ()
    assert "extra_roots:" not in config.project_file("p1").read()
    # Invalid lists are refused and leave the config untouched
    from hpcport.settings import SettingError
    with pytest.raises((ConfigError, SettingError)):
        d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [
            {"path": "relative", "mode": "rw"}]}}})
    assert d.projects["p1"].clusters["hpc"].extra_roots == ()


def test_info_lists_extra_directories(hpc_home, tmp_path):
    d, _, _, _, scratch, share = _setup(hpc_home, tmp_path)
    text = messages.server_instructions(d.projects["p1"])
    assert "`%s` (read-write)" % scratch in text
    assert "`%s` (read-only)" % share in text


# ------------------------------------------------------------------ remote_dirs
def test_access_union_and_root_slash():
    dirs = [("/work/p", "rw"), ("/share", "ro"), ("/share/mine", "rw")]
    assert remote_dirs.access(dirs, "/work/p/x") == "rw"
    assert remote_dirs.access(dirs, "/share/x") == "ro"
    assert remote_dirs.access(dirs, "/share/mine/x") == "rw"
    assert remote_dirs.access(dirs, "/sharex") is None
    assert remote_dirs.access([("/", "rw")], "/etc") is None
    assert remote_dirs.shown_path([("/s", "/real/s"), ("/w", "/real/w")], "/real/s/a") == "/s/a"
    # First directory in configuration order wins, so a later alias never respells a path
    assert remote_dirs.shown_path([("/root", "/real/p"), ("/alias", "/real/p/runs")],
                                  "/real/p/runs/a") == "/root/runs/a"
    assert remote_dirs.shown_path([("/s", "/real/s")], "/real/s") == "/s"
    assert remote_dirs.real_path([("/s", "/real/s")], "/s/a") == "/real/s/a"
    assert remote_dirs.real_path([("/s", "/real/s")], "/s") == "/real/s"
    assert remote_dirs.real_path([("/s", None)], "/s/a") is None


# ------------------------------------------------------------------ gateway
def test_exec_and_transfer_respect_modes(hpc_home, tmp_path, monkeypatch):
    # pytest's tmp_path lies under /tmp, which the guard treats as shared scratch space
    monkeypatch.setattr(guard, "SHARED", ())
    d, _, local, root, scratch, share = _setup(hpc_home, tmp_path)
    (local / "in.txt").write_text("payload", encoding="utf-8")

    # Commands may run in any project directory
    r = d.gateway.exec("p1", "hpc", "cat data.txt", cwd=str(share))
    assert r["op"]["result"]["rc"] == 0 and "shared data" in r["op"]["result"]["head"]
    r = d.gateway.exec("p1", "hpc", "pwd", cwd=str(scratch))
    assert r["op"]["result"]["rc"] == 0
    with pytest.raises(GatewayError) as e:
        d.gateway.exec("p1", "hpc", "pwd", cwd=str(tmp_path))
    assert e.value.code == "bad_cwd"

    # Uploads need a read-write directory
    with pytest.raises(GatewayError) as e:
        d.gateway.exec("p1", "hpc", "ls", cwd=str(share), upload=["in.txt"])
    assert e.value.code == "remote_readonly"
    assert not (share / "in.txt").exists()
    r = d.gateway.exec("p1", "hpc", "cat in.txt", cwd=str(scratch), upload=["in.txt"])
    assert "payload" in r["op"]["result"]["head"]

    # Destructive commands in read-only directories need approval
    d.permissions.wait_s = 0.05
    with pytest.raises(NeedsApproval):
        d.gateway.exec("p1", "hpc", "rm -f %s/data.txt" % share)
    assert (share / "data.txt").exists()
    d.gateway.exec("p1", "hpc", "rm -f %s/in.txt" % scratch)
    assert not (scratch / "in.txt").exists()

    # Transfers: read-only only as source
    r = d.gateway.transfer("p1", "hpc:%s/data.txt" % share, "copy.txt")
    assert r["op"]["state"] == "ended" and (local / "copy.txt").read_text() == "shared data"
    with pytest.raises(GatewayError) as e:
        d.gateway.transfer("p1", "in.txt", "hpc:%s/in.txt" % share)
    assert e.value.code == "remote_readonly"
    r = d.gateway.transfer("p1", "in.txt", "hpc:%s/in.txt" % scratch)
    assert r["op"]["state"] == "ended" and (scratch / "in.txt").exists()
    r = d.gateway.transfer("p1", "hpc:%s/in.txt" % scratch, "hpc:back.txt")
    assert r["op"]["state"] == "ended" and (root / "back.txt").exists()


def test_symlinks_resolve_to_the_directory_they_reach(hpc_home, tmp_path):
    d, _, local, root, scratch, share = _setup(hpc_home, tmp_path)
    (local / "in.txt").write_text("payload", encoding="utf-8")
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "to_share").symlink_to(share)
    (scratch / "escape").symlink_to(outside)

    # Reading through a link into a read-only directory works; writing does not
    r = d.gateway.transfer("p1", "hpc:to_share/data.txt", "via_link.txt")
    assert r["op"]["state"] == "ended"
    with pytest.raises(GatewayError) as e:
        d.gateway.transfer("p1", "in.txt", "hpc:to_share/in.txt")
    assert e.value.code == "remote_readonly"
    assert not (share / "in.txt").exists()
    # A link escaping every project directory stays blocked
    with pytest.raises(GatewayError) as e:
        d.gateway.transfer("p1", "in.txt", "hpc:%s/escape/in.txt" % scratch)
    assert e.value.code == "remote_outside"
    assert not (outside / "in.txt").exists()
    with pytest.raises(GatewayError) as e:
        d.gateway.exec("p1", "hpc", "pwd", cwd="%s/escape" % scratch)
    assert e.value.code == "bad_cwd"


def test_missing_extra_directory_is_reported_and_picked_up_later(hpc_home, tmp_path):
    d, _, local, _, scratch, _ = _setup(hpc_home, tmp_path)
    later = tmp_path / "later"
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [
        {"path": str(scratch), "mode": "rw"}, {"path": str(later), "mode": "rw"}]}}})
    (local / "in.txt").write_text("payload", encoding="utf-8")
    with pytest.raises(GatewayError) as e:
        d.gateway.transfer("p1", "in.txt", "hpc:%s/in.txt" % later)
    assert e.value.code == "no_root" and e.value.params["root"] == str(later)
    # Other directories keep working meanwhile
    d.gateway.transfer("p1", "in.txt", "hpc:%s/in.txt" % scratch)
    later.mkdir()
    r = d.gateway.transfer("p1", "in.txt", "hpc:%s/in.txt" % later)
    assert r["op"]["state"] == "ended" and (later / "in.txt").exists()


def test_removed_directory_is_no_longer_usable(hpc_home, tmp_path):
    d, _, _, _, scratch, _ = _setup(hpc_home, tmp_path)
    d.gateway.exec("p1", "hpc", "pwd", cwd=str(scratch))
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": None}}})
    with pytest.raises(GatewayError) as e:
        d.gateway.exec("p1", "hpc", "pwd", cwd=str(scratch))
    assert e.value.code == "bad_cwd"


# ------------------------------------------------------------------ jobs
def test_submit_from_read_write_extra_only(hpc_home, tmp_path):
    d, _, _, _, scratch, share = _setup(hpc_home, tmp_path)
    _write_script(scratch / "run" / "s.sh", partition="debug")
    res = d.jobs.submit("p1", "hpc", str(scratch / "run"), ["s.sh"], desc="extra", wait_s=0)
    assert res["n"] == 1
    assert d.jobs.summary("p1", res["batch"])["workdir"] == str(scratch / "run")

    _write_script(share / "s.sh", partition="debug")
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", str(share), ["s.sh"], desc="ro", wait_s=0)
    assert e.value.code == "workdir_readonly"
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", str(tmp_path), ["s.sh"], desc="out", wait_s=0)
    assert e.value.code == "workdir_outside"


def test_unregistered_jobs_in_shared_directories(hpc_home, tmp_path):
    d, _, _, root, scratch, share = _setup(hpc_home, tmp_path)
    d.settings.create_project("p2", local_dir=str(tmp_path / "ws2"))
    d.attach_cluster("p2", "hpc")
    d.settings.update_project("p2", {"clusters": {"hpc": {"extra_roots": [
        {"path": str(scratch), "mode": "rw"}, {"path": str(share), "mode": "ro"}]}}})
    with d.lock:
        d.jobs._note_unregistered("hpc", {
            "901": {"workdir": str(root / "a")},          # only p1
            "902": {"workdir": str(scratch / "b")},       # shared by p1 and p2
            "903": {"workdir": str(share / "c")},         # read-only: never a project job
            "904": {"workdir": str(tmp_path / "x")},      # outside every project
        })
        rows = {u["slurm_id"]: u["project"] for u in d.jobs.unregistered()}
        assert rows == {"901": "p1", "902": ""}
        assert {u["slurm_id"] for u in d.jobs.unregistered("p1")} == {"901", "902"}
        assert {u["slurm_id"] for u in d.jobs.unregistered("p2")} == {"902"}
    text = messages.jobs_overview([], [], d.jobs.unregistered("p2"))
    assert "project unknown" in text
    # Shared unknown jobs do not block retiring a project
    preview = d.project_retirement_preview("p2")
    assert "unregistered" not in preview.get("blockers", [])


# ------------------------------------------------------------------ resolved locations, duplicates and sync
def test_cwd_symlink_into_read_only_directory_is_refused(hpc_home, tmp_path, monkeypatch):
    monkeypatch.setattr(guard, "SHARED", ())
    d, _, _, root, scratch, share = _setup(hpc_home, tmp_path)
    (root / "to_share").symlink_to(share)
    (share / "mine").symlink_to(scratch)
    with pytest.raises(GatewayError) as e:
        d.gateway.exec("p1", "hpc", "rm -f data.txt", cwd="to_share")
    assert e.value.code == "cwd_readonly_link"
    assert (share / "data.txt").exists()
    # Reading through the link stays possible
    r = d.gateway.exec("p1", "hpc", "cat data.txt", cwd=str(share))
    assert "shared data" in r["op"]["result"]["head"]
    # Read-only by name but writable in fact: allowed, guard stays strict
    r = d.gateway.exec("p1", "hpc", "pwd", cwd=str(share / "mine"))
    assert r["op"]["result"]["rc"] == 0


def test_write_access_follows_resolved_location(hpc_home, tmp_path):
    d, _, local, _, scratch, share = _setup(hpc_home, tmp_path)
    (share / "mine").symlink_to(scratch)
    (local / "in.txt").write_text("payload", encoding="utf-8")
    _write_script(scratch / "s.sh", partition="debug")
    d.gateway.exec("p1", "hpc", "ls", cwd=str(share / "mine"), upload=["in.txt"])
    assert (scratch / "in.txt").exists()
    d.gateway.transfer("p1", "in.txt", "hpc:%s/mine/in2.txt" % share)
    assert (scratch / "in2.txt").exists()
    assert d.jobs.submit("p1", "hpc", str(share / "mine"), ["s.sh"], desc="x", wait_s=0)["n"] == 1


def test_alias_directory_keeps_duplicate_detection(hpc_home, tmp_path):
    d, _, _, root, _, _ = _setup(hpc_home, tmp_path)
    _write_script(root / "runs" / "s.sh", partition="debug")
    first = d.jobs.submit("p1", "hpc", "runs", ["s.sh"], desc="a", wait_s=0)
    alias = tmp_path / "alias"
    alias.symlink_to(root / "runs")
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [
        {"path": str(alias), "mode": "rw"}]}}})
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", str(alias), ["s.sh"], desc="b", wait_s=0)
    assert e.value.code == "duplicate"
    assert first["workdir"] == str(root / "runs")


def test_submit_reports_missing_directories(hpc_home, tmp_path):
    d, _, _, _, scratch, _ = _setup(hpc_home, tmp_path)
    later = tmp_path / "later"
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [
        {"path": str(scratch), "mode": "rw"}, {"path": str(later), "mode": "rw"}]}}})
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", str(later / "run"), ["s.sh"], desc="x", wait_s=0)
    assert e.value.code == "no_root" and e.value.params["root"] == str(later)
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", str(scratch / "nope"), ["s.sh"], desc="x", wait_s=0)
    assert e.value.code == "workdir_missing"


def test_sync_resolves_shared_directories_before_matching(hpc_home, tmp_path):
    real_scratch = tmp_path / "lustre"
    real_scratch.mkdir()
    shared = tmp_path / "shared"
    shared.symlink_to(real_scratch)
    d, ex, _, _, _, _ = _setup(hpc_home, tmp_path)
    d.settings.create_project("p2", local_dir=str(tmp_path / "ws2"))
    d.attach_cluster("p2", "hpc")
    for name in ("p1", "p2"):
        d.settings.update_project(name, {"clusters": {"hpc": {"extra_roots": [
            {"path": str(shared), "mode": "rw"}]}}})
    _write_script(real_scratch / "s.sh", partition="debug")
    d.jobs.submit("p1", "hpc", str(shared), ["s.sh"], desc="a", wait_s=0)  # caches p1 only
    listed = {"999": {"workdir": str(real_scratch / "x")}}
    d.jobs._cache_dirs("hpc", ex, listed)
    assert d.jobs._real_dirs("p2", "hpc")[str(shared)] == str(real_scratch)
    with d.lock:
        d.jobs._note_unregistered("hpc", listed)
    assert [(u["slurm_id"], u["project"]) for u in d.jobs.unregistered()] == [("999", "")]


def test_config_change_during_resolution_does_not_leave_old_modes(hpc_home, tmp_path, monkeypatch):
    import threading

    monkeypatch.setattr(guard, "SHARED", ())
    d, ex, _, _, scratch, share = _setup(hpc_home, tmp_path)
    (scratch / "keep.txt").write_text("x", encoding="utf-8")
    d.gateway.clear_facts()
    started, release = threading.Event(), threading.Event()
    run = ex.run

    def slow(cmd, *a, **k):
        if "HOME" in cmd and not release.is_set():
            started.set()
            release.wait(5)
        return run(cmd, *a, **k)

    monkeypatch.setattr(ex, "run", slow)
    old_cl = d.projects["p1"].clusters["hpc"]
    t = threading.Thread(target=lambda: d.gateway.facts("p1", old_cl))
    t.start()
    assert started.wait(5)
    # The read-write directory becomes read-only while the old request resolves
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [
        {"path": str(scratch), "mode": "ro"}, {"path": str(share), "mode": "ro"}]}}})
    release.set()
    t.join()
    d.permissions.wait_s = 0.05
    with pytest.raises(NeedsApproval):
        d.gateway.exec("p1", "hpc", "rm -f %s/keep.txt" % scratch)
    assert (scratch / "keep.txt").exists()


def test_stale_project_edit_is_refused(hpc_home, tmp_path):
    from hpcport.settings import SettingError

    d, _, _, _, scratch, _ = _setup(hpc_home, tmp_path)
    loaded = d.settings.project_status("p1")["version"]
    # Another window revokes the read-write directory
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": None}}})
    stale = {"clusters": {"hpc": {"extra_roots": [{"path": str(scratch), "mode": "rw"}]}}}
    with pytest.raises(SettingError) as e:
        d.settings.update_project("p1", stale, base_version=loaded)
    assert e.value.code == "setting_stale"
    assert d.projects["p1"].clusters["hpc"].extra_roots == ()
    current = d.settings.project_status("p1")["version"]
    d.settings.update_project("p1", stale, base_version=current)
    assert d.projects["p1"].clusters["hpc"].extra_roots[0].path == str(scratch)


def test_duplicate_detection_survives_reordered_aliases(hpc_home, tmp_path):
    d, _, _, _, scratch, _ = _setup(hpc_home, tmp_path)
    alias = tmp_path / "alias"
    alias.symlink_to(scratch)
    a, b = {"path": str(scratch), "mode": "rw"}, {"path": str(alias), "mode": "rw"}
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [a, b]}}})
    _write_script(scratch / "s.sh", partition="debug")
    d.jobs.submit("p1", "hpc", str(alias), ["s.sh"], desc="a", wait_s=0)
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [b, a]}}})
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", str(alias), ["s.sh"], desc="b", wait_s=0)
    assert e.value.code == "duplicate"
    # A different directory with the same script name is not a duplicate
    _write_script(scratch / "other" / "s.sh", partition="debug")
    assert d.jobs.submit("p1", "hpc", str(scratch / "other"), ["s.sh"], desc="c", wait_s=0)["n"] == 1


def test_duplicate_detection_with_alias_nested_in_read_only_dir(hpc_home, tmp_path):
    d, _, _, _, scratch, _ = _setup(hpc_home, tmp_path)
    shelf = tmp_path / "shelf"
    shelf.mkdir()
    (shelf / "proj").symlink_to(scratch)
    a = {"path": str(scratch), "mode": "rw"}
    s = {"path": str(shelf), "mode": "ro"}
    b = {"path": str(shelf / "proj"), "mode": "rw"}
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [b, a, s]}}})
    _write_script(scratch / "s.sh", partition="debug")
    d.jobs.submit("p1", "hpc", str(scratch), ["s.sh"], desc="a", wait_s=0)
    # The job is recorded under the alias; the read-only parent now comes first
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [s, a, b]}}})
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", str(scratch), ["s.sh"], desc="b", wait_s=0)
    assert e.value.code == "duplicate"


def test_read_only_dir_under_shared_tmp_needs_approval_to_delete(hpc_home, tmp_path):
    # pytest's tmp_path lies under /tmp, which guard treats as shared and writable
    d, _, _, _, _, share = _setup(hpc_home, tmp_path)
    d.permissions.wait_s = 0.05
    with pytest.raises(NeedsApproval):
        d.gateway.exec("p1", "hpc", "rm -f %s/data.txt" % share)
    assert (share / "data.txt").exists()


def test_duplicate_detection_survives_removing_the_recorded_alias(hpc_home, tmp_path):
    d, _, _, _, scratch, _ = _setup(hpc_home, tmp_path)
    alias = tmp_path / "alias"
    alias.symlink_to(scratch)
    a, b = {"path": str(scratch), "mode": "rw"}, {"path": str(alias), "mode": "rw"}
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [a, b]}}})
    _write_script(scratch / "s.sh", partition="debug")
    d.jobs.submit("p1", "hpc", str(alias), ["s.sh"], desc="a", wait_s=0)
    row = d.db.one("SELECT workdir, real_workdir FROM jobs")
    assert row["workdir"] == str(scratch) and row["real_workdir"] == str(scratch.resolve())
    # The spelling the job was recorded under is no longer configured
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [b]}}})
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", str(alias), ["s.sh"], desc="b", wait_s=0)
    assert e.value.code == "duplicate"
    # Jobs recorded before the resolved location was kept still match by spelling
    d.db.run("UPDATE jobs SET real_workdir = NULL, workdir = ?", (str(alias),))
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", str(alias), ["s.sh"], desc="c", wait_s=0)
    assert e.value.code == "duplicate"
    assert d.db.one("SELECT COUNT(*) AS n FROM jobs")["n"] == 1

def test_registered_jobs_keep_using_the_directory_resolved_at_submission(hpc_home, tmp_path):
    import re
    from pathlib import Path

    from hpcport.executor import LocalExecutor, Result

    d, ex, _, _, scratch, _ = _setup(hpc_home, tmp_path)
    other = tmp_path / "other"
    other.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(scratch)
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [
        {"path": str(alias), "mode": "rw"}, {"path": str(other), "mode": "rw"}]}}})
    real_run = ex.run

    def run(cmd, *a, **kw):
        # Like real sbatch: the wrapper must exist where the submission runs
        if "sbatch --parsable" in cmd:
            wd = re.search(r"cd -- (\S+)", cmd).group(1).strip("'\"")
            wrapper = re.search(r"\.hpcport/job\d+_[0-9a-f]+\.sh", cmd).group(0)
            if not (Path(wd) / wrapper).is_file():
                return Result(1, "", "sbatch: error: Unable to open file " + wrapper)
        if "@@HPCP_REC_" in (kw.get("input") or ""):
            # The fake Slurm only parses quoted paths here; the .sid branch needs plain bash
            return LocalExecutor.run(ex, cmd, *a, **kw)
        return real_run(cmd, *a, **kw)

    ex.run = run
    _write_script(scratch / "s.sh", partition="debug")
    _write_script(scratch / "t.sh", partition="debug")
    r = d.jobs.submit("p1", "hpc", str(alias), ["s.sh"], desc="a", wait_s=0)
    r2 = d.jobs.submit("p1", "hpc", str(alias), ["t.sh"], desc="b", wait_s=0)
    assert r["approval"] is not None and r2["approval"] is not None
    # The alias now leads elsewhere while both jobs wait for approval
    alias.unlink()
    alias.symlink_to(other)

    with d.lock:
        d.approvals.decide(r["approval"], True)
    d.jobs.dispatch_wanted()
    job = d.db.one("SELECT * FROM jobs WHERE script = 's.sh'")
    assert job["state"] == "queued", job["error"]
    assert job["workdir"] == str(alias)  # still shown as configured
    assert "#SBATCH" in d.jobs.read_job_files(job["id"])["script"]

    # Cancelling a job whose dispatch is uncertain finds its .sid where it was written
    pending = d.db.one("SELECT * FROM jobs WHERE script = 't.sh'")
    d.db.run("UPDATE jobs SET dispatch_attempted = 1 WHERE id = ?", (pending["id"],))
    stem = "job%d_%s" % (pending["id"], pending["dispatch_token"])
    (scratch / ".hpcport" / (stem + ".sid")).write_text("4242\n", encoding="utf-8")
    pending["dispatch_attempted"] = 1
    assert d.jobs._reconcile_uncertain("hpc", [pending]) == {pending["id"]: "4242"}

def test_workdir_is_spelled_through_a_read_write_directory(hpc_home, tmp_path):
    d, _, _, _, _, _ = _setup(hpc_home, tmp_path)
    store = tmp_path / "store"
    (store / "mine").mkdir(parents=True)
    (tmp_path / "share_link").symlink_to(store)
    (tmp_path / "mine").symlink_to(store / "mine")
    ro = {"path": str(tmp_path / "share_link"), "mode": "ro"}
    rw = {"path": str(tmp_path / "mine"), "mode": "rw"}
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [ro, rw]}}})
    _write_script(store / "mine" / "run1" / "s.sh", partition="debug")
    run1 = str(tmp_path / "mine" / "run1")
    d.jobs.submit("p1", "hpc", run1, ["s.sh"], desc="a", wait_s=0)
    assert [r["workdir"] for r in d.db.all("SELECT workdir FROM jobs")] == [run1]
    # Dropping the read-only alias keeps the duplicate check working
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [rw]}}})
    with pytest.raises(JobError) as e:
        d.jobs.submit("p1", "hpc", run1, ["s.sh"], desc="b", wait_s=0)
    assert e.value.code == "duplicate"


def test_directory_resolving_to_filesystem_root_counts_as_unresolved(hpc_home, tmp_path,
                                                                      monkeypatch):
    assert remote_dirs.parse_resolved("HPCP_DIR 0 /\nHPCP_DIR 1 /x\n", 2) == [None, "/x"]
    monkeypatch.setattr(guard, "SHARED", ())
    d, _, _, _, _, _ = _setup(hpc_home, tmp_path)
    slash = tmp_path / "slash"
    slash.symlink_to("/")
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [
        {"path": str(slash), "mode": "rw"}]}}})
    d.permissions.wait_s = 0.05
    with pytest.raises(NeedsApproval):
        d.gateway.exec("p1", "hpc", "rm -rf %s/hpcport-test-missing" % slash)


def test_exec_resolves_directories_once_per_request(hpc_home, tmp_path):
    d, ex, _, _, scratch, _ = _setup(hpc_home, tmp_path)
    d.settings.update_project("p1", {"clusters": {"hpc": {"extra_roots": [
        {"path": str(scratch), "mode": "rw"},
        {"path": str(tmp_path / "not-created-yet"), "mode": "rw"}]}}})
    lookups = []
    real_run = ex.run

    def run(cmd, *a, **kw):
        if cmd.startswith("printf 'HOME "):
            lookups.append(cmd)
        return real_run(cmd, *a, **kw)

    ex.run = run
    d.gateway.exec("p1", "hpc", "true")
    assert len(lookups) == 1


def test_names_and_paths_reject_a_trailing_newline():
    from hpcport import jobs
    for rx, ok in ((remote_dirs.SAFE_PATH, "/scratch/data"), (config.NAME_RE, "proj"),
                   (jobs.BATCH_RE, "b001"), (jobs.PATTERN_RE, "run*.sh"), (jobs.NAME_RE, "a.sh")):
        assert rx.match(ok) and not rx.match(ok + "\n"), rx.pattern
