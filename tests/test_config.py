"""Tests for config.py (global settings, slurm/none presets, multi-project configs)."""

from __future__ import annotations

import pytest

from hpcport import config, versions


def test_global_config_roundtrip(hpc_home):
    cfg = config.load_global_config()
    assert cfg.port == 8765
    assert cfg.auto_open_dashboard is True
    assert cfg.web_only_approval is False

    updated = config.GlobalConfig(port=9001, auto_open_dashboard=False,
                                  web_only_approval=True, language="zh")
    config.save_global_config(updated)
    assert config.load_global_config() == updated


def test_preset_slurm_and_bare_ssh(hpc_home):
    p_slurm = config.parse_preset(
        "gpu01",
        {"connect": "ssh", "host": "gpu-login", "scheduler": "slurm",
         "partitions": ["a100", "debug"], "max_jobs": 8, "cores_per_node": 64,
         "gpus_per_node": 8, "projects_root": "/work/user"},
        "gpu01.yaml",
    )
    assert p_slurm.scheduler == "slurm"
    assert p_slurm.partitions == ("a100", "debug")
    assert p_slurm.cores_per_node == 64
    assert p_slurm.gpus_per_node == 8
    assert config.preset_to_dict(p_slurm)["gpus_per_node"] == 8

    # gpus_per_node=0 is valid for CPU-only nodes; negative values must fail
    p_cpu = config.parse_preset(
        "cpu01",
        {"connect": "local", "scheduler": "slurm", "cores_per_node": 32, "gpus_per_node": 0},
        "cpu01.yaml",
    )
    assert p_cpu.gpus_per_node == 0
    assert config.preset_to_dict(p_cpu)["gpus_per_node"] == 0
    with pytest.raises(config.ConfigError):
        config.parse_preset("neg", {"connect": "local", "gpus_per_node": -1}, "neg.yaml")

    p_bare = config.parse_preset(
        "box1",
        {"connect": "ssh", "host": "lab-gpu", "scheduler": "none",
         "exec_timeout_s": 86400, "projects_root": "/data/exp"},
        "box1.yaml",
    )
    assert p_bare.scheduler == "none"
    assert p_bare.exec_timeout_s == 86400

    with pytest.raises(config.ConfigError):
        config.parse_preset("bad", {"connect": "ssh", "scheduler": "pbs"}, "bad.yaml")


def test_project_parsing_and_cwd_resolution(hpc_home, tmp_path):
    pf = config.preset_file("c1")
    with pf.lock():
        text = versions.dump({"connect": "local", "scheduler": "slurm",
                              "max_jobs": 10, "projects_root": str(tmp_path / "remote")})
        pf.write(text)
        pf.add(text)

    ws_outer = tmp_path / "ws"
    ws_inner = ws_outer / "subproj"
    ws_inner.mkdir(parents=True)

    p1 = config.parse_project(
        "outer",
        {"project": "outer", "local_dir": str(ws_outer),
         "clusters": {"c1": {"root": str(tmp_path / "remote" / "outer"), "max_jobs": 4}}},
        "outer.yaml",
    )
    p2 = config.parse_project(
        "inner",
        {"project": "inner", "local_dir": str(ws_inner),
         "clusters": {"c1": {"root": str(tmp_path / "remote" / "inner")}}},
        "inner.yaml",
    )
    assert p1.clusters["c1"].max_jobs == 4
    assert p2.clusters["c1"].max_jobs == 10

    deep = ws_inner / "src" / "exp"
    deep.mkdir(parents=True)
    projs = {"outer": p1, "inner": p2}
    assert config.resolve_project_by_cwd(deep, projs) == "inner"
    assert config.resolve_project_by_cwd(ws_outer, projs) == "outer"
    assert config.resolve_project_by_cwd(tmp_path, projs) is None


def test_wake_default_wait_allows_up_to_wait_for_max():
    ok = config.parse_project("p", {"wake": {"default_wait_s": 1500}}, "p.yaml")
    assert ok.wake.default_wait_s == config.WAIT_FOR_MAX_S == 1500.0
    for bad in (1501, -1):
        with pytest.raises(config.ConfigError, match="between 0 and 1500"):
            config.parse_project("p", {"wake": {"default_wait_s": bad}}, "p.yaml")
