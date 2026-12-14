"""Build a SciX bundle (.zip or npm-compatible .tgz) using wheels for its managed CPython runtime."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import zipfile


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "scix"
FORMATS = ("zip", "tgz")
NATIVE_SUFFIXES = (".so", ".dylib", ".dll", ".pyd", ".node")


def run(*argv: str, **kwargs):
    return subprocess.run(argv, check=True, **kwargs)


def _format_from_path(path: Path) -> str | None:
    name = path.name.lower()
    if name.endswith(".zip"):
        return "zip"
    if name.endswith((".tgz", ".tar.gz")):
        return "tgz"
    return None


def resolve_output(output: Path | None, fmt: str | None) -> tuple[Path, str]:
    """Resolve output path and archive format (`zip` or `tgz`), rejecting mismatches."""
    if fmt is not None and fmt not in FORMATS:
        raise ValueError(f"Unsupported archive format: {fmt}")
    if output is None:
        resolved_fmt = fmt or "zip"
        return ROOT / "dist" / f"hpcport-scix.{resolved_fmt}", resolved_fmt
    if output.is_dir():
        raise ValueError(f"--output must be a file path, not a directory: {output}")
    inferred = _format_from_path(output)
    if fmt is not None:
        if inferred is not None and inferred != fmt:
            raise ValueError(f"--output {output} does not match --format {fmt}")
        return output, fmt
    if inferred is None:
        raise ValueError(f"Cannot infer archive format from {output}; use .zip, .tgz, .tar.gz, or pass --format")
    return output, inferred


def _normalize_tarinfo(info: tarfile.TarInfo) -> tarfile.TarInfo:
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    return info


BUILD_FILE = "build.json"


def bundle_id(bundle: Path) -> str:
    """Identify a bundle by its files' paths and contents, excluding the identity file itself."""
    digest = hashlib.sha256()
    for path in sorted(p for p in bundle.rglob("*") if p.is_file()):
        rel = path.relative_to(bundle).as_posix()
        if rel == BUILD_FILE:
            continue
        digest.update(rel.encode("utf-8") + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()[:32]


def write_build_id(bundle: Path) -> str:
    """Record the bundle identity. The plugin replaces a running service started from another bundle."""
    build = bundle_id(bundle)
    (bundle / BUILD_FILE).write_text(json.dumps({"build": build}) + "\n", encoding="utf-8")
    return build


def find_native_binaries(bundle: Path) -> list[str]:
    """Return relative paths of native shared libraries inside `bundle`."""
    return sorted(
        path.relative_to(bundle).as_posix()
        for path in bundle.rglob("*")
        if path.is_file() and path.name.lower().endswith(NATIVE_SUFFIXES)
    )


def write_archive(bundle: Path, output: Path, fmt: str) -> None:
    """Write `bundle` atomically as a `.zip` or an npm-compatible `package/` `.tgz`."""
    if fmt not in FORMATS:
        raise ValueError(f"Unsupported archive format: {fmt}")
    files = sorted(path for path in bundle.rglob("*") if path.is_file())
    output.parent.mkdir(parents=True, exist_ok=True)
    fd, raw_tmp = tempfile.mkstemp(prefix=f".{output.name}.", suffix=".tmp", dir=output.parent)
    os.close(fd)
    tmp = Path(raw_tmp)
    try:
        if fmt == "zip":
            with zipfile.ZipFile(tmp, "w", compression=zipfile.ZIP_DEFLATED) as archive:
                for path in files:
                    archive.write(path, path.relative_to(bundle).as_posix())
        else:
            with (
                tmp.open("wb") as raw,
                gzip.GzipFile(filename="", mode="wb", fileobj=raw) as gz,
                tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT, dereference=True) as archive,
            ):
                for path in files:
                    rel = path.relative_to(bundle).as_posix()
                    archive.add(path, arcname=f"package/{rel}", recursive=False, filter=_normalize_tarinfo)
        os.chmod(tmp, 0o644)
        os.replace(tmp, output)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python", required=True, help="SciX managed Python, or the same Python ABI")
    parser.add_argument("--format", choices=FORMATS, default=None,
                        help="Archive format (zip or npm-compatible tgz; inferred from --output when omitted)")
    parser.add_argument("--output", type=Path, default=None,
                        help="Output archive path (defaults to dist/hpcport-scix.<format>)")
    args = parser.parse_args()
    try:
        output, fmt = resolve_output(args.output, args.format)
    except ValueError as err:
        parser.error(str(err))
    with tempfile.TemporaryDirectory() as temporary:
        bundle = Path(temporary) / "hpcport-scix"
        bundle.mkdir()
        for name in ("package.json", "cordis.patch.yml", "host.js", "engine.js", "notifications.js",
                     "client.js", "README.md"):
            shutil.copyfile(SOURCE / name, bundle / name)
        shutil.copyfile(ROOT / "LICENSE", bundle / "LICENSE")
        python = bundle / "python"
        # Coral rejects native binaries (.so/.dylib/.node) in uploaded npm .tgz packages.
        # Keep .zip self-contained with preinstalled wheels; ship .tgz as pure source +
        # requirements.lock so Engine installs the hash-verified wheels on first use.
        bundle_deps = fmt == "zip"
        deps = python if bundle_deps else Path(temporary) / "deps"
        run(
            "uv", "pip", "install", "--only-binary", ":all:", "--no-compile", "--target", str(deps),
            "--python", args.python, "-r", str(SOURCE / "requirements.lock"),
        )
        shutil.copytree(ROOT / "src" / "hpcport", python / "hpcport",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".DS_Store"))
        if not bundle_deps:
            shutil.copyfile(SOURCE / "requirements.lock", bundle / "requirements.lock")
        # Derive the native tool schemas from the same definitions exposed to other MCP clients,
        # with the SciX wording and parameters from prompts.py.
        with tempfile.TemporaryDirectory() as home:
            generate = """
import asyncio
from hpcport.daemon import Daemon
from hpcport.scix import tool_definition
from hpcport.server import build_mcp
import json
tools = asyncio.run(build_mcp(Daemon()).list_tools())
print('export const toolDefinitions = ' + json.dumps([
    tool_definition(tool.model_dump(by_alias=True, include={'name','description','input_schema'}))
    for tool in tools
], indent=2) + ';')
"""
            python_path = str(python) if bundle_deps else os.pathsep.join((str(python), str(deps)))
            result = run(args.python, "-B", "-c", generate, capture_output=True, text=True,
                         env={**os.environ, "HPCPORT_HOME": home, "PYTHONPATH": python_path})
        generated = result.stdout
        definitions = json.loads(generated.removeprefix("export const toolDefinitions = ").strip().rstrip(";"))
        if len(definitions) != 10 or not all("inputSchema" in tool for tool in definitions):
            raise RuntimeError("Failed to generate all ten MCP tool schemas")
        (bundle / "tools.generated.js").write_text(generated, encoding="utf-8")
        if not bundle_deps:
            native = find_native_binaries(bundle)
            if native:
                raise RuntimeError(f"Pure-source {fmt} bundle must not contain native binaries: {', '.join(native)}")
        write_build_id(bundle)
        write_archive(bundle, output, fmt)
        print(output)


if __name__ == "__main__":
    main()
