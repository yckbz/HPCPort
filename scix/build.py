"""Build a SciX bundle using wheels for its managed CPython runtime."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import zipfile


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "scix"


def run(*argv: str, **kwargs):
    return subprocess.run(argv, check=True, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python", required=True, help="SciX managed Python, or the same Python ABI")
    parser.add_argument("--output", type=Path, default=ROOT / "dist" / "hpcport-scix.zip")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temporary:
        bundle = Path(temporary) / "hpcport-scix"
        bundle.mkdir()
        for name in ("package.json", "cordis.patch.yml", "host.js", "engine.js", "notifications.js",
                     "client.js", "README.md"):
            shutil.copyfile(SOURCE / name, bundle / name)
        shutil.copyfile(ROOT / "LICENSE", bundle / "LICENSE")
        python = bundle / "python"
        run(
            "uv", "pip", "install", "--only-binary", ":all:", "--no-compile", "--target", str(python),
            "--python", args.python, "-r", str(SOURCE / "requirements.lock"),
        )
        shutil.copytree(ROOT / "src" / "hpcport", python / "hpcport", ignore=shutil.ignore_patterns("__pycache__"))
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
            result = run(args.python, "-B", "-c", generate, capture_output=True, text=True,
                         env={**os.environ, "HPCPORT_HOME": home, "PYTHONPATH": str(python)})
        generated = result.stdout
        definitions = json.loads(generated.removeprefix("export const toolDefinitions = ").strip().rstrip(";"))
        if len(definitions) != 10 or not all("inputSchema" in tool for tool in definitions):
            raise RuntimeError("Failed to generate all ten MCP tool schemas")
        (bundle / "tools.generated.js").write_text(generated, encoding="utf-8")
        files = sorted(path for path in bundle.rglob("*") if path.is_file())
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(args.output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for path in files:
                archive.write(path, path.relative_to(bundle))
        print(args.output)


if __name__ == "__main__":
    main()
