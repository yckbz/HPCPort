"""Remote directories a project may use on an attached compute server.

Each attachment has a primary remote root plus optional extra directories,
each read-write ("rw") or read-only ("ro"). Access to a remote path is the
union over every directory containing it: inside any read-write directory
means writable, inside only read-only ones means readable.

Paths are checked both as configured and as resolved on the server with
`pwd -P`, since login and compute nodes may expose different symlinks.
A directory that resolves to `/` counts as unresolved and contains nothing.
"""

from __future__ import annotations

import re
import shlex
from typing import Iterable

RW, RO = "rw", "ro"
MODES = (RW, RO)
# Characters remote paths may use in transfers and uploads (no shell or rsync quoting needed)
SAFE_PATH = re.compile(r"^[A-Za-z0-9._/@%+=,-]+\Z")


def inside(base: str, path: str) -> bool:
    base = base.rstrip("/")
    if not base:
        return False
    return path == base or path.startswith(base + "/")


def access(dirs: Iterable[tuple[str | None, str]], path: str) -> str | None:
    """Return RW, RO or None for `path` given (directory, mode) pairs."""
    found = None
    for base, mode in dirs:
        if base and inside(base, path):
            if mode == RW:
                return RW
            found = RO
    return found


def resolve_lines(paths: list[str]) -> str:
    """Shell lines printing `HPCP_DIR <index> <resolved path>` for each existing directory."""
    return "".join(
        "__hpcp_r=$(cd -- %s 2> /dev/null && pwd -P) && printf 'HPCP_DIR %d %%s\\n' \"$__hpcp_r\"\n"
        % (shlex.quote(p), i)
        for i, p in enumerate(paths)
    )


def parse_resolved(out: str, n: int) -> list[str | None]:
    """Parse `resolve_lines` output into one resolved path (or None) per directory;
    `/` (a link to the filesystem root) is treated as unresolved."""
    real: list[str | None] = [None] * n
    for line in out.splitlines():
        key, _, rest = line.partition(" ")
        if key != "HPCP_DIR":
            continue
        idx, _, path = rest.partition(" ")
        if idx.isdigit() and int(idx) < n and path.startswith("/") and path != "/":
            real[int(idx)] = path
    return real


def real_path(dirs: Iterable[tuple[str, str | None]], path: str) -> str | None:
    """Inverse of `shown_path`: the resolved location of a configured spelling,
    or None when no resolved directory is spelled as its prefix.

    The deepest such directory wins: a shown path is a directory's spelling plus
    a part free of symlinks, so a deeper prefix resolves to the same place, while
    a shallower one may skip a symlink (an alias configured inside another
    directory) and point elsewhere."""
    hits = [(base.rstrip("/"), real) for base, real in dirs if real and inside(base, path)]
    if not hits:
        return None
    base, real = max(hits, key=lambda h: len(h[0]))
    return real if path == base else real.rstrip("/") + path[len(base):]


def shown_path(dirs: Iterable[tuple[str, str | None]], path: str) -> str:
    """Map a resolved path back to the configured spelling of the first directory
    (in configuration order, remote root first) that contains it.

    First rather than closest: adding a directory later never changes how an
    existing path is spelled, which job records and duplicate checks rely on."""
    for base, real in dirs:
        if real and inside(real, path):
            return base if path == real else base.rstrip("/") + "/" + path[len(real.rstrip("/")) + 1:]
    return path
