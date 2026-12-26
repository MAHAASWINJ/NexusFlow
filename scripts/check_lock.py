"""Check that requirements/platform.lock.txt is consistent for another platform (default: Linux).

The lock is generated on Windows with `pip freeze`, and pip only honours the requirement markers of the
machine it runs on, so a Windows-only resolution can produce pins that conflict on Linux (for example
MLflow needs gunicorn<27 only off Windows). This walks every pinned package's declared requirements,
including requested extras, evaluates their markers for the target platform and checks each one is met
by another pin. Uses the metadata of the packages installed in the current environment (same versions).

    python scripts/check_lock.py            # Linux
    python scripts/check_lock.py --win      # Windows
"""

from __future__ import annotations

import importlib.metadata as md
import sys
from pathlib import Path

from packaging.markers import default_environment
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

LOCK = Path(__file__).resolve().parent.parent / "requirements" / "platform.lock.txt"
LINUX = {"sys_platform": "linux", "platform_system": "Linux", "os_name": "posix", "platform_machine": "x86_64"}
WINDOWS = {"sys_platform": "win32", "platform_system": "Windows", "os_name": "nt", "platform_machine": "AMD64"}


def main() -> int:
    base: dict[str, str] = {k: str(v) for k, v in default_environment().items()}
    target = {**base, **(WINDOWS if "--win" in sys.argv else LINUX)}
    here = base  # the machine running the check: only its packages are installed and inspectable
    pins: dict[str, str] = {}
    foreign: set[str] = set()
    for line in LOCK.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        req = Requirement(line)
        if req.marker and not req.marker.evaluate(target):
            continue
        name = str(canonicalize_name(req.name))
        pins[name] = str(req.specifier).removeprefix("==")
        if req.marker and not req.marker.evaluate(here):
            foreign.add(name)  # not installable on this machine (e.g. uvloop on Windows): no metadata to inspect
    problems: list[str] = []
    todo: list[tuple[str, frozenset[str]]] = [(name, frozenset()) for name in pins]  # (package, extras)
    seen: set[tuple[str, frozenset[str]]] = set()
    while todo:
        name, extras = todo.pop()
        if (name, extras) in seen:
            continue
        seen.add((name, extras))
        try:
            dist = md.distribution(name)
        except md.PackageNotFoundError:
            if name not in foreign:
                problems.append(f"{name}: pinned but not installed here, cannot read its metadata")
            continue  # platform-specific pins (e.g. uvloop) cannot be inspected from this machine
        for raw in dist.requires or []:
            req = Requirement(raw)
            envs = [{**target, "extra": e} for e in extras] or [{**target, "extra": ""}]
            if req.marker and not any(req.marker.evaluate(env) for env in envs):
                continue
            dep = str(canonicalize_name(req.name))
            if dep not in pins:
                problems.append(f"{name} requires {raw!r} but {dep} is not pinned")
            elif not req.specifier.contains(pins[dep], prereleases=True):
                problems.append(f"{name} requires {req.name}{req.specifier} but the lock pins {pins[dep]}")
            elif req.extras:
                todo.append((dep, frozenset(req.extras)))
    platform = "Windows" if "--win" in sys.argv else "Linux"
    if problems:
        print(f"lock is NOT consistent for {platform}:")
        print("\n".join(f"  - {p}" for p in sorted(set(problems))))
        return 1
    print(f"lock is consistent for {platform}: {len(pins)} pins, every requirement satisfied")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
