"""Regenerate requirements/platform.lock.txt from the current environment, then check it for Linux.

`pip freeze` on Windows cannot know about packages that only exist on other platforms, so those are
added here with environment markers, and Windows-only packages get a marker too.

    python scripts/lock.py
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOCK = ROOT / "requirements" / "platform.lock.txt"
WINDOWS_ONLY = {"pywin32"}
# Required on Linux only (e.g. uvicorn[standard] -> uvloop, requested by feast); not installable on Windows.
NON_WINDOWS = ["uvloop==0.24.0"]


def main() -> int:
    frozen = subprocess.run(
        [sys.executable, "-m", "pip", "freeze", "--exclude-editable"], capture_output=True, text=True, check=True
    ).stdout.splitlines()
    lines = []
    for line in frozen:
        name = line.split("==")[0].strip().lower()
        if not line or line.startswith("-e") or name == "nexusflow":
            continue
        lines.append(f'{line}; sys_platform == "win32"' if name in WINDOWS_ONLY else line)
    lines += [f'{pin}; sys_platform != "win32"' for pin in NON_WINDOWS]
    LOCK.write_text("\n".join(sorted(lines, key=str.lower)) + "\n", encoding="utf-8")
    print(f"wrote {LOCK} ({len(lines)} pins)")
    return subprocess.call([sys.executable, str(ROOT / "scripts" / "check_lock.py")])


if __name__ == "__main__":
    raise SystemExit(main())
