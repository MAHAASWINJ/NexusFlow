"""Create .env from .env.example, replacing every CHANGE_ME value with a random secret.

Refuses to overwrite an existing .env so generated credentials are never lost silently. ``--add-missing`` appends
only the generated credentials that a newer version needs and an older .env does not have yet.
"""

from __future__ import annotations

import secrets
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    target = ROOT / ".env"
    example = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    if target.exists() and "--add-missing" in sys.argv:
        text = target.read_text(encoding="utf-8")
        present = {line.partition("=")[0].strip() for line in text.splitlines()}
        wanted = [line.partition("=")[0] for line in example if line.partition("=")[2].strip() == "CHANGE_ME"]
        missing = [key for key in wanted if key not in present]
        if missing:
            with target.open("a", encoding="utf-8") as f:
                f.write("" if text.endswith("\n") else "\n")
                f.writelines(f"{key}={secrets.token_urlsafe(24)}\n" for key in missing)
        print(f"added to .env: {', '.join(missing) or 'nothing, it is complete'}")
        return 0
    if target.exists() and "--force" not in sys.argv:
        print(
            f"{target} already exists; pass --force to regenerate "
            "(an existing PostgreSQL cluster keeps the old password)."
        )
        return 1
    lines = []
    for line in example:
        key, sep, value = line.partition("=")
        if sep and value.strip() == "CHANGE_ME":
            line = f"{key}={secrets.token_urlsafe(24)}"
        lines.append(line)
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote {target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
