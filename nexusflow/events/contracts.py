"""Event contracts: versioned JSON Schemas generated from ``nexusflow.events.schema``, plus a compatibility check.

    python -m nexusflow.events.contracts build              # (re)write contracts/events/*.json
    python -m nexusflow.events.contracts check              # committed files match the generator (CI)
    python -m nexusflow.events.contracts compat --base REF  # changes since a git ref are compatible (CI)

The files in ``contracts/events`` are the schema registry: one file per published ``schema_version``. They
describe the *structure* producers must send. Semantic rules that depend on the clock or reference data
(timestamp window, USD-equivalent amount limit) stay in ``nexusflow.events.validation``. A record that
the contract rejects for a missing or mistyped field is also rejected by ``validate`` (tested). ``validate`` is
more lenient on representation in one place: v1 numeric strings are accepted as amounts.

Compatibility policy:
- a published version may only change in BACKWARD-compatible ways (readers using the new schema can read
  every record written under the old one): no new required fields, no removed enum values, no narrowed
  types or bounds, no removed properties;
- a published version is never deleted, and every version has a normalizer in ``validation``
  (``SUPPORTED_SCHEMA_VERSIONS``);
- breaking changes ship as a new version. Forward-compatibility findings are reported but not fatal.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

from nexusflow.events.schema import (
    CURRENCIES,
    DATA_MODES,
    MAX_QUANTITY,
    MAYBE_FREE_TYPES,
    SUPPORTED_SCHEMA_VERSIONS,
    TYPE_REQUIRED,
    V3_TYPES,
    ZERO_AMOUNT_TYPES,
    EventType,
    required_fields,
)

ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = ROOT / "contracts" / "events"
SUBJECT = "ecommerce-event"

_NON_EMPTY = {"type": "string", "minLength": 1}
_NULLABLE = {"type": ["string", "null"]}
_TIMESTAMP = {"type": "string", "format": "date-time", "minLength": 1}


def _properties(version: int) -> dict[str, Any]:
    props: dict[str, Any] = {
        "event_id": {"type": "string", "pattern": "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"},
        "event_type": {
            "type": "string",
            "enum": sorted(str(t) for t in EventType if version >= 3 or t not in V3_TYPES),
        },
        "event_timestamp": _TIMESTAMP,
        "ingestion_timestamp": {"type": ["string", "null"], "format": "date-time"},
        "customer_id": {"type": "string", "pattern": r"^C\d{6}$"},
        "product_id": {"type": ["string", "null"], "pattern": r"^P\d{5}$"},
        "session_id": _NON_EMPTY,
        "order_id": {"type": ["string", "null"]},
        "currency": {"type": ["string", "null"], "enum": [*CURRENCIES, None]},
        "quantity": {"type": ["integer", "null"], "minimum": 1, "maximum": MAX_QUANTITY[version]},
        "search_query": {"type": ["string", "null"]},
        "payment_method": {"type": ["string", "null"]},
        "failure_reason": {"type": ["string", "null"]},
        "country": _NON_EMPTY,
        "source": _NON_EMPTY,
        "schema_version": {"const": version},
        "data_mode": {"type": ["string", "null"], "enum": [*DATA_MODES, None]},
    }
    if version == 1:
        props["amount"] = {"type": ["number", "null"], "exclusiveMinimum": 0}
        props["device_type"] = _NON_EMPTY
        props["device_os"] = {"type": ["string", "null"]}
    elif version == 3:  # fields the source does not record may be absent or null
        props["amount"] = {"type": ["number", "null"], "minimum": 0}
        props["attributes"] = {"type": ["object", "null"]}
        props["customer_id"] = {"type": ["string", "null"], "pattern": r"^(C\d{6}|S[0-9a-f]{12})$"}
        props["currency"] = {"type": ["string", "null"], "pattern": "^[A-Z]{3}$"}
        props["product_id"] = {"type": ["string", "null"], "pattern": r"^[A-Za-z0-9][A-Za-z0-9 _.-]{0,19}$"}
        for name in ("session_id", "country", "device_type", "device_os"):
            props[name] = _NULLABLE
    else:  # v2: nested device, amount as a decimal string
        props["amount"] = {"type": ["string", "null"], "pattern": r"^\d+(\.\d+)?$"}
        props["device"] = {
            "type": "object",
            "properties": {"type": _NON_EMPTY, "os": {"type": ["string", "null"]}},
            "required": ["type"],
        }
    return dict(sorted(props.items()))


def _rename(fields: tuple[str, ...], version: int) -> list[str]:
    return [("device" if f == "device_type" and version == 2 else f) for f in fields]


def contract(version: int) -> dict[str, Any]:
    """The JSON Schema (draft 2020-12) for one schema version."""

    def rule(t: str, fields: tuple[str, ...]) -> dict[str, Any]:
        # required for this type means present *and* not null
        props: dict[str, Any] = {f: {"not": {"type": "null"}} for f in fields}
        if version >= 3 and "amount" in fields and t not in ZERO_AMOUNT_TYPES | MAYBE_FREE_TYPES:
            props["amount"]["exclusiveMinimum"] = 0
        return {
            "if": {"properties": {"event_type": {"const": str(t)}}, "required": ["event_type"]},
            "then": {"required": list(fields), "properties": props},
        }

    per_type = [
        rule(t, fields) for t, fields in sorted(TYPE_REQUIRED.items()) if fields and (version >= 3 or t not in V3_TYPES)
    ]
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": f"https://github.com/MAHAASWINJ/NexusFlow/contracts/events/{SUBJECT}.v{version}.json",
        "title": f"NexusFlow e-commerce event, schema version {version}",
        "type": "object",
        "properties": _properties(version),
        "required": _rename(required_fields(version), version),
        "additionalProperties": True,  # producers may add fields; readers ignore unknown ones
        "allOf": per_type,
        "x-compatibility": "BACKWARD",
    }


def path_for(version: int) -> Path:
    return CONTRACTS / f"{SUBJECT}.v{version}.json"


def render(version: int) -> str:
    return json.dumps(contract(version), indent=2) + "\n"


def load(version: int) -> dict[str, Any]:
    schema: dict[str, Any] = json.loads(path_for(version).read_text(encoding="utf-8"))
    return schema


def validator(version: int) -> Any:
    from jsonschema import Draft202012Validator

    return Draft202012Validator(load(version))


# --- compatibility --------------------------------------------------------------------------------------
def _types(prop: dict[str, Any]) -> set[str]:
    t = prop.get("type")
    if t is None:
        return {"any"}
    found = {t} if isinstance(t, str) else set(t)
    if "number" in found:
        found.add("integer")  # an integer is a number
    return found


def _required_by_type(schema: dict[str, Any]) -> dict[str, set[str]]:
    out: dict[str, set[str]] = {}
    for rule in schema.get("allOf", []):
        const = rule.get("if", {}).get("properties", {}).get("event_type", {}).get("const")
        if const:
            out[const] = set(rule.get("then", {}).get("required", []))
    return out


def compare(old: dict[str, Any], new: dict[str, Any]) -> tuple[list[str], list[str]]:
    """(backward-compatibility breaks, forward-compatibility notes) going from ``old`` to ``new``."""
    backward: list[str] = []
    forward: list[str] = []
    old_req, new_req = set(old.get("required", [])), set(new.get("required", []))
    backward += [f"field '{f}' became required" for f in sorted(new_req - old_req)]
    forward += [f"field '{f}' is no longer required" for f in sorted(old_req - new_req)]
    old_t, new_t = _required_by_type(old), _required_by_type(new)
    for et in sorted(set(old_t) | set(new_t)):
        added = new_t.get(et, set()) - old_t.get(et, set())
        removed = old_t.get(et, set()) - new_t.get(et, set())
        backward += [f"'{f}' became required for {et}" for f in sorted(added)]
        forward += [f"'{f}' is no longer required for {et}" for f in sorted(removed)]
    if old.get("additionalProperties", True) and not new.get("additionalProperties", True):
        backward.append("additionalProperties was closed")
    op, np_ = old.get("properties", {}), new.get("properties", {})
    for name in sorted(set(op) - set(np_)):
        backward.append(f"property '{name}' was removed")
    for name in sorted(set(np_) - set(op)):
        if not old.get("additionalProperties", True):
            forward.append(f"property '{name}' was added (old readers reject it)")
    for name in sorted(set(op) & set(np_)):
        a, b = op[name], np_[name]
        if _types(a) - _types(b) and "any" not in _types(b):
            backward.append(f"'{name}' no longer accepts type(s) {sorted(_types(a) - _types(b))}")
        if _types(b) - _types(a) and "any" not in _types(a):
            forward.append(f"'{name}' now also accepts type(s) {sorted(_types(b) - _types(a))}")
        if "enum" in b:
            lost = [v for v in a.get("enum", []) if v not in b["enum"]] if "enum" in a else ["(any value)"]
            backward += [f"'{name}' no longer accepts {v!r}" for v in lost]
        if "enum" in a:
            gained = [v for v in b.get("enum", []) if v not in a["enum"]] if "enum" in b else ["(any value)"]
            forward += [f"'{name}' now accepts {v!r}" for v in gained]
        if "const" in a and a.get("const") != b.get("const"):
            backward.append(f"'{name}' constant changed from {a['const']!r} to {b.get('const')!r}")
        for key, tighter in (("minimum", max), ("exclusiveMinimum", max), ("maximum", min), ("minLength", max)):
            if key in b and (key not in a or tighter(a[key], b[key]) != a[key]):
                backward.append(f"'{name}' {key} tightened to {b[key]!r}")
        if a.get("pattern") != b.get("pattern") and "pattern" in b:
            backward.append(f"'{name}' pattern changed to {b['pattern']!r} (review: may reject old records)")
    return backward, forward


def _git_show(ref: str, path: Path) -> dict[str, Any] | None:
    rel = path.relative_to(ROOT).as_posix()
    proc = subprocess.run(["git", "show", f"{ref}:{rel}"], cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
    return json.loads(proc.stdout) if proc.returncode == 0 else None


def _published_at(ref: str) -> list[int]:
    proc = subprocess.run(
        ["git", "ls-tree", "--name-only", f"{ref}", f"{CONTRACTS.relative_to(ROOT).as_posix()}/"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise SystemExit(f"cannot read git ref {ref!r}: {proc.stderr.strip()}")
    names = [Path(p).name for p in proc.stdout.split()]
    return sorted(int(n.rsplit(".v", 1)[1].split(".")[0]) for n in names if n.startswith(f"{SUBJECT}.v"))


def compat(base: str) -> int:
    failures = 0
    published = _published_at(base)
    for v in published:
        if v not in SUPPORTED_SCHEMA_VERSIONS or not path_for(v).exists():
            print(f"FAIL v{v}: published at {base} but deleted or no longer supported")
            failures += 1
            continue
        old = _git_show(base, path_for(v))
        assert old is not None
        backward, forward = compare(old, load(v))
        for msg in backward:
            print(f"FAIL v{v} (backward): {msg}")
        for msg in forward:
            print(f"note v{v} (forward): {msg}")
        failures += len(backward)
        if not backward:
            print(f"ok   v{v}: backward compatible with {base}")
    for v in SUPPORTED_SCHEMA_VERSIONS:
        if v not in published:
            print(f"new  v{v}: first publication (no compatibility constraint)")
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("build")
    sub.add_parser("check")
    c = sub.add_parser("compat")
    c.add_argument("--base", required=True, help="git ref holding the previously published contracts")
    args = p.parse_args(argv)
    if args.cmd == "build":
        CONTRACTS.mkdir(parents=True, exist_ok=True)
        for v in SUPPORTED_SCHEMA_VERSIONS:
            path_for(v).write_text(render(v), encoding="utf-8", newline="\n")
            print(f"wrote {path_for(v).relative_to(ROOT)}")
        return 0
    if args.cmd == "check":
        stale = [
            v
            for v in SUPPORTED_SCHEMA_VERSIONS
            if not path_for(v).exists() or path_for(v).read_text(encoding="utf-8") != render(v)
        ]
        for v in stale:
            print(
                f"contracts/events/{SUBJECT}.v{v}.json is out of date: run python -m nexusflow.events.contracts build"
            )
        return 1 if stale else 0
    return compat(args.base)


if __name__ == "__main__":
    sys.exit(main())
