"""Data lineage: Kafka topics -> lakehouse -> warehouse -> dbt models -> Feast -> models -> API.

    python -m nexusflow.lineage            # write docs/lineage.md (needs a dbt manifest: dbt parse)
    python -m nexusflow.lineage --check    # verify the graph is consistent and docs/lineage.md is current (CI)

The dbt part (every model and its ``ref``/``source`` dependencies) is read from dbt's manifest; Feast
sources are read from the feature definitions. The streaming, load and serving stages are declared in
``PIPELINE`` below, next to the modules that implement them. ``--check`` fails when a declared edge
points at a relation that does not exist (for example a dbt source no loader writes, or a Feast view on a
missing model), when the graph has a cycle, or when the committed document is stale.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

from nexusflow.events.schema import Topics

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "warehouse" / "dbt" / "target" / "manifest.json"
DOC = ROOT / "docs" / "lineage.md"

_STREAM = "streaming/jobs/stream_events.py"
_BATCH = "streaming/jobs/gold_batch.py"
_LOAD = "nexusflow/warehouse/load.py"
_MODELS = ("fraud-detector", "purchase-propensity", "edit-revert-risk", "card-fraud-detector")
_GOLD_STREAM = ("metrics_1min", "product_activity_5min", "customer_activity_5min")
_GOLD_BATCH = (
    "daily_revenue",
    "product_performance",
    "customer_activity",
    "conversion_funnel",
    "payment_analytics",
    "fraud_statistics",
    "customer_purchase_behaviour",
    "shopify_daily",
)

# (source, target, implemented by). Node ids: kafka:<topic>, lake:<layer>/<table>, pg:<schema>.<table>,
# source:<connector>, feast:<view>, model:<registered model>, api:<route>.
PIPELINE: list[tuple[str, str, str]] = [
    ("source:wikimedia", f"kafka:{Topics.EDITS}", "nexusflow/connectors/wikimedia.py"),
    ("source:wikimedia", f"kafka:{Topics.LABELS}", "nexusflow/connectors/wikimedia.py"),  # reverts
    *[
        ("source:shopify", f"kafka:{t}", "nexusflow/connectors/shopify/")
        for t in (Topics.ACTIVITY, Topics.TRANSACTIONS)
    ],
    ("source:shopify", f"kafka:{Topics.SHOPIFY_RAW}", "nexusflow/connectors/shopify/"),
    *[
        ("source:webhooks", f"kafka:{t}", "nexusflow/connectors/webhooks.py")
        for t in (Topics.ACTIVITY, Topics.TRANSACTIONS)
    ],
    *[("source:files", f"kafka:{t}", "nexusflow/connectors/files.py") for t in (Topics.ACTIVITY, Topics.TRANSACTIONS)],
    *[
        ("source:replay", f"kafka:{t}", "nexusflow/events/sources.py")
        for t in (Topics.ACTIVITY, Topics.TRANSACTIONS, Topics.LABELS)
    ],
    (f"kafka:{Topics.SHOPIFY_RAW}", "lake:bronze/events", _STREAM),
    *[(f"kafka:{t}", "lake:bronze/events", _STREAM) for t in (*Topics.INGEST, Topics.LABELS)],
    *[(f"kafka:{t}", "lake:silver/events", _STREAM) for t in Topics.INGEST],
    *[(f"kafka:{t}", "lake:quarantine/events", _STREAM) for t in Topics.INGEST],
    ("lake:quarantine/events", f"kafka:{Topics.DLQ}", _STREAM),
    *[("lake:silver/events", f"lake:gold/{g}", _STREAM) for g in _GOLD_STREAM],
    *[("lake:silver/events", f"lake:gold/{g}", _BATCH) for g in _GOLD_BATCH],
    ("lake:bronze/events", "lake:gold/fraud_statistics", _BATCH),  # labels
    ("lake:silver/events", "pg:raw.events", _LOAD),
    ("lake:bronze/events", "pg:raw.fraud_labels", _LOAD),
    ("lake:bronze/events", "pg:raw.outcomes", _LOAD),
    ("lake:quarantine/events", "pg:raw.quarantine", _LOAD),
    *[(f"lake:{t}/events", "pg:raw.load_manifest", _LOAD) for t in ("silver", "bronze", "quarantine")],
    ("pg:features.feat_transactions", "model:fraud-detector", "nexusflow/ml/train_fraud.py"),
    ("feast:customer_profile", "model:fraud-detector", "nexusflow/ml/train_fraud.py"),
    ("pg:features.feat_customer_daily", "model:purchase-propensity", "nexusflow/ml/train_purchase.py"),
    ("feast:customer_activity", "model:purchase-propensity", "nexusflow/ml/train_purchase.py"),
    ("pg:features.feat_edits", "model:edit-revert-risk", "nexusflow/ml/train_edits.py"),
    *[
        (f"feast:{v}", n, via)
        for v in ("edit_user_activity", "edit_page_activity")
        for n, via in (
            ("model:edit-revert-risk", "nexusflow/ml/train_edits.py"),
            ("api:/api/v1/predict/edit", "nexusflow/api/scoring.py"),  # online store
        )
    ],
    ("pg:features.feat_card_transactions", "model:card-fraud-detector", "nexusflow/ml/train_cards.py"),
    ("model:edit-revert-risk", "api:/api/v1/predict/edit", "nexusflow/api/scoring.py"),
    ("model:card-fraud-detector", "api:/api/v1/predict/card", "nexusflow/api/scoring.py"),
    ("api:/api/v1/predict/edit", "pg:monitoring.predictions", "nexusflow/monitoring/drift.py"),
    ("api:/api/v1/predict/card", "pg:monitoring.predictions", "nexusflow/monitoring/drift.py"),
    ("model:fraud-detector", "api:/api/v1/predict/fraud", "nexusflow/api/scoring.py"),
    ("feast:customer_profile", "api:/api/v1/predict/fraud", "nexusflow/api/scoring.py"),  # online store
    ("model:purchase-propensity", "api:/api/v1/predict/purchase", "nexusflow/api/scoring.py"),
    ("feast:customer_activity", "api:/api/v1/predict/purchase", "nexusflow/api/scoring.py"),
    ("pg:features.feat_customer_daily", "api:/api/v1/predict/purchase", "nexusflow/api/scoring.py"),  # batch
    ("api:/api/v1/predict/fraud", "pg:monitoring.predictions", "nexusflow/monitoring/drift.py"),
    ("api:/api/v1/predict/purchase", "pg:monitoring.predictions", "nexusflow/monitoring/drift.py"),
    ("pg:monitoring.predictions", "pg:monitoring.drift_reports", "nexusflow/monitoring/drift.py"),
    *[(f"model:{m}", "pg:monitoring.drift_reports", "nexusflow/monitoring/drift.py") for m in _MODELS],  # reference
    ("pg:raw.events", "pg:monitoring.dq_results", "nexusflow/quality.py"),
    ("pg:raw.quarantine", "pg:monitoring.dq_results", "nexusflow/quality.py"),
]
# Read-only API endpoints are found by scanning the route modules for the relations each handler queries.
ROUTE_MODULES = ("analytics", "ml", "monitoring", "shopify")
DATA_TABLES = {"monitoring": {"predictions", "dq_results", "drift_reports"}}  # operational tables are left out
_ROUTE = re.compile(r'@router\.(?:get|post|put|delete)\("([^"]*)"')
_PG_REF = re.compile(r"\b(marts|features|raw|monitoring)\.([a-z_][a-z0-9_]*)\b")
_LAKE_REF = re.compile(r'read_table\("(\w+)", "(\w+)"\)')

_LAYER_ORDER = ("source", "kafka", "lake", "pg", "feast", "model", "api")
_LAYER_TITLE = {
    "source": "Sources",
    "kafka": "Kafka topics",
    "lake": "Lakehouse (Parquet)",
    "pg": "PostgreSQL (raw, dbt models)",
    "feast": "Feast feature views",
    "model": "MLflow models",
    "api": "API",
}


@dataclass
class Graph:
    nodes: dict[str, str] = field(default_factory=dict)  # id -> description
    edges: list[tuple[str, str, str]] = field(default_factory=list)

    def add(self, src: str, dst: str, via: str) -> None:
        self.edges.append((src, dst, via))

    def upstream(self, node: str) -> set[str]:
        parents = defaultdict(set)
        for s, d, _ in self.edges:
            parents[d].add(s)
        seen: set[str] = set()
        stack = [node]
        while stack:
            for p in parents[stack.pop()]:
                if p not in seen:
                    seen.add(p)
                    stack.append(p)
        return seen

    def cycle(self) -> list[str] | None:
        children = defaultdict(list)
        for s, d, _ in self.edges:
            children[s].append(d)
        state: dict[str, int] = {}

        def visit(n: str, path: list[str]) -> list[str] | None:
            state[n] = 1
            for c in children[n]:
                if state.get(c) == 1:
                    return [*path, n, c]
                if c not in state and (found := visit(c, [*path, n])):
                    return found
            state[n] = 2
            return None

        for n in list(children):
            if n not in state and (found := visit(n, [])):
                return found
        return None


def _relation(node: dict) -> str:
    return f"pg:{node['schema']}.{node.get('alias') or node.get('identifier') or node['name']}"


def feast_sources() -> dict[str, str]:
    """Feast view name -> the PostgreSQL relation its source query reads (parsed, so Feast need not be installed)."""
    text = (ROOT / "nexusflow" / "features" / "definitions.py").read_text(encoding="utf-8")
    views = re.findall(r'FeatureView\(\s*name="(\w+)".*?query="[^"]*?\bFROM\s+([\w.]+)', text, re.DOTALL)
    edit_views = re.findall(r'_edit_view\(\s*"(\w+)", \w+, "(\w+)"', text)
    return {name: f"pg:{relation}" for name, relation in [*views, *((n, f"features.{t}") for n, t in edit_views)]}


def api_edges() -> list[tuple[str, str, str]]:
    edges = []
    for module in ROUTE_MODULES:
        path = ROOT / "nexusflow" / "api" / "routes" / f"{module}.py"
        text = path.read_text(encoding="utf-8")
        prefix = re.search(r'APIRouter\(prefix="([^"]*)"', text)
        chunks = _ROUTE.split(text)[1:]  # [path, body, path, body, ...]
        for route, body in zip(chunks[::2], chunks[1::2], strict=True):
            node = f"api:{prefix.group(1) if prefix else ''}{route}"
            refs = {f"pg:{a}.{b}" for a, b in _PG_REF.findall(body) if b in DATA_TABLES.get(a, {b})}
            refs |= {f"lake:{a}/{b}" for a, b in _LAKE_REF.findall(body)}
            edges += [(r, node, f"nexusflow/api/routes/{module}.py") for r in sorted(refs)]
    return edges


def build(manifest_path: Path = MANIFEST) -> Graph:
    if not manifest_path.exists():
        raise SystemExit(f"{manifest_path} not found: run `python -m nexusflow.warehouse.dbt parse` first")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    g = Graph()
    ids: dict[str, str] = {}
    for uid, src in manifest["sources"].items():
        ids[uid] = _relation(src)
        g.nodes[ids[uid]] = "dbt source"
    for uid, node in manifest["nodes"].items():
        if node["resource_type"] in ("model", "seed", "snapshot"):
            ids[uid] = _relation(node)
            g.nodes[ids[uid]] = f"dbt {node['resource_type']} ({node.get('config', {}).get('materialized', '')})"
    for uid, node in manifest["nodes"].items():
        if uid in ids:
            for dep in node["depends_on"]["nodes"]:
                if dep in ids:
                    path = node["original_file_path"].replace("\\", "/")  # dbt on Windows uses backslashes
                    g.add(ids[dep], ids[uid], f"warehouse/dbt/{path}")
    for view, relation in feast_sources().items():
        g.add(relation, f"feast:{view}", "nexusflow/features/definitions.py")
    for s, d, via in [*PIPELINE, *api_edges()]:
        g.add(s, d, via)
    for s, d, _ in g.edges:
        for n in (s, d):
            g.nodes.setdefault(n, n.split(":", 1)[0])
    return g


def problems(g: Graph) -> list[str]:
    out = []
    produced = {d for _, d, _ in g.edges}
    consumed = {s for s, _, _ in g.edges}
    dbt_relations = {n for n, desc in g.nodes.items() if desc.startswith("dbt ")}
    for n in sorted(g.nodes):
        kind = n.split(":", 1)[0]
        if n.startswith("pg:") and n not in produced and n not in dbt_relations and g.nodes[n] != "dbt source":
            out.append(f"{n} is read but neither dbt nor a pipeline stage produces it")
        if g.nodes[n] == "dbt source" and n not in produced:
            out.append(f"dbt source {n} is not written by any pipeline stage")
        if kind == "kafka" and n not in produced and n not in consumed:
            out.append(f"{n} is isolated")
    for s, d, _ in g.edges:
        if s.startswith("feast:") and s not in produced:
            out.append(f"{s} has no source relation")
        if d.startswith("feast:") and s not in dbt_relations:
            out.append(f"Feast view {d} reads {s}, which is not a dbt model")
    if cyc := g.cycle():
        out.append("cycle: " + " -> ".join(cyc))
    return out


def _mid(n: str) -> str:
    return re.sub(r"\W", "_", n)


def render(g: Graph) -> str:
    by_layer: dict[str, list[str]] = defaultdict(list)
    for n in sorted(g.nodes):
        by_layer[n.split(":", 1)[0]].append(n)
    lines = ["flowchart LR"]
    for layer in _LAYER_ORDER:
        lines.append(f'  subgraph {layer}["{_LAYER_TITLE[layer]}"]')
        lines += [f'    {_mid(n)}["{n.split(":", 1)[1]}"]' for n in by_layer[layer]]
        lines.append("  end")
    lines += [f"  {_mid(s)} --> {_mid(d)}" for s, d in sorted({(s, d) for s, d, _ in g.edges})]
    table = ["| From | To | Implemented by |", "|---|---|---|"]
    table += [f"| `{s}` | `{d}` | `{via}` |" for s, d, via in sorted(set(g.edges))]
    models = sorted(n for n in g.nodes if n.startswith("model:"))
    upstream = [
        f"- `{m}` depends on {len(g.upstream(m))} upstream nodes, starting from "
        + ", ".join(f"`{u}`" for u in sorted(u for u in g.upstream(m) if u.startswith("kafka:")))
        for m in models
    ]
    return "\n".join(
        [
            "# Data lineage",
            "",
            "Generated by `python -m nexusflow.lineage` from the dbt manifest, the Feast definitions and the pipeline",
            "stages declared in `nexusflow/lineage.py`; CI regenerates it and fails if this file is stale or the",
            f"graph is inconsistent. {len(g.nodes)} nodes, {len(set(g.edges))} edges.",
            "",
            "```mermaid",
            *lines,
            "```",
            "",
            "## Model provenance",
            "",
            *upstream,
            "",
            "## Edges",
            "",
            *table,
            "",
        ]
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--check", action="store_true")
    args = p.parse_args(argv)
    g = build()
    issues = problems(g)
    for i in issues:
        print(f"lineage: {i}")
    text = render(g)
    if args.check:
        stale = not DOC.exists() or DOC.read_text(encoding="utf-8") != text
        if stale:
            print("docs/lineage.md is out of date: run python -m nexusflow.lineage")
        return 1 if issues or stale else 0
    DOC.write_text(text, encoding="utf-8", newline="\n")
    print(f"wrote {DOC.relative_to(ROOT)} ({len(g.nodes)} nodes, {len(set(g.edges))} edges)")
    return 1 if issues else 0


if __name__ == "__main__":
    sys.exit(main())
