from __future__ import annotations

import json

from nexusflow import lineage


def manifest(
    tmp_path,
    models: dict[str, list[str]],
    sources=("events", "fraud_labels", "outcomes", "quarantine", "load_manifest"),
):
    """A minimal dbt manifest: ``models`` maps schema.name -> upstream unique ids."""
    src = {
        f"source.nexusflow.raw.{s}": {"schema": "raw", "identifier": s, "name": s, "resource_type": "source"}
        for s in sources
    }
    nodes = {
        f"model.nexusflow.{name.split('.')[1]}": {
            "resource_type": "model",
            "schema": name.split(".")[0],
            "name": name.split(".")[1],
            "alias": name.split(".")[1],
            "config": {"materialized": "table"},
            "original_file_path": f"models/{name.split('.')[1]}.sql",
            "depends_on": {"nodes": deps},
        }
        for name, deps in models.items()
    }
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({"sources": src, "nodes": nodes}), encoding="utf-8")
    return path


FEATURES = {
    "features.feat_customer_daily": ["source.nexusflow.raw.events"],
    "features.feat_customer_profile": ["model.nexusflow.feat_customer_daily"],
    "features.feat_shopify_customer_daily": ["source.nexusflow.raw.events"],
    "features.feat_edit_user_hourly": ["source.nexusflow.raw.events"],
    "features.feat_edit_page_hourly": ["source.nexusflow.raw.events"],
    "features.feat_edits": ["source.nexusflow.raw.events", "source.nexusflow.raw.outcomes"],
    "features.feat_card_transactions": ["source.nexusflow.raw.events", "source.nexusflow.raw.fraud_labels"],
    "features.feat_transactions": ["source.nexusflow.raw.events", "source.nexusflow.raw.fraud_labels"],
}


def test_consistent_graph_traces_models_back_to_kafka(tmp_path):
    g = lineage.build(manifest(tmp_path, FEATURES))
    # this manifest has no marts, so the API's reads of them are the only problems
    issues = lineage.problems(g)
    assert issues and all(i.startswith("pg:marts.") and "neither dbt nor" in i for i in issues)
    up = g.upstream("model:fraud-detector")
    assert {"kafka:ecommerce.transactions", "kafka:ecommerce.labels", "pg:raw.events", "feast:customer_profile"} <= up
    assert "kafka:ecommerce.dlq" not in up
    up = g.upstream("model:edit-revert-risk")
    assert {"source:wikimedia", "kafka:wiki.edits", "pg:raw.outcomes", "feast:edit_user_activity"} <= up


def test_source_without_writer_is_reported(tmp_path):
    g = lineage.build(manifest(tmp_path, FEATURES, sources=("events", "fraud_labels", "quarantine", "orphan")))
    assert "dbt source pg:raw.orphan is not written by any pipeline stage" in lineage.problems(g)


def test_feast_view_on_missing_model_is_reported(tmp_path):
    models = {k: v for k, v in FEATURES.items() if k != "features.feat_customer_profile"}
    issues = lineage.problems(lineage.build(manifest(tmp_path, models)))
    assert any("customer_profile" in i and "not a dbt model" in i for i in issues)


def test_cycle_is_reported(tmp_path):
    models = {**FEATURES, "marts.a": ["model.nexusflow.b"], "marts.b": ["model.nexusflow.a"]}
    issues = lineage.problems(lineage.build(manifest(tmp_path, models)))
    assert any(i.startswith("cycle:") for i in issues)


def test_api_routes_are_scanned_for_the_relations_they_read():
    edges = {(s, d) for s, d, _ in lineage.api_edges()}
    assert ("pg:marts.mart_daily_kpis", "api:/api/v1/analytics/overview") in edges
    assert ("lake:gold/metrics_1min", "api:/api/v1/analytics/realtime-windows") in edges
    assert ("pg:monitoring.predictions", "api:/api/v1/predictions/recent") in edges
    assert not any(s.startswith("pg:monitoring.audit_log") for s, _ in edges)  # operational, not data


def test_rendered_document_is_deterministic(tmp_path):
    path = manifest(tmp_path, FEATURES)
    assert lineage.render(lineage.build(path)) == lineage.render(lineage.build(path))
