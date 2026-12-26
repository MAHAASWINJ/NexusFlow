from __future__ import annotations

import copy
from datetime import UTC, datetime

import pytest

from nexusflow.events import contracts
from nexusflow.events.generator import EventGenerator, FaultConfig, GeneratorConfig
from nexusflow.events.schema import SUPPORTED_SCHEMA_VERSIONS, Topics
from nexusflow.events.validation import validate

START = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def events(faults: FaultConfig, n: int = 3000):
    gen = EventGenerator(GeneratorConfig(seed=7, start=START, faults=faults))
    return [e for e in (*gen.generate(n), *gen.drain()) if e.topic != Topics.LABELS]


def contract_errors(record: dict) -> list[str]:
    return [e.message for e in contracts.validator(record["schema_version"]).iter_errors(record)]


def test_committed_contracts_match_the_generator():
    for v in SUPPORTED_SCHEMA_VERSIONS:
        assert contracts.path_for(v).read_text(encoding="utf-8") == contracts.render(v), f"rebuild v{v}"


def test_every_contract_is_a_valid_json_schema():
    from jsonschema import Draft202012Validator

    for v in SUPPORTED_SCHEMA_VERSIONS:
        Draft202012Validator.check_schema(contracts.load(v))


def test_clean_events_of_both_versions_satisfy_their_contract_and_validation():
    evs = events(FaultConfig(0, 0, 0, 0, 0, 0, schema_v2_rate=0.3))
    versions = {e.value["schema_version"] for e in evs}
    assert versions == {1, 2}
    for e in evs:
        assert contract_errors(e.value) == [], e.value
        assert validate(e.value, now=e.emit_at).ok, e.value


def test_structural_faults_are_rejected_by_both_layers():
    evs = events(
        FaultConfig(
            0,
            missing_field_rate=0.2,
            invalid_amount_rate=0.3,
            late_event_rate=0,
            out_of_order_rate=0,
            invalid_timestamp_rate=0,
            schema_v2_rate=0.3,
        )
    )
    checked = 0
    for e in evs:
        bad_amount = "invalid_amount" in e.faults and e.value["amount"] != 1e9  # 1e9 breaks only the USD limit
        if "missing_field" in e.faults or bad_amount:
            checked += 1
            assert contract_errors(e.value), e.value
            assert not validate(e.value, now=e.emit_at).ok
    assert checked > 100


@pytest.mark.parametrize("v", SUPPORTED_SCHEMA_VERSIONS)
def test_unchanged_contract_is_compatible(v):
    schema = contracts.load(v)
    assert contracts.compare(schema, copy.deepcopy(schema)) == ([], [])


def test_adding_optional_field_and_enum_value_is_backward_compatible():
    old = contracts.load(1)
    new = copy.deepcopy(old)
    new["properties"]["coupon_code"] = {"type": ["string", "null"]}
    new["properties"]["currency"]["enum"].append("JPY")
    backward, forward = contracts.compare(old, new)
    assert backward == []
    assert forward == ["'currency' now accepts 'JPY'"]


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        (lambda s: s["required"].append("product_id"), "field 'product_id' became required"),
        (lambda s: s["properties"]["currency"]["enum"].remove("INR"), "'currency' no longer accepts 'INR'"),
        (lambda s: s["properties"].pop("search_query"), "property 'search_query' was removed"),
        (lambda s: s["properties"]["amount"].update(type="number"), "'amount' no longer accepts type(s) ['null']"),
        (lambda s: s["properties"]["quantity"].update(maximum=50), "'quantity' maximum tightened to 50"),
        (lambda s: s["allOf"][0]["then"]["required"].append("coupon"), "'coupon' became required for add_to_cart"),
        (lambda s: s.update(additionalProperties=False), "additionalProperties was closed"),
    ],
)
def test_breaking_changes_are_detected(change, expected):
    old = contracts.load(1)
    new = copy.deepcopy(old)
    change(new)
    backward, _ = contracts.compare(old, new)
    assert expected in backward
