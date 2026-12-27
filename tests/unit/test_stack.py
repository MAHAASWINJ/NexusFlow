"""Managed local services: the parts that need no running service."""

from __future__ import annotations

import uuid

from nexusflow import stack


def test_cluster_id_never_starts_with_a_dash(monkeypatch):
    # 0xF8 encodes to "-", which kafka-storage reads as an option: one new installation in 64 failed
    ids = iter([uuid.UUID(bytes=b"\xf8" + bytes(15)), uuid.UUID(bytes=b"\x01" + bytes(15))])
    monkeypatch.setattr(stack.uuid, "uuid4", lambda: next(ids))
    value = stack.new_cluster_id()
    assert not value.startswith("-") and len(value) == 22
