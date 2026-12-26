"""Dataset versioning: a content hash, row counts and time range for the exact rows a model was trained on.

The hash covers feature values, labels and timestamps in row order, so any change to the training data
(a late event, a dbt fix, a different split) gives a different version.
"""

from __future__ import annotations

import hashlib
from typing import Any

import numpy as np
import pandas as pd


def content_hash(frame: pd.DataFrame) -> str:
    h = hashlib.sha256()
    h.update("|".join(map(str, frame.columns)).encode("utf-8"))
    h.update(pd.util.hash_pandas_object(frame, index=False).to_numpy().tobytes())
    return h.hexdigest()


def fingerprint(splits: dict[str, tuple[pd.DataFrame, np.ndarray, pd.Series]]) -> dict[str, Any]:
    """``splits`` maps split name -> (features, labels, timestamps)."""
    out: dict[str, Any] = {"splits": {}}
    parts = []
    for name, (X, y, ts) in splits.items():
        ts = pd.to_datetime(pd.Series(ts), utc=True)
        frame = X.reset_index(drop=True).assign(_label=np.asarray(y), _ts=ts.reset_index(drop=True))
        parts.append(frame)
        out["splits"][name] = {
            "rows": len(frame),
            "positives": int(np.asarray(y).sum()),
            "from": ts.min().isoformat() if len(ts) else None,
            "to": ts.max().isoformat() if len(ts) else None,
            "sha256": content_hash(frame),
        }
    whole = pd.concat(parts, ignore_index=True)
    out.update(
        rows=len(whole),
        positives=int(whole["_label"].sum()),
        columns=[c for c in whole.columns if not c.startswith("_")],
        sha256=content_hash(whole),
    )
    return out


def mlflow_params(fp: dict[str, Any]) -> dict[str, Any]:
    """Short form for run parameters (the full fingerprint goes in dataset.json)."""
    params: dict[str, Any] = {"dataset_sha256": fp["sha256"][:16], "dataset_rows": fp["rows"]}
    for name, s in fp["splits"].items():
        params[f"{name}_from"], params[f"{name}_to"] = s["from"], s["to"]
    return params
