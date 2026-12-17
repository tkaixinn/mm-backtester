from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[2]  # the repo root, wherever you run from


def load_events(pattern: str = "data/events/*.parquet") -> dict:
    """Load event files into a dict of NumPy arrays, ready for C++.

    Relative patterns are resolved from the repo root, so this works from any folder.
    """
    path = Path(pattern)
    if not path.is_absolute():
        path = ROOT / path
    df = pl.read_parquet(str(path)).sort("ts_ns", maintain_order=True)
    return {c: df[c].to_numpy() for c in df.columns}