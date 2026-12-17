"""Convert data/raw/*.jsonl.gz into data/events/*.parquet.

Usage: python -m mm_backtester.convert 0.01   (the product's tick size)
"""
import gzip
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

RESET, BOOK, TRADE = 0, 1, 2
PRIO = {TRADE: 0, RESET: 1, BOOK: 2}  # order of events that share a timestamp
SCHEMA = {"ts_ns": pl.Int64, "kind": pl.Int8, "side": pl.Int8,
          "price": pl.Int64, "qty": pl.Float64, "prio": pl.Int8}


def to_ns(ts: str) -> int:
    """'2026-12-16T04:31:26.122969572Z' -> nanoseconds since 1970."""
    ts = ts.rstrip("Z")
    main, frac = ts.split(".") if "." in ts else (ts, "0")
    secs = datetime.strptime(main, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()
    return int(secs) * 1_000_000_000 + int(frac.ljust(9, "0")[:9])


def read_lines(path: Path):
    """Yield lines; stop cleanly if the file was cut off (e.g. the recorder was killed)."""
    try:
        with gzip.open(path, "rt") as f:
            yield from f
    except (EOFError, OSError) as e:
        print(f"warning: {path.name} ends early ({e!r}); keeping what was readable")


def row(ts, kind, side, price, qty):
    return (ts, kind, side, price, qty, PRIO[kind])


def convert(path: Path, tick: float, out_dir: Path):
    book, trades, seen = [], [], set()
    for line in read_lines(path):
        try:
            msg = json.loads(line)["msg"]
        except (json.JSONDecodeError, KeyError):
            continue  # half-written last line
        ch = msg.get("channel")
        for ev in msg.get("events", []):
            if ch == "l2_data":
                snap = ev["type"] == "snapshot"
                if snap:
                    book.append(row(to_ns(msg["timestamp"]), RESET, 0, 0, 0.0))
                for u in ev["updates"]:
                    t = to_ns(msg["timestamp"]) if snap else to_ns(u["event_time"])
                    side = 1 if u["side"] == "bid" else -1
                    book.append(row(t, BOOK, side, round(float(u["price_level"]) / tick), float(u["new_quantity"])))
            elif ch == "market_trades" and ev["type"] == "update":
                for tr in ev["trades"]:
                    if tr["trade_id"] in seen:
                        continue  # duplicate around a reconnect
                    seen.add(tr["trade_id"])
                    aggressor = -1 if tr["side"] == "BUY" else 1  # docs: side = MAKER side
                    trades.append(row(to_ns(tr["time"]), TRADE, aggressor, round(float(tr["price"]) / tick), float(tr["size"])))

    # Book messages arrive in the right order. Force their timestamps to never go backwards,
    # so sorting can't move an update in front of the snapshot it belongs after.
    book_df = pl.DataFrame(book, schema=SCHEMA, orient="row").with_columns(pl.col("ts_ns").cum_max())
    trade_df = pl.DataFrame(trades, schema=SCHEMA, orient="row")
    df = (
        pl.concat([book_df, trade_df])
        .sort(["ts_ns", "prio"], maintain_order=True)
        .drop("prio")
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / (path.name.split(".")[0] + ".parquet")
    df.write_parquet(out)
    print(out, len(df), "rows")


if __name__ == "__main__":
    tick = float(sys.argv[1])
    for p in sorted(Path("data/raw").glob("*.jsonl.gz")):
        convert(p, tick, Path("data/events"))