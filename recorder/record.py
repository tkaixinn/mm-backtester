"""Record Coinbase level2 + trades into gzipped JSON lines, one file per hour.

Usage: python recorder/record.py BTC-USD
"""
import asyncio
import gzip
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import websockets

URL = "wss://advanced-trade-ws.coinbase.com"
PRODUCT = sys.argv[1] if len(sys.argv) > 1 else "BTC-USD"
OUT = Path("data/raw")
RECONNECT_EVERY = 3600  # seconds; a fresh snapshot each hour = a free correctness check


def hour_stamp():
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H")


def open_file(stamp):
    OUT.mkdir(parents=True, exist_ok=True)
    return gzip.open(OUT / f"{PRODUCT}_{stamp}.jsonl.gz", "at")


async def record_once():
    """Record until a sequence gap or the hourly refresh, then return."""
    async with websockets.connect(URL, max_size=None, ping_interval=20) as ws:
        for ch in ("heartbeats", "level2", "market_trades"):
            await ws.send(json.dumps({"type": "subscribe", "channel": ch, "product_ids": [PRODUCT]}))

        start = time.time()
        stamp = hour_stamp()
        f = open_file(stamp)
        last_seq = None
        try:
            async for raw in ws:
                recv_ns = time.time_ns()
                seq = json.loads(raw).get("sequence_num")
                if seq is not None:
                    if last_seq is not None and seq != last_seq + 1:
                        print(f"gap {last_seq} -> {seq}, reconnecting", flush=True)
                        return
                    last_seq = seq

                if hour_stamp() != stamp:
                    f.close()
                    stamp = hour_stamp()
                    f = open_file(stamp)
                f.write(f'{{"recv_ns":{recv_ns},"msg":{raw}}}\n')

                if time.time() - start > RECONNECT_EVERY:
                    return
        finally:
            f.close()


async def main():
    while True:
        try:
            await record_once()  # planned refresh or gap: reconnect straight away
        except Exception as e:
            print("error:", repr(e), flush=True)
            await asyncio.sleep(2)  # back off only after real errors


if __name__ == "__main__":
    asyncio.run(main())