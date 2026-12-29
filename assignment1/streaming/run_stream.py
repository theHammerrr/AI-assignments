"""Run the ShopIL stream with the course engine and a persistent SQLite file."""
import argparse
import asyncio
from itertools import count
from pathlib import Path

from streaming_lab import Delivery, StreamEngine, run_live, run_microbatch
from streaming_lab.live import _live_event
from streaming_lab.reporting import money

ROOT = Path(__file__).resolve().parent


def progress(snapshot):
    q, totals = snapshot["queue"], snapshot["totals"]
    batch = snapshot.get("batch")
    detail = f" batch={batch['size']} reason={batch['flush_reason']}" if batch else ""
    print(f"produced={q['produced']} consumed={q['consumed']} waiting={q['depth']} "
          f"orders={totals['orders']} reviews={totals['reviews']} "
          f"revenue_including_open={money(totals['revenue_cents'])} "
          f"closed_windows={len(snapshot['revenue_windows'])} "
          f"alerts={len(snapshot['alerts'])} watermark={snapshot['watermark']}{detail}",
          flush=True)


async def stream(db, mode, seconds, on_snapshot=progress):
    db.parent.mkdir(parents=True, exist_ok=True)
    with StreamEngine(db, window_seconds=60, out_of_order_seconds=0, grace_seconds=10) as engine:
        # Both modes receive the same mixed source, resumed at the saved position.
        source = (Delivery(i, _live_event(i)) for i in count(engine.next_offset))
        options = dict(duration_s=seconds, interval_s=0.05, queue_maxsize=8,
                       finalize=False, on_snapshot=on_snapshot)
        if mode == "live":
            return await run_live(engine, source, **options)
        if mode == "microbatch":
            return await run_microbatch(engine, source, max_batch_size=5,
                                        max_wait_s=0.3, **options)
        raise ValueError(mode)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["live", "microbatch"])
    parser.add_argument("--seconds", type=float, default=10)
    parser.add_argument("--db", type=Path, default=ROOT / "lab_runs" / "shopil.sqlite")
    args = parser.parse_args()
    result = asyncio.run(stream(args.db, args.mode, args.seconds))
    print(f"db={args.db} checkpoint={result['snapshot']['checkpoint']} "
          f"produced={result['produced']} consumed={result['consumed']}")
