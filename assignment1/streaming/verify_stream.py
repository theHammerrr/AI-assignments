"""Run isolated, finite experiments. Never finalize the running shop database."""
import asyncio
import json
from datetime import timedelta
from pathlib import Path

from streaming_lab import (Event, StreamEngine, batch_truth, generate_order_fixture,
                           run_live, run_microbatch, teaching_fixture)
from streaming_lab.events import T0, epoch_ms
from streaming_lab.reporting import canonical_results, fresh_run_directory


async def compare(folder):
    items = teaching_fixture()
    results = {}
    for mode, runner in (("live", run_live), ("microbatch", run_microbatch)):
        trace = []

        def capture(s):
            trace.append(dict(s["queue"], watermark=s["watermark_ms"], totals=s["totals"],
                              checkpoint=s["checkpoint"], batch=s.get("batch")))

        options = {} if mode == "live" else dict(max_batch_size=5, max_wait_s=1)
        with StreamEngine(folder / f"{mode}.sqlite") as engine:
            result = await runner(engine, items, duration_s=None, interval_s=0.005,
                                  queue_maxsize=3, on_snapshot=capture, **options)
            assert result["produced"] == result["consumed"] == len(items)
            before = result["snapshot"]
            assert before["open_windows"] and not before["finalized"]
            final = engine.finalize_demo()
            assert final["watermark_ms"] == before["watermark_ms"]
            assert final["revenue_windows"][-1]["closure_reason"] == "demo_end_of_input"
            results[mode] = dict(result, trace=trace, final=final)
    single, grouped = results.values()
    for stage in ("snapshot", "final"):
        assert canonical_results(single[stage]) == canonical_results(grouped[stage])
    assert grouped["batch_sizes"] == [5, 5, 5, 2]
    assert sum(grouped["batch_sizes"]) == grouped["consumed"]
    assert [b["flush_reason"] for b in grouped["batch_details"]] == ["max_size"]*3 + ["final_drain"]
    trace = single["trace"]
    assert trace[0]["produced"] < len(items)
    assert [r["checkpoint"] for r in trace] == list(range(len(items)))
    assert all(a["watermark"] <= b["watermark"] for a, b in zip(trace, trace[1:]))
    assert trace[4]["totals"] == trace[5]["totals"]  # same ID, new offset
    s = single["final"]
    assert s["stats"]["duplicates"] == 2 and len(s["alerts"]) == 1
    assert [r["source_offset"] for r in s["late_events"]] == [9, 15]
    bad, = s["dead_letters"]
    assert bad["source_offset"] == 11 and bad["payload"] == items[11].event and bad["reason"]
    first = s["revenue_windows"][0]
    assert first["orders"] == 2 and first["revenue_cents"] == 1000 + 1500
    assert first["emitted_at_watermark_ms"] == epoch_ms(T0) + 75000
    truth = batch_truth(items)
    reconcile(s, truth)
    results["batch_truth"] = truth
    results["canonical_equal"] = True
    return results


def reconcile(s, truth):
    t = s["totals"]
    assert t["orders"] + t["late_orders"] == truth["orders"]
    assert t["reviews"] + t["late_reviews"] == truth["reviews"]
    assert t["revenue_cents"] + t["late_order_cents"] == truth["revenue_cents"]


async def timeout_case(folder):
    # The producer sleeps after the first delivery, before admitting the next.
    observations = []
    with StreamEngine(folder / "timer.sqlite") as engine:
        result = await run_microbatch(engine, teaching_fixture()[:2], duration_s=None,
                                      interval_s=0.25, max_wait_s=0.05, max_batch_size=5,
                                      queue_maxsize=2, on_snapshot=lambda s: observations.append(s["queue"]))
    assert observations[0]["produced"] == observations[0]["consumed"] == 1
    assert result["batch_details"][0]["flush_reason"] == "max_wait"
    assert sum(result["batch_sizes"]) == result["consumed"] == result["produced"] == 2
    return dict(result, observations=observations)


def boundaries(folder):
    path = folder / "boundary.sqlite"
    with StreamEngine(path) as engine:
        for i, second in enumerate((59, 60, 69, 70)):
            event = Event(f"edge-{i}", "order", T0 + timedelta(seconds=second), 5, amount_cents=100)
            engine.ingest(event, offset=i)
            if second == 69:
                before = engine.snapshot()
                assert not before["revenue_windows"]
                assert [r["orders"] for r in before["open_windows"]] == [1, 2]
        after = engine.snapshot()
        assert after["revenue_windows"][0]["orders"] == 1
        assert after["open_windows"][0]["orders"] == 3
        assert engine.ingest(event, offset=4)["status"] == "duplicate"
        saved = engine.snapshot()
        assert saved["totals"] == after["totals"] and saved["checkpoint"] == 4
    with StreamEngine(path) as engine:
        replay = engine.ingest(event, offset=4)
        assert replay["status"] == "replayed" and engine.snapshot() == saved
    return dict(at_69=before, at_70=after, after_duplicate=saved, replay=replay)


def grace_cases(folder):
    items = generate_order_fixture(n=300, seed=7)
    truth = batch_truth(items)
    rows = []
    for grace in (0, 10, 120):
        with StreamEngine(folder / f"grace-{grace}.sqlite", grace_seconds=grace) as engine:
            for item in items:
                engine.ingest(item.event, offset=item.offset)
            s = engine.finalize_demo()
            reconcile(s, truth)
            first = s["revenue_windows"][0]
            rows.append(dict(grace_s=grace, first_close=first["emitted_at_watermark"],
                             **s["totals"]))
    return rows


async def main():
    folder = fresh_run_directory(Path(__file__).resolve().parent / "lab_runs", prefix="checks-")
    report = await compare(folder)
    report["timer"] = await timeout_case(folder)
    report["boundary"] = boundaries(folder)
    report["grace"] = grace_cases(folder)
    output = folder / "results.json"
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    for case in ("live", "microbatch", "timer"):
        r = report[case]
        print(case, r["produced"], r["consumed"], r.get("batch_sizes"), r.get("flush_counts"))
    print(report["grace"])
    print("Checks passed:", output)


if __name__ == "__main__":
    asyncio.run(main())
