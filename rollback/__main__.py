import argparse
import asyncio
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter

from .runtime import ACTIONS, Runtime, hotels
from .store import Store

SCENARIOS = ("baseline", "selective", "race", "side-effects")


def change(r, restart=False, prices=(190,)):
    for price in prices:
        r.update("hotels", hotels(price), restart)
    kept = {k: v for k, v in r.heads().items() if k in ACTIONS}
    with r.transaction():
        r.log(f"preserved action outputs {kept}")
    return kept


async def race(r, prices=(190,)):
    paused, released = asyncio.Event(), asyncio.Event()

    async def gate(name):
        if name == "itinerary" and not paused.is_set():
            with r.transaction():
                r.log("pause writer before publication")
            paused.set()
            await released.wait()

    r.before_publish = gate

    async def update():
        await paused.wait()
        try:
            return change(r, prices=prices)
        finally:
            released.set()

    async with asyncio.TaskGroup() as group:
        group.create_task(r.run())
        watcher = group.create_task(update())
    return watcher.result()


def latest(trace):
    # Check actual producer edges all the way to both current source versions.
    heads = trace["heads"]
    attempts = {a["id"]: a for a in trace["attempts"]}
    artifacts = {(a["name"], a["version"]): a for a in trace["artifacts"]}

    def check(name, version):
        if heads.get(name) != version:
            return False
        if name not in ACTIONS:
            return True
        attempt = attempts[artifacts[name, version]["producer"]]
        refs = attempt["inputs"]
        return (
            attempt["status"] == "complete"
            and set(refs) == set(ACTIONS[name][1])
            and all(check(k, v) for k, v in refs.items())
        )

    return check("itinerary", heads["itinerary"])


async def demo(r, scenario):
    start = perf_counter()
    if scenario == "race":
        kept = await race(r)
    else:
        await r.run()
        if scenario == "side-effects":
            r.prepare("draft")
            r.prepare("trip")
            r.commit("trip")
            r.commit("trip")
        kept = change(r, scenario == "baseline")
        if scenario == "side-effects" and r.commit("draft"):
            raise RuntimeError("stale delivery committed")
        await r.run()
        if scenario == "side-effects":
            r.prepare("revision", corrects="trip")
            r.commit("revision")
    elapsed = perf_counter() - start
    trace = r.trace()
    attempts = trace["attempts"]
    calls = [c for a in attempts for c in a["calls"]]
    tokens = [c["tokens"] for c in calls if c.get("tokens") is not None]
    trip = r.current("itinerary")
    trace["summary"] = {
        "scenario": scenario,
        "model": r.model,
        "actions": len(attempts),
        "calls": len(calls),
        "reused_artifacts": kept,
        "tool_hits": sum(t["hit"] for t in trace["tools"]),
        "rejected": sum(a["status"] == "rejected" for a in attempts),
        "tokens": sum(tokens) if tokens else None,
        "seconds": round(elapsed, 6),
        "hotel": trip["hotel"],
        "price": trip["price"],
        "latest": latest(trace),
    }
    return trace


def report(folder, summaries):
    lines = ["# Travel planning run", "", "~~~mermaid", "flowchart LR"]
    for name, (_, deps, _, _) in ACTIONS.items():
        lines.extend(f"  {dep} --> {name}" for dep in deps)
    lines += [
        "~~~",
        "",
        "Harbor rose from $110 to $190 against a $150 budget. Garden stayed at $135.",
        "",
        "| Scenario | Model | Actions | Calls | Preserved outputs | Tool hits | Rejected | Reported tokens | Seconds | Hotel | Latest |",
        "|---|---|---:|---:|---|---:|---:|---:|---:|---|---|",
    ]
    for s in summaries:
        lines.append(
            "| [{scenario}]({scenario}.json) | {model} | {actions} | {calls} | ".format(
                **s
            )
            + (", ".join(s["reused_artifacts"]) or "—")
            + " | {tool_hits} | {rejected} | {usage} | {seconds} | {hotel} ${price} | {latest} |".format(
                **s, usage=s["tokens"] if s["tokens"] is not None else "n/a"
            )
        )
    lines += [
        "",
        "Totals include initial and replacement work. Calls include retries. Mock calls use no provider. Times include local tracing. A single run cannot predict LLM latency or output variability.",
    ]
    (folder / "report.md").write_text("\n".join(lines) + "\n")


async def run(args, client=None):
    folder = args.out or Path("runs") / datetime.now(UTC).strftime("%Y%m%dT%H%M%S%f")
    folder.mkdir(parents=True, exist_ok=True)
    summaries = []
    for scenario in SCENARIOS if args.scenario == "all" else [args.scenario]:
        path = folder / f"{scenario}.sqlite"
        path.touch(exist_ok=False)
        print(f"\n{args.mode.upper()} {scenario} {path}")
        r = Runtime(path, client=client, model=args.model)
        try:
            trace = await demo(r, scenario)
            (folder / f"{scenario}.json").write_text(
                json.dumps(trace, indent=2, ensure_ascii=False) + "\n"
            )
            print(json.dumps(trace["summary"], indent=2))
            summaries.append(trace["summary"])
            report(folder, summaries)
        finally:
            r.db.close()


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario", choices=(*SCENARIOS, "all", "replay"))
    parser.add_argument("--mode", choices=("mock", "openai"), default="mock")
    parser.add_argument("--model", default=os.getenv("OPENAI_MODEL", "gpt-4.1-mini"))
    parser.add_argument("--out", type=Path)
    parser.add_argument("--db", type=Path)
    parser.add_argument("--attempt", type=int)
    args = parser.parse_args()
    if args.scenario == "replay":
        if not args.db or not args.db.is_file() or not args.attempt:
            parser.error("provide --db and --attempt")
        print(
            "Historical response",
            json.dumps(Store(args.db).replay(args.attempt), indent=2),
        )
    elif args.mode == "openai":
        if not os.getenv("OPENAI_API_KEY"):
            parser.error("set OPENAI_API_KEY")
        from openai import AsyncOpenAI

        async with AsyncOpenAI(timeout=30, max_retries=0) as client:
            await run(args, client)
    else:
        await run(args)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (RuntimeError, ValueError, FileExistsError) as error:
        raise SystemExit(str(error)) from None
