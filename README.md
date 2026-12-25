# Optimistic rollback for travel agents

A Python 3.11+ CLI prototype of action-level dependency tracking and selective recomputation. Harbor starts at $110, below Garden at $135. Raising Harbor to $190 puts it over a $150 nightly budget. The updated itinerary should select Garden and keep the same museum visit.

## Run it

From the repository root on Linux or macOS, install into a virtual environment. The mock path also works with just Pydantic 2 installed. The full test suite needs the SDK.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
python -m unittest -v
python -m rollback all
```

Each invocation writes fresh databases, JSON traces and a Mermaid Markdown report under a timestamped directory in `runs/`. Use a new output directory for each run to retain history. To try individual scenarios and replay an old mock result, run

```bash
python -m rollback baseline
python -m rollback selective --out runs/inspect
python -m rollback replay --db runs/inspect/selective.sqlite --attempt 5
python -m rollback race
python -m rollback side-effects
```

See the [recorded mock run](examples/report.md) for measured totals and links to each trace. SQLite files are local only.

| Scenario | What to look for |
| --- | --- |
| Baseline | Five initial actions and five after the identical price change. Every agent runs again. The unchanged museum tool read hits its cache. |
| Selective | Five initial actions and three replacements. Museum research and sightseeing keep their original versions. No museum tool call is needed. |
| Race | Two asyncio events hold the first writer after inference but before publication. The update invalidates its lodging input. The obsolete attempt finishes, records its response and publishes nothing. Only the corrected itinerary becomes version 1. |
| Side effects | A draft becomes invalid, a retry of the committed trip is deduplicated, and a separate revision corrects the original delivery. |

## OpenAI mode

Set `OPENAI_API_KEY` in the process environment using your secret manager. The CLI does not load dotenv files. With the key available, run

```bash
python -m rollback selective --mode openai --model gpt-4.1-mini
```

The model defaults to `OPENAI_MODEL` or `gpt-4.1-mini`. Choose a model supporting the [Responses API with Structured Outputs](https://developers.openai.com/api/docs/guides/structured-outputs/). Use `all --mode openai` for the full comparison. This can incur charges. Selective uses eight actions, at most 24 requests with retries. Each request has a 600 output token limit and SDK timeout of 30 seconds. SDK automatic retries are disabled. The adapter allows three tries total per action for malformed or factually inconsistent results, connection errors, HTTP 408/409/429 and server errors. A permanent provider error fails the action. Inspect the failed attempt in the printed SQLite path.

Every request is isolated with storage disabled and no previous response or conversation ID. Traces contain prompt inputs through artifact references, response data and reported usage. Keep real runs private. Reported tokens sum available provider totals including retries. Missing usage stays unavailable. Calls include retries and rejected completions. Elapsed time covers scheduling, simulated updates, local tracing and action work through completion, excluding export and setup. Mock counts measure the execution pattern only. Real latency, caching and output variability limit inference from a single trial.

## How it works

~~~mermaid
flowchart LR
  hotels --> hotel_research --> lodging --> itinerary
  museums --> museum_research --> sightseeing --> itinerary
~~~

* **Agents** in `rollback/agents.py` declare role, required names, schema and task. The runtime resolves the names once and records every version passed to the action. Researchers read those snapshots through local tools. Planners and the writer receive only the corresponding upstream JSON messages. Pydantic checks types and the runtime verifies numeric facts, hotel choice, names and hours. Narrative accuracy beyond those fields is not guaranteed.
* **Storage** in `rollback/store.py` separates immutable (name, version) rows from the current `heads` map. A producer links an artifact to an attempt. Each database represents one workflow. Attempt IDs are unique within it. A source update removes invalid outputs by following recorded input edges to a fixed point. A full restart additionally drops all other derived heads. The same SQLite BEGIN IMMEDIATE transaction boundary protects updates, publication and outbox operations. No provider await holds this boundary.
* **Scheduling** in `rollback/runtime.py` uses one dispatcher and at most two concurrent tasks. A logical action can have only one in-flight attempt. After each completion the dispatcher reads current heads again, coalescing intervening updates. Publication rechecks all captured versions under the write lock. An obsolete completion cannot win even when cancellation fails. Failures are recorded and the dispatcher drains outstanding calls before surfacing an error.
* **Checkpoints** are valid completed artifacts. Reopening a database with `Runtime(path)` and awaiting `run()` resumes missing actions from those boundaries. There are no stack or provider snapshots. Replay reads the last recorded call for a historical attempt without changing heads or contacting a provider. Re-execution creates a new attempt and can produce different text.
* **Cache** keys contain tool identity, implementation version, canonical JSON arguments and exact source versions. Even reverting a price creates a new version. The fixed local city fixture is the only state read. For external state without verifiable freshness, read again or expose a clearly historical snapshot.
* **Outbox** preparation binds a stable delivery key to an itinerary version. Commit validates that head atomically and the primary key prevents duplicate local commitments. Pending stale items become invalid. Committed records stay immutable and a separate correction record flags the need for a new delivery linked by `corrects`. This simulates send_itinerary entirely in SQLite. No mail or purchase occurs. A corrective delivery cannot undo an earlier external effect. Arbitrary services need their own idempotency and reconciliation mechanisms for delivery guarantees.

## Boundaries

This is a small fixed graph with a single dispatcher per database. It does not provide distributed scheduling, automatic crash cleanup, or production durability guarantees for remote calls. Keep configuration, tool implementations and instructions fixed within a workflow. Use a fresh database after changing them. All supplied artifacts are conservative dependencies, even when the model ignores them. Hidden context, uncaptured tool state and implicit semantic dependencies cannot be reliably discovered. The latest flag walks recorded producer edges back to both current sources independently of generated prose.
