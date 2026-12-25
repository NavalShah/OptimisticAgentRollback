import asyncio
from time import perf_counter

from .agents import ACTIONS, invoke
from .store import Store, encode, now


def hotels(price):
    return {
        "budget": 150,
        "offers": [
            {"hotel": "Harbor", "price": price},
            {"hotel": "Garden", "price": 135},
        ],
    }


class Runtime(Store):
    def __init__(self, path=":memory:", verbose=True, client=None, model="mock"):
        super().__init__(path, verbose)
        self.client = client
        self.model = model if client is not None else "mock"
        self.scheduler = asyncio.Lock()
        self.before_publish = None
        if not self.heads():
            self.update("hotels", hotels(110))
            self.update("museums", {"museum": "City Museum", "hours": "10:00–17:00"})

    async def execute(self, name):
        role, needs, _, _ = ACTIONS[name]
        start = perf_counter()
        with self.transaction():
            heads = self.heads()
            if name in heads or not heads.keys() >= set(needs):
                return
            refs = {k: heads[k] for k in needs}
            attempt = self.sql(
                """INSERT INTO attempts(action,role,inputs,status,started,supersedes,model)
              VALUES(?,?,?,'running',?,(SELECT max(id) FROM attempts WHERE action=?),?)""",
                (name, role, encode(refs), now(), name, self.model),
            ).lastrowid
            self.log(f"start #{attempt} {role}/{name} <- {refs}")
        calls = []
        error = None
        try:
            with self.transaction():
                if not self.valid(refs):
                    raise ValueError("obsolete snapshot")
                if role == "Researcher":
                    data = self.read_tool(
                        attempt, "read_" + needs[0], {"city": "Paris"}, refs
                    )
                else:
                    data = {k: self.current(k) for k in refs}
            result = await invoke(name, data, self.model, self.client, calls)
            if self.before_publish:
                await self.before_publish(name)
        except Exception as exc:  # noqa: BLE001 - persist failures at the action boundary
            error = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__

        with self.transaction():
            output = None
            if not self.valid(refs) or name in self.heads():
                status = "rejected"
                error = f"stale inputs {refs}, current {self.heads()}"
                self.log(f"reject #{attempt} {name}: {error}")
            elif error is not None:
                status = "failed"
                self.log(f"failed #{attempt} {name}: {error}")
            else:
                status = "complete"
                output = self.publish(name, result, attempt)
            self.sql(
                """UPDATE attempts SET output=?,status=?,finished=?,seconds=?,calls=?,reason=?
                        WHERE id=?""",
                (
                    output,
                    status,
                    now(),
                    perf_counter() - start,
                    encode(calls),
                    error,
                    attempt,
                ),
            )
        if status == "failed":
            raise RuntimeError(f"{name}: {error}")

    async def run(self):
        # A single dispatcher keeps at most one task per logical action.
        async with self.scheduler:
            active = {}
            try:
                while True:
                    heads = self.heads()
                    for name, (_, needs, _, _) in ACTIONS.items():
                        if len(active) >= 2:
                            break
                        if (
                            name not in heads
                            and name not in active
                            and heads.keys() >= set(needs)
                        ):
                            active[name] = asyncio.create_task(self.execute(name))
                    if not active:
                        if "itinerary" not in heads:
                            raise RuntimeError("missing required inputs")
                        return self.current("itinerary")
                    done, _ = await asyncio.wait(
                        active.values(), return_when=asyncio.FIRST_COMPLETED
                    )
                    for name, task in list(active.items()):
                        if task in done:
                            del active[name]
                            task.result()
            finally:
                await asyncio.gather(*active.values(), return_exceptions=True)
