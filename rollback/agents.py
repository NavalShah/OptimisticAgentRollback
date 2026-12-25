"""One stateless request per action, plus at most two retries."""

import asyncio
import json

from pydantic import BaseModel, ConfigDict


class Result(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    text: str


class Offer(Result):
    hotel: str
    price: int


class Research(Result):
    budget: int
    offers: list[Offer]


class Visit(Result):
    museum: str
    hours: str


class Trip(Offer, Visit):
    pass


# role, required artifact names, response schema, instructions
ACTIONS = {
    "hotel_research": (
        "Researcher",
        ("hotels",),
        Research,
        "List all offers in order and the budget. Add a short note to each.",
    ),
    "museum_research": (
        "Researcher",
        ("museums",),
        Visit,
        "Report the museum and opening hours.",
    ),
    "lodging": (
        "Planner",
        ("hotel_research",),
        Offer,
        "Recommend the cheapest affordable hotel.",
    ),
    "sightseeing": (
        "Planner",
        ("museum_research",),
        Visit,
        "Recommend a visit during opening hours.",
    ),
    "itinerary": (
        "Writer",
        ("lodging", "sightseeing"),
        Trip,
        "Combine both recommendations into a one-day itinerary.",
    ),
}


def expected(action, data):
    """Domain constraints independent of the agent's narrative."""
    first = next(iter(data.values()))
    if action == "hotel_research":
        return first
    if action == "lodging":
        best = min(
            (x for x in first["offers"] if x["price"] <= first["budget"]),
            key=lambda x: x["price"],
        )
        return {"hotel": best["hotel"], "price": best["price"]}
    return {k: v for item in data.values() for k, v in item.items() if k != "text"}


def mock(action, data):
    facts = expected(action, data)
    if action == "hotel_research":
        return dict(
            facts,
            offers=[dict(x, text="Nightly rate") for x in facts["offers"]],
            text="Compared nightly rates.",
        )
    parts = []
    if "hotel" in facts:
        parts.append("Stay at {hotel} for ${price}.".format(**facts))
    if "museum" in facts:
        parts.append("Visit {museum} during {hours}.".format(**facts))
    return dict(facts, text=" ".join(parts))


async def invoke(action, data, model, client, records):
    role, _, schema, instruction = ACTIONS[action]
    facts = expected(action, data)
    for i in range(3):
        record = {}
        records.append(record)
        try:
            if client is None:
                await asyncio.sleep(0)  # yield to other ready tasks
                raw = json.dumps(mock(action, data))
            else:
                import openai

                try:
                    response = await client.responses.create(
                        model=model,
                        store=False,
                        max_output_tokens=600,
                        instructions=f"You are the {role}. {instruction} Preserve exact names, amounts and hours. Put concise prose in text.",
                        input=json.dumps(data),
                        text={
                            "format": {
                                "type": "json_schema",
                                "name": action,
                                "strict": True,
                                "schema": schema.model_json_schema(),
                            }
                        },
                    )
                except openai.APIError as exc:
                    code = getattr(exc, "status_code", None)
                    reason = f"{type(exc).__name__} (HTTP {code})"
                    record["error"] = reason
                    if i == 2 or (code and code < 500 and code not in (408, 409, 429)):
                        raise RuntimeError(reason) from None
                    await asyncio.sleep(2**i)
                    continue
                record["response"] = response.model_dump(mode="json")
                record["tokens"] = (
                    response.usage.total_tokens if response.usage else None
                )
                raw = response.output_text
            record["raw"] = raw
            result = schema.model_validate_json(raw)
            if not result.text.strip():
                raise ValueError
            actual = result.model_dump(
                exclude={"text": True, "offers": {"__all__": {"text"}}}
            )
            if actual != facts:
                raise ValueError
            return result.model_dump()
        except ValueError:
            record["error"] = "invalid schema or inconsistent facts"
            if i == 2:
                raise RuntimeError(record["error"]) from None
