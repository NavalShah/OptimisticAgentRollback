import asyncio
import json
import unittest
import uuid
from unittest.mock import patch

from rollback.__main__ import demo, latest, race
from rollback.runtime import Runtime, hotels


class Tests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.r = Runtime(verbose=False)
        self.addCleanup(self.r.db.close)

    async def test_transitive(self):
        r = self.r
        await r.run()
        r.update("hotels", hotels(190))
        self.assertEqual(
            set(r.heads()), {"hotels", "museums", "museum_research", "sightseeing"}
        )
        self.assertEqual(r.historical("itinerary", 1)["hotel"], "Harbor")
        with self.assertRaises(KeyError):
            r.current("itinerary")
        old = r.replay(5)
        self.assertEqual(json.loads(old["raw"])["price"], 110)
        self.assertEqual(len(r.trace()["attempts"]), 5)

    async def test_preserved(self):
        t = await demo(self.r, "selective")
        self.assertEqual(t["heads"]["sightseeing"], 1)
        self.assertEqual(t["heads"]["museum_research"], 1)
        self.assertEqual(t["heads"]["lodging"], 2)
        self.assertEqual(
            [a["action"] for a in t["attempts"][5:]],
            ["hotel_research", "lodging", "itinerary"],
        )
        self.assertTrue(latest(t))
        self.assertEqual(self.r.current("itinerary")["price"], 135)

    async def test_cache(self):
        t = await demo(self.r, "baseline")
        self.assertEqual(t["summary"]["calls"], 10)
        self.assertEqual([a["hit"] for a in t["tools"]], [0, 0, 0, 1])
        with self.assertRaises(ValueError):
            self.r.read_tool(99, "read_hotels", {"city": "Paris"}, {"hotels": 1})
        self.r.update("hotels", hotels(110))
        await self.r.run()
        self.assertFalse(self.r.trace()["tools"][-1]["hit"])

    async def test_race(self):
        t = await asyncio.wait_for(demo(self.r, "race"), 2)
        rejected = [a for a in t["attempts"] if a["status"] == "rejected"]
        self.assertEqual(len(rejected), 1)
        self.assertIsNone(rejected[0]["output"])
        self.assertEqual(json.loads(rejected[0]["calls"][0]["raw"])["hotel"], "Harbor")
        self.assertEqual(
            [a["value"]["hotel"] for a in t["artifacts"] if a["name"] == "itinerary"],
            ["Garden"],
        )

    async def test_burst(self):
        await asyncio.wait_for(race(self.r, [170, 180, 200]), 2)
        t = self.r.trace()
        self.assertEqual(t["heads"]["hotels"], 4)
        self.assertEqual(
            [a["inputs"] for a in t["attempts"] if a["action"] == "hotel_research"],
            [{"hotels": 1}, {"hotels": 4}],
        )
        self.assertTrue(latest(t))
        self.assertEqual(len(t["attempts"]), 8)

    async def test_commit_rechecks_version(self):
        r = self.r
        await r.run()
        r.prepare("old")
        r.update("hotels", hotels(190))
        await r.run()
        # Simulate missing the eager invalidation to exercise commit independently.
        with r.transaction():
            r.sql("UPDATE outbox SET status='pending'")
        self.assertFalse(r.commit("old"))

    async def test_pending(self):
        r = self.r
        await r.run()
        r.prepare("pending")
        r.update("hotels", hotels(190))
        self.assertEqual(r.trace()["outbox"][0]["status"], "invalid")
        self.assertFalse(r.commit("pending"))
        await r.run()
        with self.assertRaises(ValueError):
            r.prepare("pending")

    async def test_committed(self):
        r = self.r
        await r.run()
        r.prepare("send")
        r.prepare("send")
        self.assertTrue(r.commit("send"))
        original = r.trace()["outbox"]
        self.assertTrue(r.commit("send"))
        r.update("hotels", hotels(190))
        self.assertEqual(r.trace()["outbox"], original)
        self.assertEqual(r.trace()["corrections"][0]["key"], "send")
        await r.run()
        r.prepare("fix", "send")
        self.assertTrue(r.commit("fix"))
        self.assertEqual(len(r.trace()["outbox"]), 2)

    async def test_failure(self):
        with (
            patch("rollback.agents.mock", return_value={}),
            self.assertRaisesRegex(RuntimeError, "invalid schema"),
        ):
            await asyncio.wait_for(self.r.run(), 2)
        for attempt in self.r.trace()["attempts"]:
            self.assertEqual(attempt["status"], "failed")
            self.assertEqual(len(attempt["calls"]), 3)
        await self.r.run()
        self.assertTrue(latest(self.r.trace()))

    async def test_sdk_offline(self):
        import httpx
        from openai import AsyncOpenAI

        from rollback.agents import mock

        def respond(request):
            body = json.loads(request.content)
            fmt = body["text"]["format"]
            self.assertTrue(fmt["strict"])
            data = json.loads(body["input"])
            result = mock(fmt["name"], data)
            return httpx.Response(
                200,
                json={
                    "id": "resp_test",
                    "object": "response",
                    "status": "completed",
                    "output": [
                        {
                            "type": "message",
                            "role": "assistant",
                            "content": [
                                {
                                    "type": "output_text",
                                    "text": json.dumps(result),
                                    "annotations": [],
                                }
                            ],
                        }
                    ],
                },
            )

        async with AsyncOpenAI(
            api_key=uuid.uuid4().hex,
            http_client=httpx.AsyncClient(transport=httpx.MockTransport(respond)),
        ) as client:
            # Avoid worker thread creation for SDK telemetry in restricted test runners.
            client._platform = "Linux"
            r = Runtime(verbose=False, client=client, model="offline")
            self.addCleanup(r.db.close)
            await r.run()
            self.assertTrue(latest(r.trace()))
            self.assertEqual(r.replay(5)["response"]["id"], "resp_test")
