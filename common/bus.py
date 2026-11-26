"""Message bus used by every mock service.

Two implementations with the same interface:
  * KafkaBus  - aiokafka; runs in docker compose (and later against the real OET Kafka)
  * MemoryBus - in-process; for tests without a broker

Request/reply follows the OET pattern from the Fraunhofer slides: the caller puts
`reply_topic` and `correlation_id` in the message and the service answers on that
topic. Each client has one fixed reply topic (Reply.<client_id>) and matches answers
by correlation_id.
"""
from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections import defaultdict
from typing import AsyncIterator, Iterable


class Bus:
    def __init__(self, client_id: str | None = None) -> None:
        self.client_id = client_id or os.environ.get("SERVICE_NAME", "client") + "-" + uuid.uuid4().hex[:6]
        self.reply_topic = f"Reply.{self.client_id}"
        self._pending: dict[str, asyncio.Future] = {}
        self._reply_task: asyncio.Task | None = None

    # --- to implement ---------------------------------------------------------
    async def start(self) -> None: ...
    async def stop(self) -> None:
        if self._reply_task:
            self._reply_task.cancel()
    async def publish(self, topic: str, msg: dict, key: str | None = None) -> None: ...
    def subscribe(self, topics: Iterable[str], group: str) -> AsyncIterator[tuple[str, dict]]: ...
    async def _reply_stream(self) -> AsyncIterator[tuple[str, dict]]:
        return self.subscribe([self.reply_topic], group=self.client_id)

    # --- request/reply --------------------------------------------------------
    async def _listen_replies(self, ready: asyncio.Event) -> None:
        stream = await self._reply_stream()
        ready.set()
        async for _, msg in stream:
            fut = self._pending.pop(msg.get("correlation_id"), None)
            if fut and not fut.done():
                fut.set_result(msg)

    async def request(self, topic: str, msg: dict, timeout: float = 30.0) -> dict:
        if self._reply_task is None:
            ready = asyncio.Event()
            self._reply_task = asyncio.create_task(self._listen_replies(ready))
            await ready.wait()
        cid = str(uuid.uuid4())
        fut = asyncio.get_running_loop().create_future()
        self._pending[cid] = fut
        await self.publish(topic, {**msg, "reply_topic": self.reply_topic, "correlation_id": cid})
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            self._pending.pop(cid, None)

    async def reply(self, request: dict, payload: dict) -> None:
        if request.get("reply_topic"):
            await self.publish(request["reply_topic"],
                               {**payload, "correlation_id": request.get("correlation_id")})


class MemoryBus(Bus):
    """Every subscriber gets every message published after it subscribed."""

    def __init__(self, client_id: str | None = None) -> None:
        super().__init__(client_id)
        self._queues: dict[str, list[asyncio.Queue]] = defaultdict(list)

    def child(self, client_id: str) -> "MemoryBus":
        """Another client on the same in-memory broker (one per service in tests)."""
        c = MemoryBus(client_id)
        c._queues = self._queues
        return c

    async def publish(self, topic, msg, key=None):
        for q in list(self._queues[topic]):
            q.put_nowait((topic, json.loads(json.dumps(msg))))  # copy, like serialisation

    def _register(self, topics):
        q: asyncio.Queue = asyncio.Queue()
        for t in topics:
            self._queues[t].append(q)
        return q

    async def _drain(self, q, topics):
        try:
            while True:
                yield await q.get()
        finally:
            for t in topics:
                self._queues[t].remove(q)

    def subscribe(self, topics, group):
        topics = list(topics)
        return self._drain(self._register(topics), topics)  # registered immediately


class KafkaBus(Bus):
    def __init__(self, bootstrap: str | None = None, client_id: str | None = None) -> None:
        super().__init__(client_id)
        self.bootstrap = bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "kafka-1:9092")
        self._producer = None

    async def start(self):
        from aiokafka import AIOKafkaProducer
        for attempt in range(60):  # broker may still be starting
            try:
                self._producer = AIOKafkaProducer(
                    bootstrap_servers=self.bootstrap,
                    value_serializer=lambda v: json.dumps(v).encode())
                await self._producer.start()
                return
            except Exception as e:  # noqa: BLE001
                print(f"[bus] kafka not ready ({e}), retry {attempt + 1}/60", flush=True)
                await asyncio.sleep(2)
        raise RuntimeError("Kafka not reachable at " + self.bootstrap)

    async def stop(self):
        await super().stop()
        if self._producer:
            await self._producer.stop()

    async def publish(self, topic, msg, key=None):
        await self._producer.send_and_wait(topic, msg, key=key.encode() if key else None)

    async def subscribe(self, topics, group):
        from aiokafka import AIOKafkaConsumer
        consumer = AIOKafkaConsumer(
            *topics, bootstrap_servers=self.bootstrap, group_id=group,
            auto_offset_reset="latest",
            value_deserializer=lambda b: json.loads(b.decode()))
        await consumer.start()
        try:
            async for rec in consumer:
                yield rec.topic, rec.value
        finally:
            await consumer.stop()

    async def _reply_stream(self):
        """Reply topic: create it, assign partition 0 directly and seek to the end,
        so no reply can arrive before we are listening (no group rebalance wait)."""
        from aiokafka import AIOKafkaConsumer, TopicPartition
        from aiokafka.admin import AIOKafkaAdminClient, NewTopic
        admin = AIOKafkaAdminClient(bootstrap_servers=self.bootstrap)
        await admin.start()
        try:
            await admin.create_topics([NewTopic(self.reply_topic, 1, 1)])
        except Exception:  # noqa: BLE001  (already exists)
            pass
        finally:
            await admin.close()
        consumer = AIOKafkaConsumer(bootstrap_servers=self.bootstrap,
                                    value_deserializer=lambda b: json.loads(b.decode()))
        await consumer.start()
        tp = TopicPartition(self.reply_topic, 0)
        consumer.assign([tp])
        await consumer.seek_to_end(tp)
        await consumer.position(tp)

        async def stream():
            try:
                async for rec in consumer:
                    yield rec.topic, rec.value
            finally:
                await consumer.stop()
        return stream()


def make_bus(client_id: str | None = None) -> Bus:
    if os.environ.get("BUS", "kafka") == "memory":
        return MemoryBus(client_id)
    return KafkaBus(client_id=client_id)
