"""Run the PlanQ consumer worker against Redis.

RedisConsumerConfig enables the delayed-message scheduler and lets
PlanQ choose a unique name for this worker. The producer omits the
config to avoid running a scheduler in the web process.

We reuse the task registry from tasks.py but swap the broker
here before starting the consumer loop.
"""
from __future__ import annotations

import asyncio

from planq import ConsumerSettings, PlanqConsumer
from planq.providers.redis import RedisBroker, RedisConsumerConfig
from tasks import app


async def main() -> None:
    app.broker = RedisBroker(
        dsn="redis://localhost:6379/0",
        consumer=RedisConsumerConfig(),
    )

    consumer = PlanqConsumer(
        app=app,
        settings=ConsumerSettings(concurrency=10, max_retries=3),
    )
    await consumer.run("emails")


if __name__ == "__main__":
    asyncio.run(main())
