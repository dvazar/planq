# Quickstart: Your First Task Queue with Redis

In this tutorial, we will build a working PlanQ task queue backed by
Redis Streams. In about ten minutes you will have a worker process
running on your machine, picking up tasks that you publish from a
separate terminal, and printing their results as they arrive.

You will write three files:

- `tasks.py` — the task definitions, shared by the worker and the
  producer.
- `worker.py` — a script that starts a consumer and keeps it running.
- `send.py` — a script that publishes tasks to the queue.

You will need Python 3.12 or newer, Docker, and a terminal.

## Step 1: Create the project

Create an empty directory and a virtual environment:

```bash
mkdir planq-redis-quickstart
cd planq-redis-quickstart
python3.12 -m venv .venv
source .venv/bin/activate
```

Install PlanQ with the Redis extra:

```bash
pip install "planq[redis]"
```

## Step 2: Start Redis

Start a Redis container in the background:

```bash
docker run --rm -d --name planq-redis -p 6379:6379 redis:7-alpine
```

Confirm it is running:

```bash
docker ps --filter name=planq-redis
```

You will see a single container named `planq-redis` listed.

## Step 3: Define a task

Create a file called `tasks.py` with the following contents:

```python
from planq import Planq
from planq.providers.redis import RedisBroker, RedisConsumerConfig

broker = RedisBroker(
    dsn="redis://localhost:6379",
    consumer=RedisConsumerConfig(),
)

app = Planq(broker=broker)


@app.task(name="greet", queue_name="greetings")
async def greet(name: str) -> dict:
    message = f"Hello, {name}!"
    print(f"[worker] {message}")
    return {"message": message}
```

You now have one task, `greet`, bound to a queue called `greetings`.
Both the worker and the producer will import `app` and `greet` from
this single file.

## Step 4: Write the worker

Create a file called `worker.py`:

```python
import asyncio

from planq import ConsumerSettings, PlanqConsumer

from tasks import app


async def main() -> None:
    consumer = PlanqConsumer(
        app,
        settings=ConsumerSettings(concurrency=5),
    )
    await consumer.run("greetings")


if __name__ == "__main__":
    asyncio.run(main())
```

Open a terminal, activate the virtual environment, and start the
worker:

```bash
python worker.py
```

The worker connects to Redis and waits. Leave this terminal open.

## Step 5: Send your first task

Create a second file called `send.py`:

```python
import asyncio

from tasks import app, greet


async def main() -> None:
    async with app.broker:
        msg_id = await greet.send(name="Alice")
        print(f"[producer] sent {msg_id}")


if __name__ == "__main__":
    asyncio.run(main())
```

Open a second terminal, activate the same virtual environment, and
run the producer:

```bash
python send.py
```

The producer prints the message ID that Redis assigned:

```
[producer] sent 1712847600000-0
```

Switch back to the worker terminal. You will see the worker pick up
the task and print the greeting:

```
[worker] Hello, Alice!
```

You just processed your first PlanQ task through Redis.

The worker acknowledges the task and removes its entry from the
stream. A permanent rejection also removes the entry. For a retry,
PlanQ saves the next attempt before removing the original.

## Step 6: Send a batch of tasks

Edit `send.py` and replace the body of `main()` with the following:

```python
async def main() -> None:
    async with app.broker:
        for name in ["Alice", "Bob", "Charlie", "Dana"]:
            msg_id = await greet.send(name=name)
            print(f"[producer] sent {name}: {msg_id}")
```

Run it again:

```bash
python send.py
```

The producer prints four message IDs. In the worker terminal, four
new lines appear almost instantly:

```
[worker] Hello, Alice!
[worker] Hello, Bob!
[worker] Hello, Charlie!
[worker] Hello, Dana!
```

The worker processed all four tasks concurrently because you set
`ConsumerSettings(concurrency=5)` in Step 4.

## Step 7: Shut down cleanly

In the worker terminal, press `Ctrl+C`. The consumer drains any
in-flight messages and exits.

Stop the Redis container:

```bash
docker stop planq-redis
```

## What you built

You installed PlanQ, started a Redis server, defined a task in a
shared `tasks.py` module, ran a worker that listened to the
`greetings` queue, and sent tasks from a separate producer script —
first one, then a batch of four. You watched the worker process each
one and print its result.

## Upgrading an existing Redis queue

Use Redis 6.2 or later and dedicate each stream to one PlanQ queue. Before
upgrading, check `XINFO GROUPS <stream>` for each queue. Stop old workers
before starting new ones. Overlapping releases can create conflicting groups
or leave old deliveries behind. Update all producers and schedulers too,
since an older writer can still trim unread tasks.

- Remove `group_name` from `RedisConsumerConfig`. PlanQ reuses the only
  existing group, preserving its name, cursor and pending deliveries.
  Without a group, it creates `planq` at ID `0` to read existing tasks.
  Multiple groups raise `RedisGroupConflictError`. Resolve ownership before
  retrying. Deleting a group discards its pending delivery state.
- Remove `max_stream_len` from `RedisBroker`. Immediate and delayed
  publications no longer trim the stream. Monitor backlog with
  `get_queue_depth()` and provision memory for unprocessed tasks. PlanQ
  leaves the server's memory and eviction policies unchanged.
- Omit `consumer_name` for an automatically generated hostname, process ID
  and UUID. To resume pending work immediately, keep a stable name unique
  among live workers in the group. With a new name, recovery relies on
  `XAUTOCLAIM` after the idle threshold (five minutes by default).
  Setting `claim_idle_ms=0` disables this recovery path.

Workers use Lua for group setup, maintenance, retries and scheduling.
Allow `EVAL`, `EVALSHA`, `SCRIPT LOAD` and the underlying commands for
the queue keys. Group setup uses `EXISTS`, `XINFO GROUPS` and, when needed,
`XGROUP CREATE`. The worker probes `XACKDEL` with the reserved ID `0-0`
once per connection. Redis 8.2+ supports `XACKDEL ACKED`. If unavailable
or denied by ACL, allow `XACK`, `XDEL`, `MULTI` and `EXEC` for settlement.
An ACL denial logs a warning.

Once per queue per worker connection, PlanQ attempts two cleanup steps
before recovering pending work. A cleanup error logs a warning and the
worker continues.

1. With native support, `XTRIM MAXLEN = 0 ACKED` removes acknowledged
   history. The fallback uses `XPENDING`, `XTRIM MINID` and `XDEL` to
   remove the confirmed prefix. Entries after the oldest pending task
   may remain until a later restart.
2. On Redis 7.2+, `XINFO CONSUMERS` and `XGROUP DELCONSUMER` remove
   other consumers idle for at least 24 hours with no pending work.
   Earlier Redis versions do not reliably distinguish empty polling
   from an abandoned consumer, so PlanQ keeps those records.

### Queue depth

`get_queue_depth()` works on a producer connection. It uses `ZCARD` for
scheduled tasks, `XINFO GROUPS` for in-flight tasks and group lag, and
`XLEN` before the first group exists. On Redis 6.2 or when lag is unknown,
also allow `MULTI`, `EXEC` and `XREVRANGE`. PlanQ subtracts retained
deliveries from the stream length. If the first page of deliveries is
full, it counts unread entries in reverse order, one page at a time.
Polling large queues frequently in this case can increase network traffic.
