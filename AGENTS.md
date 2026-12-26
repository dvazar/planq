# Repository Guidelines

## Project Structure

PlanQ is an asynchronous Python task queue built on JSON-RPC 2.0. The
distributable package lives in `src/planq/`. Start with `app.py` for task
registration, `consumer.py` for worker execution, and `broker.py` for the
transport interface. Keep transport-specific logic in `providers/` (memory,
Redis, SQS), parameter handling in `params/`, and Django integration in
`contrib/django/`.

Runnable examples live in `examples/`, tutorials in `docs/tutorial/`, and
logo assets in `docs/images/`. Keep plans and specs local to the worktree.
Do not commit files from `docs/superpowers/`.

## Development and Build Commands

Use Python 3.12+ and uv. Run these commands from the repository root.

- `uv sync --all-extras` installs development, testing, and integration
  dependencies.
- `uv build` creates the wheel and source distribution in `dist/`.
- `uv run --extra dev ruff check src` checks lint rules and import order.
- `uv run --extra dev ruff format --check src` checks formatting. Omit
  `--check` to apply fixes.

For a local demo, change to `examples/redis_quickstart/` and run
`docker compose up -d --wait`. Start `uv run --extra redis python worker.py`,
then run `uv run --extra redis python producer.py` in another terminal
from the same directory. Stop the worker and run `docker compose down`.

## Coding Style and Naming

Use four spaces, double quotes, and an 80-character line limit for Python.
Use `snake_case` for modules and functions and `PascalCase` for classes.
Add type annotations and Google-style docstrings to public APIs. Keep
retry policies on the consumer and use the broker’s delivery count to
track attempts.

## Testing

Place core tests in `tests/test-planq/` and Django tests in
`tests/test-planq-django/`. Name files `test_*.py` and functions `test_*`.
Use pytest-asyncio for async tests and Hypothesis for property-based tests.
Mark tests that require external services with `@pytest.mark.integration`.

Pull requests and pushes to `main` run the full suite on Python 3.12–3.15.
Each job requires 100% line and branch coverage. See
`.github/workflows/ci.yml` for the Python and Redis version pairs.

Run the full suite with Redis and ElasticMQ (SQS) before submitting a PR.
Sync all extras first and keep them installed during the Make target.

```sh
uv sync --frozen --all-extras
docker compose -f tests/docker-compose.yaml up -d --wait
UV_NO_SYNC=1 make test-all-with-coverage
docker compose -f tests/docker-compose.yaml down
```

Check the terminal report or open `htmlcov/index.html` for missed branches.

To reproduce the Redis fallback locally, prefix the Compose startup
command with `REDIS_VERSION=6.2`. Use `REDIS_VERSION=8.2` for `XACKDEL`.
The default is 7.4. Use the shared `redis_endpoint` fixture in integration
tests so CI can assign an isolated port.

The Redis compatibility workflow runs weekly, on demand, and before
publication. It tests every Python and Redis combination listed in
`.github/workflows/compatibility.yml` and checks the minimum and latest
`redis-py` releases separately.

## Commits and Pull Requests

Follow Conventional Commits, for example
`fix: enforce worker event-loop affinity` or
`feat(consumer): add liveness heartbeat`.
Use `!` for breaking changes. In the PR, explain the behavior change,
link related issues, and report which tests and providers you verified.
Include migration steps for breaking changes.
