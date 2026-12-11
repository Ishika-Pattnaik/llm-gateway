# LLM Gateway

## Run locally with Docker Compose

From a fresh clone, start the gateway, fake provider, and PostgreSQL:

```sh
docker compose up --build
```

The gateway applies Alembic migrations before starting. Once healthy, it is
available at `http://localhost:8000`; the fake provider is at
`http://localhost:8001`.
If you set `GATEWAY_HOST_PORT` or `FAKE_PROVIDER_HOST_PORT` in `.env`, use
those host ports instead; the provided `.env.example` uses `18000` and `18001`.

The local-only admin token defaults to `local-dev-only-change-me`. Create a
team and API key:

```sh
curl -X POST http://localhost:8000/admin/teams \
  -H 'X-Admin-Token: local-dev-only-change-me' \
  -H 'Content-Type: application/json' \
  -d '{"name":"Example"}'
```

Use the returned `api_key` to send a chat request:

```sh
curl http://localhost:8000/chat \
  -H 'Authorization: Bearer <api_key>' \
  -H 'Content-Type: application/json' \
  -d '{"model":"tutor-fast","messages":[{"role":"user","content":"Hello"}]}'
```

For the example `.env` host port (`18000`), add a route that exposes the
fake provider's repeating failure test model:

```sh
curl -X PUT http://localhost:18000/admin/routes/fake-flaky \
  -H 'X-Admin-Token: local-dev-only-change-me' \
  -H 'Content-Type: application/json' \
  -d '{"targets":[{"provider":"fake","model":"fake-flaky"}]}'
```

The fake model returns HTTP 500 twice, succeeds once, then repeats that cycle.

Routes can contain an ordered `targets` list, and the admin `PUT` endpoint
replaces the full list (the previous bare-list format is still accepted).
Existing route rows are converted to target lists by the latest migration.
Apply it with:

```sh
docker compose exec gateway alembic upgrade head
```

During chat, request errors stop fallback; model and key errors try the next
target; provider errors skip the remaining targets for that provider. A
successful non-streaming response includes the selected target under `target`.

The admin token and database password defaults are for local development only.
Set unique values through environment variables or a local `.env` file for
other environments; never commit real credentials. The Docker build context
excludes `.env` files, and credentials are not copied into the images.

Provider calls use configurable timeouts from `.env`: `CONNECT_TIMEOUT` (5
seconds), `TOTAL_TIMEOUT` (45 seconds), `FIRST_TOKEN_TIMEOUT` (10 seconds), and
`STREAM_IDLE_TIMEOUT` (15 seconds). Retry settings are `MAX_ATTEMPTS` (3),
`BACKOFF_BASE` (0.5 seconds), and `BACKOFF_MAX` (8 seconds).

Stop the services with `docker compose down`. PostgreSQL data is kept in the
`postgres_data` named volume and remains available after `docker compose up`
again. `docker compose down -v` removes that data.
