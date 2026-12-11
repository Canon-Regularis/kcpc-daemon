# KCPC Daemon

KCPC Daemon is the bridge from competition event feeds to KCPC Bot. It consumes CLICS-style feeds, resumes after disconnects, and normalizes and routes Code Court events; Bot delivery is not implemented yet.

## Run locally

Install [uv](https://docs.astral.sh/uv/) and Python 3.13 or later, then:

```sh
cp config.example.yaml config.yaml
uv sync --locked
uv run kcpc-daemon --config config.yaml
```

Check the process with `curl http://127.0.0.1:8080/health`. Send Ctrl-C or SIGTERM for graceful shutdown. Configuration is a YAML mapping; all fields shown in the example have defaults, and unknown fields are rejected. The database directory is created on startup. Keep the SQLite file on persistent storage if its state needs to survive restarts. `/health` reports process liveness, not readiness of future feeds or bot delivery.

## Feeds

Add feeds to the configuration to enable ingestion (the default is no feeds):

```yaml
feeds:
  - id: mock-contest
    url: http://127.0.0.1:9000/event-feed
    read_timeout_seconds: 60
```

Each feed needs a unique, stable `id` and an HTTP(S) URL. The endpoint should stream newline-delimited JSON objects with string `type`, `id` and `token` fields and an object or null `data` field. Empty lines are keepalives. The daemon stores the last validated token in SQLite and reconnects with `since_token` in the query string after a disconnect, read timeout, invalid event, or restart. Retries use exponential backoff up to 60 seconds. An invalid event does not advance the cursor and must be fixed at the source before the feed can progress.

This milestone logs received events and persists their tokens; it does not retain event contents or deliver them to the Bot. Use a mock feed for MVP 1. Delivery and atomic outbox persistence are planned for a later milestone, so these cursors do not provide delivery guarantees.

## Code Court events and routes

Code Court events of type `contests`, `state`, `problems`, `teams`, `submissions`, `judgements`, and `awards` are normalized. Other types are ignored. A normalized event contains `event_id` (a SHA-256 digest of the JSON-encoded pair of feed ID and token), `competition_id` (the feed ID), `source` (`code_court`), `type`, `object_id`, and `data` (the original object or null for deletion). The same feed token produces the same event ID across reconnects; different feeds have distinct IDs. Tokens must uniquely identify changes within a feed.

An optional route selects one community for each competition. An empty or omitted `event_types` list includes all supported types. For example:

```yaml
routes:
  - competition_id: mock-contest
    community: kcpc
    event_types: [submissions, judgements]
```

At this stage the selected community and normalized event ID are logged; events are not yet queued or sent. The community is a logical key, not a Discord channel ID.

## Docker

```sh
docker build -t kcpc-daemon .
docker run --rm -p 8080:8080 -v kcpc-data:/data kcpc-daemon
```

The image listens on all container interfaces and stores SQLite under `/data`. To change settings, mount a YAML file at `/app/config.yaml`; the container runs as UID 10001, which needs write access to the database directory.

## Development

```sh
uv run ruff check .
uv run ruff format --check .
uv run mypy src
uv run pytest
```
