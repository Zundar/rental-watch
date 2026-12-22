# Rental Watch

Monitor Airbnb stays in Montevideo, Uruguay. Rental Watch compares search results, stores price history in SQLite and can send digests to a Telegram forum topic. Messages are in Russian. The example starts paused with notifications disabled.

## Try it offline after installing dependencies

Use Linux, Python 3.12 and [uv](https://docs.astral.sh/uv/).

```sh
uv sync --frozen
RENTAL_WATCH_DELIVERY_ENABLED=false uv run --frozen python -m rental_watch.runner --profile profile.example.json --state "$(mktemp -d)" --once
```

This tick uses a new temporary directory. A normal start creates a local database, acquires a worker lock and writes health.json under ~/.local/state/rental-watch. Supply --state DIR to use a different private directory. Keep a separate directory per worker. The state can include travel dates, price preferences, listing history, delivery records and diagnostic files.

## Schedule a search

Copy profile.example.json to profile.json only if you have no existing profile. Edit profile.json, set paused to false and choose your budget, number of guests and schedule. Times are local to America/Montevideo. The rolling example checks consecutive month-long stays from the first of next month. Set rolling_start_date to an ISO date to change the anchor. For fixed dates remove months_ahead and use checkin and checkout instead.

```sh
uv run --frozen python -m rental_watch.runner --profile profile.json
```

Leave the process running. Each tick checks for due jobs. The first daily slot of the example compares unrestricted, private room and entire home results. Later slots use the unrestricted search. A completed search means the available pages were processed. Results can vary between requests and may omit listings. Review the final price and terms on the provider site.

The worker reads the profile at startup. A changed profile creates a new version and resets the comparison cursor. Back up the database before an upgrade. Old observations and completed jobs are pruned on a 30-day schedule.

## Optional Telegram delivery

Create a private .env file from .env.example, set permissions to 0600 and provide your own bot token, numeric chat ID and topic thread ID. Enable delivery explicitly. Keep the file out of Git.

```sh
uv run --frozen --env-file .env python -m rental_watch.runner --profile profile.json
```

The standalone worker sends notifications. Interactive commands require a separate host integration. Delivery uses a durable outbox and keeps uncertain sends for reconciliation.

## Development

```sh
uv run --frozen python -m pytest -q
uv run --frozen ruff check .
uv build --wheel
```

Tests use synthetic data. The Airbnb adapter depends on a pinned revision of [pyairbnb](https://github.com/johnbalvin/pyairbnb). This is an independent project. Check provider permissions before enabling collection. Search behavior and availability depend on upstream changes.
