<img src="assets/readme/montevideo.svg" width="100%" alt="Rental Watch in Montevideo. Example monthly price drop from $980 to $920 for the same stay.">

# Rental Watch

Track **Airbnb monthly prices in Montevideo** for the dates you care about. Rental Watch keeps a local SQLite history and can send new matches and price drops to a Telegram forum topic. Messages are in Russian.

For example, if the same stay drops from **$980 to $920 per month**, you can see the $60 change without repeating the search by hand. Check the final price and fees on Airbnb before booking.

## Try a paused run

Use Linux, Python 3.12 and [uv](https://docs.astral.sh/uv/). From the repository root, install the dependencies and run one cycle in a fresh directory.

```sh
uv sync --frozen
demo=$(mktemp -d)
RENTAL_WATCH_DELIVERY_ENABLED=false uv run --frozen \
  python -m rental_watch.runner --once \
  --profile profile.example.json --state "$demo"
```

The [example profile](profile.example.json) starts paused. This creates a database and writes `health.json` without contacting Airbnb or Telegram. Expect this output.

```json
{"event": "rental.tick", "level": "ok", "profiles": {"temporary": "paused"}}
```

## Schedule a search

Copy `profile.example.json` to `profile.json` if you don't already have one. Set `paused` to `false`, then adjust the example settings.
Set `show_airbnb_comparison` to `true` to receive a separate morning report. It defaults to `false` and does not affect searches or listing alerts. For complete comparisons the report counts D/E additions absent from scheduled C results for the same dates and guest count during the preceding seven days, using available history.


- **Schedule** · At 09:00 in Montevideo, the worker compares unrestricted, private room and entire home searches. At 17:00, it runs only the unrestricted search.
- **Dates** · `months_ahead` is set to 2 for two consecutive monthly stays starting on the first of next month.
- **Budget** · The example uses one guest and a monthly limit of US$1,200. Set `guests` and `budget_usd` to your own values.

For a different start day, set `rolling_start_date` to a date in `YYYY-MM-DD` format. For one fixed stay, remove `months_ahead` and `rolling_start_date`, then set `checkin` and `checkout`.

```sh
uv run --frozen python -m rental_watch.runner \
  --profile profile.json
```

Leave the worker running. It checks for scheduled jobs every 30 seconds. Restart it after editing the profile. Changing the profile creates a new version and resets the comparison baseline.

## Send alerts to Telegram

Create a private `.env` from [the template](.env.example) with permissions `0600`. Fill in your bot token, numeric chat ID and topic thread ID. Set `RENTAL_WATCH_DELIVERY_ENABLED=true`, then restart the worker with the file loaded.

```sh
uv run --frozen --env-file .env python -m rental_watch.runner \
  --profile profile.json
```

The worker records delivery attempts in SQLite and keeps uncertain sends for reconciliation. Interactive commands require a separate host integration.

## Data and limits

- **Storage.** Each worker needs its own private directory. The default is `~/.local/state/rental-watch`. Override it with `--state DIR`. Keep profiles, credentials, history and diagnostic files out of Git.
- **Retention.** Back up SQLite before upgrades. The worker prunes old observations and completed jobs daily using a 30-day cutoff.
- **Coverage.** A completed search can still miss listings. Results depend on Airbnb and the pinned [pyairbnb](https://github.com/johnbalvin/pyairbnb) revision. Check provider permissions before enabling collection.

## Development

Run the tests with synthetic data, check the code and build a wheel.

```sh
uv run --frozen python -m pytest -q
uv run --frozen ruff check .
uv build --wheel
```
