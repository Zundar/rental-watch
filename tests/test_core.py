from __future__ import annotations

import sqlite3
import json
import stat
from datetime import date
from decimal import Decimal
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import pytest


from rental_watch.core import MIGRATIONS
from rental_watch import RentalStore, ingest_pages, qualify_monthly_total, run_worker


def synthetic_listing(index: int, *, amount: str | None = "850.00") -> dict:
    listing_id = "9007199254740993" if index == 0 else str(10**19 + index)
    return {
        "source": "synthetic-airbnb",
        "listing_id": listing_id,
        "property_type": "entire_home_apt" if index < 80 else "type_unknown" if index < 100 else "room",
        "original_url": f"https://example.invalid/listings/{listing_id}",
        "canonical_url": f"https://example.invalid/listings/{listing_id}",
        "title": "Synthetic public listing title",
        "host": {"email": "private@example.invalid"},
        "images": ["https://example.invalid/private.jpg"],
        "attributes": {"bedrooms": 1, "accommodates": 2, "ignored": "drop"},
        "price": {
            "quote_amount": amount,
            "quote_kind": "monthly" if amount is not None else "unknown",
            "quote_currency": "USD" if amount is not None else None,
            "monthly_total_amount": amount,
            "monthly_total_currency": "USD" if amount is not None else None,
            "stay_total_amount": "2610.00" if amount is not None else None,
            "stay_total_currency": "USD" if amount is not None else None,
            "extra_fees_known": True if amount is not None else None,
            "total_complete": True if amount is not None else None,
            "price_breakdown": {"fees": [{"kind": "synthetic", "amount": "0"}], "raw": "discard"},
            "provenance": "synthetic fixture",
        },
    }


def fixture_pages() -> list[list[dict]]:
    unique = [synthetic_listing(i, amount="1200.00" if i == 80 else "850.00" if i != 81 else None) for i in range(109)]
    return [unique[:40], unique[40:80], unique[80:109] + unique[:11], unique[:23]]


def initialized_store(tmp_path: Path) -> RentalStore:
    store = RentalStore(tmp_path / "rental.sqlite3")
    store.migrate()
    store.migrate()
    version = store.save_profile("montevideo", {"guests": 2}, now="2026-10-08T10:00:00Z")
    store.start_run("fixture-run", "montevideo", version, now="2026-10-08T10:01:00Z")
    return store


def test_four_page_fixture_keeps_all_string_ids_and_only_one_quote_per_run(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    result = ingest_pages(
        store, run_id="fixture-run", source="synthetic-airbnb", pages=fixture_pages(),
        profile_id="montevideo", profile_version=1, checkin="2026-12-01", checkout="2026-12-31", guests=2,
        api_requests=4, coverage_status="complete", now="2026-10-08T10:02:00Z",
    )
    assert (result["status"], result["pages_seen"], result["received_count"], result["unique_count"], result["deduped_count"]) == ("complete", 4, 143, 109, 34)
    assert store.finish_run("fixture-run", ["synthetic-airbnb"], now="2026-10-08T10:03:00Z") == "complete"
    assert store.listing_count() == 109
    assert len(store.observations("fixture-run")) == 109
    with store.connect() as conn:
        row = conn.execute("SELECT listing_id,property_type,monthly_total_amount FROM listings JOIN listing_observations USING(source,listing_id) WHERE listing_id='9007199254740993'").fetchone()
        assert row[0] == "9007199254740993"
        assert conn.execute("SELECT property_type FROM listings WHERE listing_id=?", (str(10**19 + 81),)).fetchone()[0] == "type_unknown"
        assert conn.execute("SELECT COUNT(*) FROM listings WHERE property_type='room'").fetchone()[0] == 9
        persisted = " ".join(str(value) for value in conn.execute("SELECT * FROM listings").fetchone())
        assert "Synthetic public listing title" in persisted
        assert "private@example.invalid" not in persisted and "private.jpg" not in persisted
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert stat.S_IMODE((tmp_path / "rental.sqlite3").stat().st_mode) == 0o600


def test_same_run_replay_is_idempotent_but_later_run_keeps_a_new_price_observation(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    pages = [[synthetic_listing(0, amount="930.24")]]
    kwargs = dict(source="synthetic-airbnb", pages=pages, profile_id="montevideo", profile_version=1, checkin="2026-12-01", checkout="2026-12-31", guests=2)
    ingest_pages(store, run_id="fixture-run", now="2026-10-08T10:02:00Z", **kwargs)
    ingest_pages(store, run_id="fixture-run", now="2026-10-08T10:03:00Z", **kwargs)
    assert len(store.observations("fixture-run")) == 1
    with store.connect() as conn:
        seen = conn.execute("SELECT first_seen_at_utc,last_seen_at_utc FROM listings WHERE listing_id=?", ("9007199254740993",)).fetchone()
        observed = store.observations("fixture-run")[0]["observed_at_utc"]
        assert seen[0] == observed and seen[1] > seen[0]
    store.finish_run("fixture-run", ["synthetic-airbnb"], now="2026-10-08T10:03:30Z")
    store.start_run("fixture-run-2", "montevideo", 1, now="2026-10-09T10:01:00Z")
    ingest_pages(store, run_id="fixture-run-2", now="2026-10-09T10:02:00Z", pages=[[synthetic_listing(0, amount="929.95")]], **{k: v for k, v in kwargs.items() if k != "pages"})
    store.finish_run("fixture-run-2", ["synthetic-airbnb"], now="2026-10-09T10:03:00Z")
    assert [row["monthly_total_amount"] for run in ("fixture-run", "fixture-run-2") for row in store.observations(run)] == ["930.24", "929.95"]
    store.save_profile("montevideo", {"guests": 3}, now="2026-10-10T10:00:00Z")
    store.start_run("fixture-run-3", "montevideo", 2, now="2026-10-10T10:01:00Z")
    ingest_pages(
        store, run_id="fixture-run-3", source="synthetic-airbnb", pages=[[synthetic_listing(0, amount="929.95")]],
        profile_id="montevideo", profile_version=2, checkin="2027-01-01", checkout="2027-01-31", guests=3,
        now="2026-10-10T10:02:00Z",
    )
    store.finish_run("fixture-run-3", ["synthetic-airbnb"], now="2026-10-10T10:03:00Z")
    observation = store.observations("fixture-run-3")[0]
    assert (observation["profile_version"], observation["checkin"], observation["guests"], observation["monthly_total_amount"]) == (2, "2027-01-01", 3, "929.95")


def test_null_stay_identity_is_idempotent_too(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    for _ in range(2):
        ingest_pages(store, run_id="fixture-run", source="synthetic-airbnb", pages=[[synthetic_listing(0)]], profile_id="montevideo", profile_version=1)
    assert len(store.observations("fixture-run")) == 1


def test_profiles_and_listing_urls_reject_secrets(tmp_path: Path) -> None:
    store = RentalStore(tmp_path / "rental.sqlite3")
    store.migrate()
    try:
        store.save_profile("montevideo", {"telegram_bot_token": "secret"})
    except ValueError as exc:
        assert "credentials" in str(exc)
    else:
        raise AssertionError("profile credentials must not be persisted")
    store.save_profile("montevideo", {"guests": 2})
    store.start_run("fixture-run", "montevideo", 1)
    listing = synthetic_listing(0)
    listing["canonical_url"] += "?session_token=secret"
    result = ingest_pages(store, run_id="fixture-run", source="synthetic-airbnb", pages=[[listing]], profile_id="montevideo", profile_version=1)
    assert result["status"] == "failed"


def test_partial_source_failure_keeps_prior_page_without_marking_market_empty(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)

    def pages():
        yield [synthetic_listing(0)]
        raise RuntimeError("synthetic provider failure")

    result = ingest_pages(store, run_id="fixture-run", source="synthetic-airbnb", pages=pages(), profile_id="montevideo", profile_version=1)
    assert result["status"] == "partial"
    assert store.listing_count() == 1
    assert len(store.observations("fixture-run")) == 1
    assert result["stop_reason"] == "RuntimeError"


def test_failed_first_page_does_not_count_unpersisted_listings(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    invalid = synthetic_listing(0)
    invalid["canonical_url"] += "?session_token=secret"

    result = ingest_pages(
        store, run_id="fixture-run", source="synthetic-airbnb", pages=[[invalid]],
        profile_id="montevideo", profile_version=1,
    )

    assert result["status"] == "failed"
    assert (result["pages_seen"], result["received_count"], result["unique_count"], result["deduped_count"]) == (0, 0, 0, 0)
    assert store.listing_count() == 0
    assert store.observations("fixture-run") == []


def test_failed_later_page_counts_only_committed_pages(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    invalid = synthetic_listing(1)
    invalid["canonical_url"] += "?session_token=secret"

    result = ingest_pages(
        store, run_id="fixture-run", source="synthetic-airbnb", pages=[[synthetic_listing(0)], [invalid]],
        profile_id="montevideo", profile_version=1,
    )

    assert result["status"] == "partial"
    assert (result["pages_seen"], result["received_count"], result["unique_count"], result["deduped_count"]) == (1, 1, 1, 0)
    assert store.listing_count() == 1
    assert [row["listing_id"] for row in store.observations("fixture-run")] == [synthetic_listing(0)["listing_id"]]


def test_sql_rollback_does_not_count_or_lose_prior_committed_pages(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    rolled_back = [synthetic_listing(1), synthetic_listing(2)]
    with store.transaction() as conn:
        conn.execute(
            f"CREATE TRIGGER reject_observation BEFORE INSERT ON listing_observations "
            f"WHEN NEW.listing_id='{rolled_back[1]['listing_id']}' "
            "BEGIN SELECT RAISE(ABORT, 'synthetic constraint failure'); END"
        )

    with pytest.raises(sqlite3.IntegrityError, match="synthetic constraint failure"):
        ingest_pages(
            store, run_id="fixture-run", source="synthetic-airbnb",
            pages=[[synthetic_listing(0)], rolled_back], profile_id="montevideo", profile_version=1,
        )

    first_id = synthetic_listing(0)["listing_id"]
    result = store.coverage("fixture-run", "synthetic-airbnb")
    assert result["status"] == "failed" and result["stop_reason"] == "IntegrityError"
    assert (result["pages_seen"], result["received_count"], result["unique_count"], result["deduped_count"]) == (1, 1, 1, 0)
    assert store.listing_count() == 1
    assert [row["listing_id"] for row in store.observations("fixture-run")] == [first_id]
    assert store.coverage("fixture-run", "synthetic-airbnb")["unique_count"] == 1


def test_caps_and_pre_page_failures_are_not_complete_or_empty_successes(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    capped = ingest_pages(
        store, run_id="fixture-run", source="synthetic-airbnb", pages=[[synthetic_listing(0)]],
        profile_id="montevideo", profile_version=1, coverage_status="partial", stop_reason="result_cap",
    )
    assert capped["status"] == "partial" and capped["stop_reason"] == "result_cap"
    assert capped["last_success_at_utc"] is None and capped["received_count"] == 1
    store.start_run("failed-run", "montevideo", 1)

    def forbidden():
        raise RuntimeError("HTTP 429")
        yield []

    failed = ingest_pages(store, run_id="failed-run", source="synthetic-airbnb", pages=forbidden(), profile_id="montevideo", profile_version=1)
    assert failed["status"] == "failed" and failed["received_count"] == 0
    assert store.finish_run("failed-run", ["synthetic-airbnb"]) == "failed"


def test_missing_expected_source_prevents_complete_run(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    ingest_pages(
        store, run_id="fixture-run", source="synthetic-airbnb", pages=[[synthetic_listing(0)]],
        profile_id="montevideo", profile_version=1, coverage_status="complete",
    )
    assert store.finish_run("fixture-run", ["synthetic-airbnb", "another-source"]) == "partial"


def test_budget_filter_fails_closed_for_unknowns_over_budget_stale_and_non_mastercard_fx(tmp_path: Path) -> None:
    db_path = tmp_path / "mc_rates.sqlite3"
    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE mastercard_rates(fx_date TEXT,base_currency TEXT,quote_currency TEXT,conversion_rate TEXT,api_mode TEXT,source_url TEXT)")
        conn.executemany("INSERT INTO mastercard_rates VALUES(?,?,?,?,?,?)", [
            ("2026-10-07", "USD", "BRL", "5", "public_chromedp", "https://www.mastercard.com/rates"),
            ("2026-10-08", "USD", "ARS", "1000", "frankfurter", "https://api.frankfurter.dev/rates"),
        ])
    assert qualify_monthly_total(None, "USD", fees_known=None, total_complete=None)[0] == "needs_clarification"
    assert qualify_monthly_total("1200", "USD", fees_known=1, total_complete=1)[0] == "over_budget"
    assert qualify_monthly_total("6000", "BRL", fees_known=1, total_complete=1, mastercard_db=db_path, as_of=date(2026, 10, 8)) == ("over_budget", Decimal("1200"))
    assert qualify_monthly_total("1000", "BRL", fees_known=1, total_complete=1, mastercard_db=db_path, as_of=date(2026, 10, 8))[0] == "qualified"
    assert qualify_monthly_total("1000", "ARS", fees_known=1, total_complete=1, mastercard_db=db_path, as_of=date(2026, 10, 8))[0] == "needs_clarification"
    assert qualify_monthly_total("1000", "UYU", fees_known=1, total_complete=1, mastercard_db=db_path, as_of=date(2026, 10, 8))[0] == "needs_clarification"
    assert qualify_monthly_total("1000", "BRL", fees_known=1, total_complete=1, mastercard_db=db_path, as_of=date(2026, 10, 20))[0] == "needs_clarification"


def test_durable_job_and_outbox_dedupe_profile_guard_and_ambiguous_state(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    assert store.enqueue_job("daily:2026-10-08", "search", {"profile": "montevideo"}, now="2026-10-08T10:00:00Z")
    assert not store.enqueue_job("daily:2026-10-08", "search", {"profile": "montevideo"}, now="2026-10-08T10:00:00Z")
    claimed = store.claim_job(now="2026-10-08T10:01:00Z")
    assert claimed and claimed["attempts"] == 1
    assert store.claim_job(now="2026-10-08T10:02:00Z") is None
    store.finish_job(claimed["job_id"], claimed["lease_token"], now="2026-10-08T10:02:00Z")

    key = store.enqueue_delivery("montevideo", 1, {"message": "synthetic"}, batch_key="fixture-run", now="2026-10-08T10:02:00Z")
    assert key == store.enqueue_delivery("montevideo", 1, {"message": "synthetic"}, batch_key="fixture-run", now="2026-10-08T10:02:00Z")
    assert store.save_profile("montevideo", {"guests": 3}, now="2026-10-08T10:03:00Z") == 2
    assert store.claim_delivery(now="2026-10-08T10:04:00Z") is None
    with store.connect() as conn:
        assert tuple(conn.execute("SELECT state,last_error FROM delivery_outbox WHERE message_key=?", (key,)).fetchone()) == ("cancelled", "stale_profile_version")

    key2 = store.enqueue_delivery("montevideo", 2, {"message": "synthetic"}, batch_key="fixture-run-2", now="2026-10-08T10:04:00Z")
    claimed_delivery = store.claim_delivery(now="2026-10-08T10:05:00Z")
    assert claimed_delivery and claimed_delivery["message_key"] == key2
    assert store.delivery_is_current(key2, claimed_delivery["lease_token"], now="2026-10-08T10:05:30Z")
    store.finish_delivery(key2, claimed_delivery["lease_token"], "ambiguous", error="telegram_timeout", now="2026-10-08T10:06:00Z")
    assert store.claim_delivery(now="2026-10-08T10:07:00Z") is None

    key3 = store.enqueue_delivery("montevideo", 2, {"message": "synthetic"}, batch_key="fixture-run-3", now="2026-10-08T10:08:00Z")
    claimed3 = store.claim_delivery(now="2026-10-08T10:09:00Z")
    assert claimed3["message_key"] == key3
    store.save_profile("montevideo", {"guests": 4}, now="2026-10-08T10:09:30Z")
    assert not store.delivery_is_current(key3, claimed3["lease_token"], now="2026-10-08T10:09:45Z")

    key4 = store.enqueue_delivery("montevideo", 3, {"message": "synthetic"}, batch_key="fixture-run-4", now="2026-10-08T10:10:00Z")
    claimed4 = store.claim_delivery(now="2026-10-08T10:10:00Z", lease_seconds=1)
    assert claimed4["message_key"] == key4
    assert not store.delivery_is_current(key4, claimed4["lease_token"], now="2026-10-08T10:10:02Z")
    store.finish_delivery(key4, claimed4["lease_token"], "delivered", now="2026-10-08T10:10:02Z")
    with store.connect() as conn:
        assert conn.execute("SELECT state FROM delivery_outbox WHERE message_key=?", (key4,)).fetchone()[0] == "ambiguous"


@pytest.mark.parametrize("kind", ["control", "airbnb_details"])
def test_old_job_lease_owner_cannot_finish_reclaimed_job(tmp_path: Path, kind: str) -> None:
    store = initialized_store(tmp_path)
    store.enqueue_job("lease-job", kind, {}, now="2026-10-08T10:00:00Z")
    first = store.claim_job(now="2026-10-08T10:01:00Z", lease_seconds=1)
    second = store.claim_job(now="2026-10-08T10:01:02Z", lease_seconds=60)
    assert first and second and first["lease_token"] != second["lease_token"]
    store.finish_job(first["job_id"], first["lease_token"], error="stale_worker", retry_after="2026-10-08T10:02:00Z", now="2026-10-08T10:01:03Z")
    with store.connect() as conn:
        row = conn.execute("SELECT state,lease_token,last_error FROM jobs WHERE job_id=?", (first["job_id"],)).fetchone()
        assert tuple(row) == ("leased", second["lease_token"], None)
    store.finish_job(second["job_id"], second["lease_token"], now="2026-10-08T10:01:04Z")


@pytest.mark.parametrize("elapsed", [299, 300, 301])
def test_search_expiry_settles_all_leases_before_claiming_pending(tmp_path: Path, elapsed: int) -> None:
    from datetime import UTC, datetime, timedelta

    store = initialized_store(tmp_path)
    start = datetime(2026, 10, 8, 10, tzinfo=UTC)
    leases = []
    for index in range(2):
        store.enqueue_job(f"expired-{index}", "search", {}, now=start.isoformat())
        leases.append(store.claim_job(kind="search", now=start.isoformat()))
    store.enqueue_job("new-explicit", "search", {}, now=start.isoformat())
    store.save_profile("montevideo", {"guests": 3}, now=start.isoformat())
    stamp = (start + timedelta(seconds=elapsed)).isoformat()
    pending = store.claim_job(kind="search", now=stamp)
    assert pending["job_key"] == "new-explicit" and pending["attempts"] == 1
    for lease in leases:
        store.finish_job(lease["job_id"], "wrong-token", now=stamp)
        with store.connect() as conn:
            row = conn.execute("SELECT state,last_error,attempts,lease_until_utc,lease_token FROM jobs WHERE job_id=?",
                               (lease["job_id"],)).fetchone()
        if elapsed < 300:
            assert tuple(row) == ("leased", None, 1, lease["lease_until_utc"], lease["lease_token"])
            store.finish_job(lease["job_id"], lease["lease_token"], now=stamp)
        else:
            assert tuple(row) == ("failed", "search_lease_expired", 1, None, None)
            store.finish_job(lease["job_id"], lease["lease_token"], now=stamp)
            assert store.claim_job(kind="search", now=stamp) is None


def test_concurrent_ticks_claim_distinct_jobs(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    for index in range(2):
        store.enqueue_job(f"job-{index}", "search", {"index": index}, now="2026-10-08T10:00:00Z")
    with ThreadPoolExecutor(max_workers=2) as executor:
        claims = list(executor.map(lambda _: store.claim_job(now="2026-10-08T10:01:00Z"), range(2)))
    assert all(claims)
    assert len({claim["job_id"] for claim in claims if claim}) == 2


def test_worker_filters_only_after_ingest_and_builds_durable_no_send_digest(tmp_path: Path) -> None:
    store = RentalStore(tmp_path / "rental.sqlite3")
    store.migrate()
    store.save_profile("montevideo", {"guests": 2, "budget_usd": "1000"}, now="2026-10-08T10:00:00Z")
    rows = [synthetic_listing(0, amount="850"), synthetic_listing(1, amount="1200"), synthetic_listing(2, amount=None), synthetic_listing(90, amount="500")]
    result = run_worker(
        store, run_id="worker-run", profile_id="montevideo", profile_version=1, expected_sources=["synthetic-airbnb"],
        source_batches=[{"source": "synthetic-airbnb", "pages": [rows], "api_requests": 1, "coverage_status": "complete"}], now="2026-10-08T10:01:00Z",
    )
    assert store.listing_count() == 4
    assert len(result["payload"]["qualified"]) == 1
    assert result["payload"]["qualified"][0]["listing_id"] == "9007199254740993"
    assert len(result["payload"]["needs_clarification"]) == 2
    with store.connect() as conn:
        outbox = conn.execute("SELECT state,payload_json FROM delivery_outbox WHERE message_key=?", (result["message_key"],)).fetchone()
        assert outbox[0] == "pending"
        assert "host" not in outbox[1] and "private title" not in outbox[1]
        payload = json.loads(outbox[1])
        assert payload["qualified"][0]["stay_total_amount"] == "2610.00"
        assert payload["qualified"][0]["quote_currency"] == "USD"
    assert payload == result["payload"]
    assert payload["qualified"][0]["monthly_total_usd"] == "850"
    assert "stay_total_usd" not in payload["qualified"][0]
    for item in payload["needs_clarification"]:
        assert "monthly_total_usd" not in item and "stay_total_usd" not in item


def test_worker_uses_confirmed_full_period_total_for_dated_stays(tmp_path: Path) -> None:
    store = RentalStore(tmp_path / "rental.sqlite3")
    store.migrate()
    store.save_profile("montevideo", {
        "checkin": "2026-12-01", "checkout": "2026-12-04", "guests": 2, "budget_usd": "1000",
    }, now="2026-10-08T10:00:00Z")
    over_budget, missing_total, within_budget, unknown_fees, unknown_fx, unknown_type = [
        synthetic_listing(index) for index in range(6)
    ]
    dated_totals = (
        (over_budget, "2610.00"), (within_budget, "930.24"), (unknown_fees, "930.24"),
        (unknown_fx, "500.00"), (unknown_type, "500.00"),
    )
    for listing, stay_total in dated_totals:
        listing["price"].update(quote_kind="full_period", stay_total_amount=stay_total, stay_total_currency="USD")
    missing_total["price"].update(quote_kind="full_period", stay_total_amount=None, stay_total_currency=None)
    unknown_fees["price"]["extra_fees_known"] = False
    unknown_fx["price"]["stay_total_currency"] = "UYU"
    unknown_type["property_type"] = "type_unknown"

    result = run_worker(
        store, run_id="dated-run", profile_id="montevideo", profile_version=1,
        expected_sources=["synthetic-airbnb"],
        source_batches=[{"source": "synthetic-airbnb", "pages": [[
            over_budget, missing_total, within_budget, unknown_fees, unknown_fx, unknown_type,
        ]], "coverage_status": "complete"}], now="2026-10-08T10:01:00Z",
    )

    assert [row["listing_id"] for row in result["payload"]["qualified"]] == [within_budget["listing_id"]]
    assert result["payload"]["qualified"][0]["stay_total_amount"] == "930.24"
    assert {row["listing_id"] for row in result["payload"]["needs_clarification"]} == {
        missing_total["listing_id"], unknown_fees["listing_id"], unknown_fx["listing_id"], unknown_type["listing_id"],
    }
    with store.connect() as conn:
        payload = json.loads(conn.execute(
            "SELECT payload_json FROM delivery_outbox WHERE message_key=?", (result["message_key"],),
        ).fetchone()[0])
    assert payload["qualified"][0]["stay_total_amount"] == "930.24"
    assert payload == result["payload"]
    assert payload["qualified"][0]["stay_total_usd"] == "930.24"
    assert "monthly_total_usd" not in payload["qualified"][0]
    for item in payload["needs_clarification"]:
        assert "monthly_total_usd" not in item and "stay_total_usd" not in item


def test_untrusted_pyairbnb_zero_payload_is_not_a_normalized_price(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    listing = synthetic_listing(0, amount=None)
    listing["price"] = {"total": {"amount": 0, "currency": "USD"}, "break_down": {"Monthly total": {"amount": "850"}}}
    ingest_pages(store, run_id="fixture-run", source="synthetic-airbnb", pages=[[listing]], profile_id="montevideo", profile_version=1)
    observation = store.observations("fixture-run")[0]
    assert observation["quote_amount"] is None and observation["monthly_total_amount"] is None
    assert qualify_monthly_total(observation["monthly_total_amount"], observation["monthly_total_currency"], fees_known=observation["extra_fees_known"], total_complete=observation["total_complete"])[0] == "needs_clarification"


def test_retention_prunes_history_without_removing_recent_listing_identity(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    ingest_pages(store, run_id="fixture-run", source="synthetic-airbnb", pages=[[synthetic_listing(0)]], profile_id="montevideo", profile_version=1, now="2026-10-08T10:02:00Z")
    store.finish_run("fixture-run", ["synthetic-airbnb"], now="2026-10-08T10:03:00Z")
    removed = store.prune_before("2026-10-09T00:00:00Z")
    assert removed["listing_observations"] == 1
    assert removed["runs"] == 1
    assert store.listing_count() == 0


def test_retention_prunes_expired_delivery_cursor_and_keeps_current_baseline(tmp_path: Path) -> None:
    store = initialized_store(tmp_path)
    row = ("montevideo", 1, "airbnb", "listing", "2026-11-01", "2026-12-01", 2,
           "entire_home_apt", "qualified", "full_period", "USD", "800", "2026-09-01T00:00:00Z")
    with store.connect() as conn:
        conn.execute(
            "INSERT INTO delivery_cursor VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", row,
        )
        conn.execute(
            "INSERT INTO delivery_cursor VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (*row[:3], "current-listing", *row[4:-1], "2026-10-11T00:00:00Z"),
        )

    removed = store.prune_before("2026-10-01T00:00:00Z")

    assert removed["delivery_cursor"] == 1
    baseline = store.digest_baseline(
        "montevideo", 1, {"checkin": "2026-11-01", "checkout": "2026-12-01", "guests": 2},
        now="2026-10-12T00:00:00Z",
    )
    assert set(baseline) == {("airbnb", "current-listing")}
    assert baseline[("airbnb", "current-listing")]["quote_amount"] == "800"
    assert baseline[("airbnb", "current-listing")]["state_at"] == "2026-10-11T00:00:00Z"


def test_schema_two_migration_preserves_history_and_fixed_profiles(tmp_path):
    root = MIGRATIONS
    store = RentalStore(tmp_path / "legacy.sqlite3")
    with store.connect() as conn:
        for name in ("0001_initial.sql", "0002_control_panels.sql"):
            conn.executescript((root / name).read_text())
        conn.execute("INSERT INTO profiles VALUES('temporary',1,'2026-10-01T00:00:00Z')")
        config = {"mode": "temporary", "guests": 1, "checkin": "2026-11-01", "checkout": "2026-11-29"}
        conn.execute("INSERT INTO profile_versions VALUES('temporary',1,?,'2026-10-01T00:00:00Z')", (json.dumps(config),))
        conn.execute("INSERT INTO runs VALUES('legacy','temporary',1,'2026-10-01T00:00:00Z',NULL,'partial')")
        payload = {"stay": {"checkin": "2026-11-01", "checkout": "2026-11-29", "guests": 1},
                   "qualified": [{"source": "airbnb", "listing_id": "legacy-id", "property_type": "entire_home_apt",
                                  "quote_kind": "full_period", "quote_currency": "USD", "quote_amount": "800"}],
                   "preliminary_under_budget": []}
        conn.execute("INSERT INTO delivery_outbox(message_key,profile_id,profile_version,payload_json,state,run_after_utc,created_at_utc,updated_at_utc) VALUES('legacy','temporary',1,?,'delivered','2026-10-01T00:00:00Z','2026-10-01T00:00:00Z','2026-10-01T00:00:00Z')", (json.dumps(payload),))
    store.migrate()
    store.migrate()
    assert store.active_profile("temporary") == (1, config)
    baseline = store.digest_baseline("temporary", 1, payload["stay"], now="2026-10-12T00:00:00Z")
    assert baseline[("airbnb", "legacy-id")]["quote_amount"] == "800"
    with store.connect() as conn:
        assert conn.execute("SELECT stay_json,status FROM runs").fetchone()[:] == ('{}', 'partial')
        assert conn.execute("SELECT state FROM delivery_outbox WHERE message_key='legacy'").fetchone()[0] == "delivered"
        assert conn.execute("SELECT quote_amount FROM delivery_cursor WHERE listing_id='legacy-id'").fetchone()[0] == "800"
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 8
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == 'ok'
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


@pytest.mark.parametrize("failed", [False, True])
def test_worker_clock_tracks_ingest_and_completion_boundaries(tmp_path, failed):
    from datetime import UTC, datetime, timedelta
    from rental_watch.core import _utc

    store = initialized_store(tmp_path)
    at = datetime(2026, 10, 8, 10, tzinfo=UTC)
    start = _utc(at)

    def pages():
        nonlocal at
        at += timedelta(seconds=121)
        yield [synthetic_listing(0)]
        at += timedelta(seconds=29)
        if failed:
            raise ValueError("offline source failure")

    def enrich(*_, **kwargs):
        nonlocal at
        assert kwargs["now"] == _utc(at)
        at += timedelta(seconds=10)

    result = run_worker(store, run_id="clock-test", profile_id="montevideo", profile_version=1,
                        expected_sources=["synthetic-airbnb"], clock=lambda: at,
                        source_batches=[{"source": "synthetic-airbnb", "pages": pages(), "coverage_status": "complete"}],
                        enrich=enrich)
    with store.connect() as conn:
        run = conn.execute("SELECT started_at_utc,finished_at_utc,status FROM runs WHERE run_id='clock-test'").fetchone()
        coverage = conn.execute("SELECT started_at_utc,finished_at_utc,last_success_at_utc FROM source_run_coverage WHERE run_id='clock-test'").fetchone()
        observed = conn.execute("SELECT observed_at_utc FROM listing_observations WHERE run_id='clock-test'").fetchone()[0]
        outbox = conn.execute("SELECT created_at_utc FROM delivery_outbox").fetchone()[0]
    assert tuple(run) == (start, _utc(at), "partial" if failed else "complete")
    assert tuple(coverage) == (start, "2026-10-08T10:02:30Z", None if failed else "2026-10-08T10:02:30Z")
    assert observed == "2026-10-08T10:02:01Z"
    assert outbox == "2026-10-08T10:02:40Z"
    assert result["run_status"] == run["status"]


@pytest.mark.parametrize("prices,expected", [
    (["800", "795", "789", "789"], [0, 0, 1, 0]),
    (["950", "960", "938"], [0, 0, 1]),
    (["1005", "995"], [0, 1]),
])
def test_scheduled_drops_accumulate_from_confirmed_delivery_across_retention(tmp_path, prices, expected):
    store = initialized_store(tmp_path)
    config = {"mode": "temporary", "months_ahead": 3, "guests": 2, "budget_usd": "1000", "sources": ["synthetic-airbnb"]}
    store.save_profile("temporary", config, now="2026-10-08T00:00:00Z")
    stay = {"checkin": "2026-12-01", "checkout": "2027-01-01", "guests": 2}
    item = {"source": "synthetic-airbnb", "listing_id": "9007199254740993", "quote_kind": "monthly",
            "quote_currency": "USD", "quote_amount": prices[0], "extra_fees_known": 1, "total_complete": 1}
    payload = {"digest_type": "morning", "stay": stay, "preliminary_under_budget": [item]}
    store.enqueue_delivery("temporary", 1, payload, batch_key="shown", now="2026-10-08T10:00:00Z")
    delivery = store.claim_delivery(now="2026-10-08T10:00:00Z")
    store.finish_delivery(delivery["message_key"], delivery["lease_token"], "delivered", now="2026-10-08T10:00:01Z")
    for index, (amount, count) in enumerate(zip(prices, expected, strict=True)):
        at = f"2026-11-09T10:{index:02d}:00Z"
        # Reload the store on every slot; observations and receipts are the only state.
        store = RentalStore(store.path)
        result = run_worker(store, run_id=f"slot-{index}", profile_id="temporary", profile_version=1,
            expected_sources=["synthetic-airbnb"], source_batches=[{"source": "synthetic-airbnb",
                "pages": [[synthetic_listing(0, amount=amount)]], "coverage_status": "complete"}],
            now=at, stay=stay, digest_group_key=f"scheduled:slot-{index}")
        assert result["digest_change_count"] == count
        assert store.observations(f"slot-{index}")[0]["quote_amount"] == amount
        if count:
            changed = result["payload"]["preliminary_under_budget"][0]
            assert changed["previous_quote_amount"] == prices[0]
            store.enqueue_digest_group("temporary", 1, {**result["payload"], "digest_group": True},
                batch_key=f"group-{index}", member_keys=[result["message_key"]], now=at)
            delivery = store.claim_delivery(now=at)
            store.finish_delivery(delivery["message_key"], delivery["lease_token"], "delivered", now=at)
        store.prune_before("2026-10-10T00:00:00Z")
    with store.connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM listing_observations").fetchone()[0] == len(prices)
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("PRAGMA foreign_key_check").fetchall() == []


@pytest.mark.parametrize("uncertain", ["pending", "leased", "ambiguous"])
def test_scheduled_uncertain_delivery_and_quote_basis_never_invent_drop(tmp_path, uncertain):
    from rental_watch.core import _digest_delta

    store = initialized_store(tmp_path)
    stay = {"checkin": "2026-12-01", "checkout": "2027-01-01", "guests": 2}
    item = {"source": "airbnb", "listing_id": "known", "quote_kind": "monthly",
            "quote_currency": "USD", "quote_amount": "800", "extra_fees_known": None, "total_complete": None}
    for state, amount, at in (("delivered", "800", "2026-10-08T10:00:00Z"),
                              (uncertain, "789", "2026-10-09T10:00:00Z")):
        store.enqueue_delivery("montevideo", 1, {"digest_type": "morning", "stay": stay,
            "preliminary_under_budget": [{**item, "quote_amount": amount}]}, batch_key=state, now=at)
        if state != "pending":
            delivery = store.claim_delivery(now=at)
            if state != "leased":
                store.finish_delivery(delivery["message_key"], delivery["lease_token"], state, now=at)
    store.prune_before("2026-10-10T00:00:00Z")
    assert store.claim_delivery(now="2026-11-09T10:00:00Z") is None
    for changed in ({}, {"extra_fees_known": 1}, {"quote_currency": "UYU"}, {"quote_kind": "full_period"}):
        baseline = store.digest_baseline("montevideo", 1, stay, now="2026-11-09T10:00:00Z", run_id="next")
        delta, count = _digest_delta({"qualified": [{**item, "quote_amount": "778", **changed}]}, baseline)
        assert count == 0 and delta["qualified"] == []
    other = store.digest_baseline("montevideo", 1, {**stay, "guests": 3}, now="2026-11-09T10:00:00Z", run_id="next")
    assert _digest_delta({"qualified": [{**item, "quote_amount": "778"}]}, other)[1] == 0


@pytest.mark.parametrize('changed', [
    {'checkin': '2026-11-23'}, {'checkout': '2026-12-23'}, {'guests': 3},
    {'checkin': '2026-10-22', 'checkout': '2026-11-22'},
    {'checkin': '2027-02-22', 'checkout': '2027-03-22'}, {'extra': True},
])
def test_core_rejects_unpermitted_anchored_stays(tmp_path, changed):
    store = initialized_store(tmp_path)
    store.save_profile('temporary', {'mode': 'temporary', 'months_ahead': 3, 'rolling_start_date': '2026-10-22',
                                     'guests': 2, 'budget_usd': '1000', 'sources': ['synthetic-airbnb']})
    stay = {'checkin': '2026-11-22', 'checkout': '2026-12-22', 'guests': 2} | changed
    with store.connect() as conn:
        before = conn.execute('SELECT COUNT(*) FROM runs').fetchone()[0]
    with pytest.raises(ValueError, match='invalid_job_stay'):
        run_worker(store, run_id='invalid-anchor', profile_id='temporary', profile_version=1,
                   expected_sources=['synthetic-airbnb'], source_batches=[], stay=stay, now='2026-10-23T12:00:00Z')
    with store.connect() as conn:
        assert conn.execute('SELECT COUNT(*) FROM runs').fetchone()[0] == before


def test_comparison_counts_only_prior_c_for_same_stay():
    from datetime import UTC, datetime
    from rental_watch.worker import unseen_in_c

    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE jobs(job_id, kind, state, created_at_utc, payload_json);
        CREATE TABLE listing_observations(run_id, source, listing_id, checkin, checkout, guests);
    """)
    stay = dict(checkin="2027-02-07", checkout="2027-03-07", guests=2)
    for i, (day, mode) in enumerate([(1, "c"), (2, "compare"), (3, "c"), (8, "c")]):
        stamp = f"2027-01-0{day}T12:00:00Z"
        data = dict(profile_id="temporary", scheduled_at_utc=stamp, scheduled_airbnb_search=mode,
                    search_comparison={"additional_ids": ["extra"]})
        db.execute("INSERT INTO jobs VALUES (?, 'search', 'complete', ?, ?)", (i, stamp, json.dumps(data)))
        for listing in ([str(i), "extra"] if mode == "compare" else [str(i)]):
            db.execute("INSERT INTO listing_observations VALUES (?, 'airbnb', ?, ?, ?, ?)",
                       (f"job-{i}", listing, *stay.values()))
    origin = datetime(2027, 1, 8, 12, tzinfo=UTC)
    ids = {"0", "1", "2", "3", "extra"}
    assert unseen_in_c(db, origin, stay, ids) == 3
    assert unseen_in_c(db, origin, stay, {"1", "2"}) == 0
    for field in stay:
        assert unseen_in_c(db, origin, stay | {field: "other"}, ids) == 5
