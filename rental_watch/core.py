from __future__ import annotations

import hashlib
import fcntl
import json
import os
import re
import sqlite3
from uuid import uuid4
from contextlib import closing, contextmanager, nullcontext
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping
from urllib.parse import parse_qsl, urlsplit

from .visibility import hidden_identities, suppressed


MIGRATIONS = Path(__file__).resolve().parent / "migrations"
SQLITE_TIMEOUT = 30
# Cover the CLI wait, SQLite busy wait, and a short receipt-commit margin.
DELIVERY_LEASE_SECONDS = 150
ATTRIBUTE_FIELDS = {"bedrooms", "beds", "bathrooms", "accommodates"}
LISTING_AMENITIES = {"free_parking": "Бесплатная парковка", "wifi": "Wi-Fi", "kitchen": "Кухня", "washer": "Стиральная машина",
                     "air_conditioning": "Кондиционер", "heating": "Отопление",
                     "workspace": "Рабочее место", "grill": "Гриль"}
AIRBNB_CARD_AMENITIES = {"Hot water": "Горячая вода", "Microwave": "Микроволновка", "Elevator": "Лифт"}
LISTING_RULES = {"no_smoking": "Не курить", "no_pets": "Без питомцев",
                 "pets_allowed": "Можно с питомцами", "no_parties": "Без вечеринок"}
DEFAULT_DB_PATH = Path.home() / ".local" / "state" / "rental-watch" / "rental_watch.sqlite3"
SAFE_REASON = re.compile(r"[a-zA-Z0-9_.-]{1,64}\Z")


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _utc(value: str | datetime) -> str:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamps must include a timezone")
    return parsed.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _validate_profile(value: Any) -> None:
    if isinstance(value, Mapping):
        for key, item in value.items():
            name = str(key).lower()
            if any(marker in name for marker in ("token", "secret", "password", "credential", "api_key")):
                raise ValueError("profile configuration must not contain credentials")
            _validate_profile(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _validate_profile(item)


def _reason(value: str | None) -> str | None:
    if value is not None and (not isinstance(value, str) or SAFE_REASON.fullmatch(value) is None):
        raise ValueError("reason must be a short code, not raw error text")
    return value


def _amount(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("money must be a decimal string or unknown")
    try:
        amount = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("invalid decimal amount") from exc
    if not amount.is_finite() or amount < 0:
        raise ValueError("money must be finite and non-negative")
    return format(amount, "f")


def _url(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or value != value.strip() or len(value) > 2048:
        raise ValueError("URL must be a bounded string")
    parts = urlsplit(value)
    if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username or parts.password:
        raise ValueError("listing URL must be an absolute HTTP(S) URL without credentials")
    sensitive = ("token", "secret", "password", "session", "auth", "email")
    if any(any(marker in name.lower() for marker in sensitive) for name, _ in parse_qsl(parts.query)):
        raise ValueError("listing URL must not contain credential or contact query parameters")
    return value


def _currency(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or len(value) != 3 or not value.isascii() or not value.isalpha():
        raise ValueError("currency must be a three-letter code")
    return value.upper()


def _int(value: Any, field: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field} must be a non-negative integer or unknown")
    return value


def airbnb_shared_search_title(title: object) -> bool:
    return isinstance(title, str) and title.startswith(("Shared room in ", "Shared rooms in "))


def airbnb_location_label(value: object) -> str | None:
    if not isinstance(value, str) or not value.isprintable():
        return None
    value = value.strip()
    return value if value and len(value) <= 80 else None


def _airbnb_filter_attributes(source, attrs):
    if source != "airbnb":
        return {}
    result = {}
    if "airbnb_shared_room" in attrs:
        if type(attrs["airbnb_shared_room"]) is not bool:
            raise ValueError("invalid Airbnb shared-room label")
        result["airbnb_shared_room"] = attrs["airbnb_shared_room"]
    if label := airbnb_location_label(attrs.get("airbnb_location_label")):
        result["airbnb_location_label"] = label
    return result


def _normalized_listing(item: Mapping[str, Any]) -> dict[str, Any]:
    source, listing_id = item.get("source"), item.get("listing_id")
    if not isinstance(source, str) or not source.strip() or len(source) > 64:
        raise ValueError("source is required")
    if not isinstance(listing_id, str) or not listing_id.strip() or listing_id != listing_id.strip() or len(listing_id) > 128:
        raise ValueError("listing_id must be a bounded string")
    property_type = item.get("property_type", "type_unknown")
    if property_type not in {"entire_home_apt", "room", "other", "type_unknown"}:
        raise ValueError("unsupported property_type")
    details = item.get("details", {})
    if not isinstance(details, Mapping):
        raise ValueError("details must be an object")
    safe_details = {}
    for key, maximum in (("accommodates", 100), ("review_count", 1000000)):
        value = details.get(key)
        if value is not None:
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError("invalid listing detail count")
            safe_details[key] = value
    rating = details.get("rating")
    if rating is not None:
        if type(rating) not in {int, float} or not 0 < rating <= 5:
            raise ValueError("invalid listing rating")
        safe_details["rating"] = rating
    for key, allowed in (("amenities", LISTING_AMENITIES), ("unavailable_amenities", LISTING_AMENITIES),
                         ("house_rules", LISTING_RULES)):
        values = details.get(key)
        if values is not None:
            if (not isinstance(values, list) or len(values) > len(allowed)
                    or any(not isinstance(value, str) or value not in allowed for value in values)):
                raise ValueError("invalid listing detail allowlist")
            if values:
                safe_details[key] = list(dict.fromkeys(values))
    parking = details.get("parking_availability")
    if parking is not None:
        if (not isinstance(parking, dict)
                or any(key not in {"premises", "street", "legacy_unknown"} or type(value) is not bool
                       for key, value in parking.items())
                or ("legacy_unknown" in parking and parking["legacy_unknown"] is not True)):
            raise ValueError("invalid parking availability")
        if parking:
            safe_details["parking_availability"] = parking.copy()
    if safe_details:
        provenance = details.get("provenance")
        if not isinstance(provenance, str) or not re.fullmatch(r"pyairbnb:[0-9a-f]{40};details", provenance):
            raise ValueError("listing details require provenance")
        safe_details["provenance"] = provenance
    attrs = item.get("attributes")
    if attrs is None:
        attrs = {}
    if not isinstance(attrs, Mapping):
        raise ValueError("attributes must be an object")
    filter_attrs = {key: _int(attrs.get(key), key) for key in ATTRIBUTE_FIELDS}
    filter_attrs.update(_airbnb_filter_attributes(source, attrs))
    for key in ("furnished", "pets", "parking"):
        value = attrs.get(key)
        if value is not None and type(value) is not bool:
            raise ValueError("filter attributes must be boolean or unknown")
        filter_attrs[key] = value
    filter_attrs["area_m2"] = _amount(attrs.get("area_m2"))
    district = attrs.get("district")
    if district is not None and (not isinstance(district, str) or len(district) > 80 or any(ord(c) < 32 for c in district)):
        raise ValueError("district must be a bounded string")
    filter_attrs["district"] = district
    guarantees = attrs.get("guarantees")
    if guarantees is not None and (not isinstance(guarantees, list) or len(guarantees) > 32 or any(not isinstance(x, str) or len(x) > 80 or any(ord(c) < 32 for c in x) for x in guarantees)):
        raise ValueError("guarantees must be a bounded list")
    filter_attrs["guarantees"] = guarantees
    housing_type = attrs.get("housing_type")
    if housing_type not in {None, "apartment", "house", "studio", "other"}:
        raise ValueError("unsupported housing type")
    filter_attrs["housing_type"] = housing_type
    location = attrs.get("location")
    if location is not None:
        if (not isinstance(location, Mapping) or set(location) != {"latitude", "longitude"}
                or any(type(v) not in {int, float} for v in location.values())
                or not -90 <= location["latitude"] <= 90 or not -180 <= location["longitude"] <= 180):
            raise ValueError("invalid normalized location")
    filter_attrs["location"] = location
    price = item.get("price")
    if price is None:
        price = {}
    if not isinstance(price, Mapping):
        raise ValueError("price must be an object")
    quote_kind = price.get("quote_kind", "unknown")
    if quote_kind not in {"monthly", "full_period", "unknown"}:
        raise ValueError("unsupported quote_kind")
    fees_known = price.get("extra_fees_known")
    total_complete = price.get("total_complete")
    if fees_known is not None and type(fees_known) is not bool or total_complete is not None and type(total_complete) is not bool:
        raise ValueError("fee and total completeness flags must be true, false, or unknown")
    breakdown = price.get("price_breakdown")
    if breakdown is None:
        breakdown = {}
    if not isinstance(breakdown, Mapping):
        raise ValueError("price_breakdown must be an object")
    # Persist only bounded display metadata, never host/contact data or adapter payloads.
    safe_breakdown = {}
    for category in {"rent", "total", "discounts", "fees", "taxes"}:
        lines = breakdown.get(category)
        if lines is None:
            continue
        if not isinstance(lines, list):
            raise ValueError("price breakdown categories must be line-item lists")
        if any(not isinstance(line, Mapping) for line in lines):
            raise ValueError("price breakdown lines must be objects")
        safe_breakdown[category] = [{
            "kind": str(line.get("kind", "unknown"))[:64],
            "amount": _amount(line.get("amount")),
            "currency": _currency(line.get("currency")),
        } for line in lines]
    provenance = price.get("provenance", "normalized_adapter")
    if not isinstance(provenance, str) or len(provenance) > 256:
        raise ValueError("provenance must be a bounded string")
    title = item.get("title")
    if title is not None and (not isinstance(title, str) or len(title) > 200 or any(ord(c) < 32 for c in title)):
        raise ValueError("title must be a bounded string")
    original_url, canonical_url = _url(item.get("original_url")), _url(item.get("canonical_url"))
    if original_url is None and canonical_url is None:
        raise ValueError("at least one listing URL is required")
    return {
        "source": source.strip(), "listing_id": listing_id, "property_type": property_type, "title": title,
        "details": safe_details,
        "original_url": original_url, "canonical_url": canonical_url,
        "attributes": {key: _int(attrs.get(key), key) for key in ATTRIBUTE_FIELDS},
        "filter_attributes": filter_attrs,
        "quote_amount": _amount(price.get("quote_amount")), "quote_kind": quote_kind,
        "quote_currency": _currency(price.get("quote_currency")),
        "monthly_total_amount": _amount(price.get("monthly_total_amount")),
        "monthly_total_currency": _currency(price.get("monthly_total_currency")),
        "stay_total_amount": _amount(price.get("stay_total_amount")),
        "stay_total_currency": _currency(price.get("stay_total_currency")),
        "extra_fees_known": None if fees_known is None else int(fees_known),
        "total_complete": None if total_complete is None else int(total_complete),
        "price_breakdown": safe_breakdown,
        "provenance": provenance,
        "completeness": price.get("completeness", "unknown"),
    }


class RentalStore:
    def __init__(self, path: str | Path = DEFAULT_DB_PATH):
        self.path = Path(path)

    def connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        conn = sqlite3.connect(self.path, timeout=SQLITE_TIMEOUT, isolation_level=None)
        os.chmod(self.path, 0o600)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def migrate(self) -> None:
        with closing(self.connect()) as conn, self.path.with_suffix(self.path.suffix + ".migrate.lock").open("a") as lock:
            os.chmod(lock.name, 0o600)
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            for path in sorted(MIGRATIONS.glob("[0-9][0-9][0-9][0-9]_*.sql")):
                target = int(path.name[:4])
                if target > version:
                    conn.executescript(path.read_text(encoding="utf-8"))

    def save_profile(self, profile_id: str, config: Mapping[str, Any], *, now: str | None = None, only_if_missing: bool = False) -> int:
        if not isinstance(profile_id, str) or not profile_id or len(profile_id) > 128:
            raise ValueError("profile_id is required")
        if not isinstance(config, Mapping):
            raise ValueError("profile config must be an object")
        _validate_profile(config)
        stamp = _utc(now or utc_now())
        with self.transaction() as conn:
            row = conn.execute("SELECT active_version FROM profiles WHERE profile_id=?", (profile_id,)).fetchone()
            if row is not None and only_if_missing:
                return int(row[0])
            version = int(row[0]) + 1 if row else 1
            conn.execute("DELETE FROM delivery_cursor WHERE profile_id=?", (profile_id,))
            conn.execute(
                "INSERT INTO profiles(profile_id,active_version,updated_at_utc) VALUES(?,?,?) "
                "ON CONFLICT(profile_id) DO UPDATE SET active_version=excluded.active_version,updated_at_utc=excluded.updated_at_utc",
                (profile_id, version, stamp),
            )
            conn.execute(
                "INSERT INTO profile_versions(profile_id,version,config_json,created_at_utc) VALUES(?,?,?,?)",
                (profile_id, version, _json(config), stamp),
            )
            return version

    def profile(self, profile_id: str, version: int) -> dict[str, Any]:
        with closing(self.connect()) as conn:
            row = conn.execute("SELECT config_json FROM profile_versions WHERE profile_id=? AND version=?", (profile_id, version)).fetchone()
            if row is None:
                raise ValueError("unknown profile version")
            return json.loads(row[0])

    def active_profile(self, profile_id: str) -> tuple[int, dict[str, Any]]:
        with closing(self.connect()) as conn:
            row = conn.execute("SELECT p.active_version,v.config_json FROM profiles p JOIN profile_versions v ON v.profile_id=p.profile_id AND v.version=p.active_version WHERE p.profile_id=?", (profile_id,)).fetchone()
            if row is None:
                raise ValueError("unknown_profile")
            return row[0], json.loads(row[1])

    def start_run(self, run_id: str, profile_id: str, profile_version: int, *, now: str | None = None, stay: Mapping[str, Any] | None = None) -> None:
        stamp = _utc(now or utc_now())
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO runs(run_id,profile_id,profile_version,started_at_utc,stay_json,status) VALUES(?,?,?,?,?, 'running') "
                "ON CONFLICT(run_id) DO UPDATE SET profile_id=excluded.profile_id,profile_version=excluded.profile_version,"
                "started_at_utc=excluded.started_at_utc,stay_json=excluded.stay_json,finished_at_utc=NULL,status='running'",
                (run_id, profile_id, profile_version, stamp, _json(stay or {})),
            )

    def finish_run(self, run_id: str, expected_sources: Iterable[str], *, now: str | None = None) -> str:
        expected = set(expected_sources)
        if not expected or any(not isinstance(source, str) or not source for source in expected):
            raise ValueError("expected_sources must contain at least one source")
        stamp = _utc(now or utc_now())
        with self.transaction() as conn:
            rows = conn.execute("SELECT source,status FROM source_run_coverage WHERE run_id=?", (run_id,)).fetchall()
            if any(row[1] == "running" for row in rows):
                raise ValueError("all recorded source coverage rows must be terminal before closing a run")
            sources = {row[0] for row in rows}
            statuses = {row[1] for row in rows}
            if expected != sources:
                status = "partial" if "complete" in statuses or "partial" in statuses else "failed"
            elif "partial" in statuses or {"failed", "complete"} <= statuses:
                status = "partial"
            else:
                status = "failed" if statuses == {"failed"} else "complete"
            conn.execute("UPDATE runs SET status=?,finished_at_utc=? WHERE run_id=?", (status, stamp, run_id))
            return status

    def enqueue_job(self, job_key: str, kind: str, payload: Mapping[str, Any], *, run_after: str | None = None, now: str | None = None) -> bool:
        stamp = _utc(now or utc_now())
        with self.transaction() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO jobs(job_key,kind,payload_json,state,run_after_utc,created_at_utc,updated_at_utc) "
                "VALUES(?,?,?,'pending',?,?,?)",
                (job_key, kind, _json(payload), _utc(run_after or stamp), stamp, stamp),
            )
            return cur.rowcount == 1

    def claim_job(self, *, now: str | None = None, lease_seconds: int = 300, kind: str | None = None,
                  max_run_detail_requests: int | None = None,
                  max_job_detail_requests: int | None = None,
                  max_run_http_requests: int | Callable[[dict], int] | None = None) -> dict[str, Any] | None:
        stamp = _utc(now or utc_now())
        expires = _utc(datetime.fromisoformat(stamp.replace("Z", "+00:00")) + timedelta(seconds=lease_seconds))
        lease_token = uuid4().hex
        with self.transaction() as conn:
            conn.execute(
                "UPDATE jobs SET state='failed',last_error='search_lease_expired',lease_until_utc=NULL,lease_token=NULL,updated_at_utc=? "
                "WHERE kind='search' AND state='leased' AND lease_until_utc<=?", (stamp, stamp),
            )
            conn.execute("UPDATE jobs SET state='failed',lease_until_utc=NULL,lease_token=NULL,last_error='retry_limit',updated_at_utc=? WHERE attempts>=5 AND state='leased' AND lease_until_utc<=?", (stamp, stamp))
            if max_run_detail_requests is not None:
                if (kind != "airbnb_details" or max_run_detail_requests < 1 or not max_job_detail_requests
                        or max_job_detail_requests < 1 or
                        (isinstance(max_run_http_requests, int) and max_run_http_requests < 1)):
                    raise ValueError("run detail budget requires airbnb_details and positive limits")
                expired = conn.execute(
                    "SELECT job_id,payload_json FROM jobs WHERE kind='airbnb_details' AND state='leased' AND lease_until_utc<=?",
                    (stamp,),
                ).fetchall()
                for expired_job in expired:
                    expired_payload = json.loads(expired_job["payload_json"])
                    if expired_payload.get("detail_api_reserved", 0) > 0:
                        conn.execute(
                            "UPDATE jobs SET state='failed',last_error='details_budget_deferred',lease_until_utc=NULL,lease_token=NULL,updated_at_utc=? WHERE job_id=?",
                            (stamp, expired_job["job_id"]),
                        )
                        conn.execute(
                            "UPDATE source_run_coverage SET status='partial',stop_reason='details_budget_deferred' WHERE run_id=? AND source='airbnb'",
                            (expired_payload.get("run_id"),),
                        )
                        conn.execute(
                            "UPDATE runs SET status='partial',finished_at_utc=? WHERE run_id=?",
                            (stamp, expired_payload.get("run_id")),
                        )
            row = conn.execute(
                "SELECT * FROM jobs WHERE attempts<5 AND run_after_utc<=? AND (state='pending' OR (state='leased' AND lease_until_utc<=?)) "
                "AND (? IS NULL OR kind=?) ORDER BY run_after_utc,job_id LIMIT 1", (stamp, stamp, kind, kind),
            ).fetchone()
            if row is None:
                return None
            if max_run_detail_requests is not None:
                payload = json.loads(row["payload_json"])
                run_id = payload.get("run_id")
                used = conn.execute(
                    "SELECT COALESCE(SUM(CAST(json_extract(payload_json,'$.detail_api_requests') AS INTEGER)),0) + "
                    "COALESCE(SUM(CAST(json_extract(payload_json,'$.detail_api_reserved') AS INTEGER)),0) "
                    "FROM jobs WHERE kind='airbnb_details' AND json_extract(payload_json,'$.run_id')=?", (run_id,),
                ).fetchone()[0]
                coverage = conn.execute(
                    "SELECT api_requests FROM source_run_coverage WHERE run_id=? AND source='airbnb'", (run_id,)
                ).fetchone()
                total_reserved = conn.execute(
                    "SELECT COALESCE(SUM(CAST(json_extract(payload_json,'$.detail_api_reserved') AS INTEGER)),0) "
                    "FROM jobs WHERE kind='airbnb_details' AND json_extract(payload_json,'$.run_id')=?", (run_id,),
                ).fetchone()[0]
                run_retained = conn.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone()
                run_limit = max_run_http_requests(payload) if callable(max_run_http_requests) else max_run_http_requests
                run_remaining = (run_limit - coverage[0] - total_reserved
                                 if run_limit is not None and coverage else
                                 0 if run_limit is not None and run_retained else max_job_detail_requests)
                if used >= max_run_detail_requests or run_remaining <= 0:
                    conn.execute(
                        "UPDATE jobs SET state='failed',last_error='details_budget_deferred',lease_until_utc=NULL,lease_token=NULL,updated_at_utc=? "
                        "WHERE kind='airbnb_details' AND (state='pending' OR (state='leased' AND lease_until_utc<=?)) "
                        "AND json_extract(payload_json,'$.run_id')=?", (stamp, stamp, run_id),
                    )
                    conn.execute(
                        "UPDATE source_run_coverage SET status='partial',stop_reason='details_budget_deferred' "
                        "WHERE run_id=? AND source='airbnb'", (run_id,),
                    )
                    conn.execute("UPDATE runs SET status='partial',finished_at_utc=? WHERE run_id=?", (stamp, run_id))
                    return None
                payload["detail_api_reserved"] = min(max_job_detail_requests, max_run_detail_requests - used,
                                                       run_remaining)
                conn.execute(
                    "UPDATE jobs SET payload_json=?,state='leased',attempts=attempts+1,lease_until_utc=?,lease_token=?,updated_at_utc=? WHERE job_id=?",
                    (_json(payload), expires, lease_token, stamp, row["job_id"]),
                )
                row = {**dict(row), "payload_json": _json(payload)}
            else:
                conn.execute("UPDATE jobs SET state='leased',attempts=attempts+1,lease_until_utc=?,lease_token=?,updated_at_utc=? WHERE job_id=?", (expires, lease_token, stamp, row["job_id"]))
            return {**dict(row), "state": "leased", "attempts": row["attempts"] + 1, "lease_until_utc": expires, "lease_token": lease_token}

    def record_detail_request_attempt(self, job_id: int, lease_token: str, *, now: str | None = None, listing_id: str | None = None) -> None:
        stamp = _utc(now or utc_now())
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT kind,payload_json FROM jobs WHERE job_id=? AND kind IN ('airbnb_details','airbnb_metadata') AND state='leased' "
                "AND lease_token=? AND lease_until_utc>?", (job_id, lease_token, stamp),
            ).fetchone()
            if row is None:
                raise ValueError("details_job_lease_lost")
            payload = json.loads(row["payload_json"])
            if self._detail_http_400_count(conn, payload.get("details_session", payload.get("run_id", ""))) >= 3:
                raise RuntimeError("details_http_400_limit")
            reserved = payload.get("detail_api_reserved", 0)
            if type(reserved) is not int or reserved < 1:
                raise ValueError("details_request_budget_exhausted")
            if listing_id is not None:
                if listing_id not in payload["listing_ids"]:
                    raise ValueError("unexpected_detail_identity")
                payload.setdefault("attempted_at", {})[listing_id] = stamp
            payload["detail_api_requests"] = payload.get("detail_api_requests", 0) + 1
            payload["detail_api_reserved"] = reserved - 1
            conn.execute("UPDATE jobs SET payload_json=? WHERE job_id=?", (_json(payload), job_id))
            if row["kind"] == "airbnb_details":
                conn.execute(
                    "UPDATE source_run_coverage SET api_requests=api_requests+1 WHERE run_id=? AND source='airbnb'",
                    (payload["run_id"],),
                )

    @staticmethod
    def _detail_http_400_count(conn, session: str) -> int:
        return conn.execute(
            "SELECT COALESCE(SUM(json_array_length(payload_json,'$.http_400_errors')),0) FROM jobs "
            "WHERE kind IN ('airbnb_details','airbnb_metadata') AND "
            "COALESCE(json_extract(payload_json,'$.details_session'),json_extract(payload_json,'$.run_id'))=?",
            (session,),
        ).fetchone()[0]

    def detail_http_400_count(self, session: str) -> int:
        with self.connect() as conn:
            return self._detail_http_400_count(conn, session)

    def record_detail_http_400(self, job_id: int, lease_token: str, listing_id: str, stage: str, *, now: str | None = None) -> None:
        stamp = _utc(now or utc_now())
        with self.transaction() as conn:
            row = conn.execute("SELECT payload_json FROM jobs WHERE job_id=? AND kind IN ('airbnb_details','airbnb_metadata') AND state='leased' AND lease_token=? AND lease_until_utc>?",
                               (job_id, lease_token, stamp)).fetchone()
            if row is None:
                raise ValueError("details_job_lease_lost")
            payload = json.loads(row[0])
            if listing_id not in payload["listing_ids"] or stage not in {"metadata", "price"} or not payload.get("detail_api_requests"):
                raise ValueError("unexpected_detail_identity")
            error = {"listing_id": listing_id, "stage": stage, "attempt": payload["detail_api_requests"]}
            errors = payload.setdefault("http_400_errors", [])
            if error not in errors:
                errors.append(error)
            conn.execute("UPDATE jobs SET payload_json=?,updated_at_utc=? WHERE job_id=? AND lease_token=?",
                         (_json(payload), stamp, job_id, lease_token))

    def finish_job(self, job_id: int, lease_token: str, *, error: str | None = None, retry_after: str | None = None, now: str | None = None,
                   search_comparison: Mapping[str, Any] | None = None, search_price: Mapping[str, int] | None = None,
                   conn: sqlite3.Connection | None = None) -> None:
        error = _reason(error)
        stamp = _utc(now or utc_now())
        with (self.transaction() if conn is None else nullcontext(conn)) as conn:
            row = conn.execute("SELECT attempts,payload_json FROM jobs WHERE job_id=? AND state='leased' AND lease_token=? AND lease_until_utc>?", (job_id, lease_token, stamp)).fetchone()
            if row is None:
                return
            state = "complete" if error is None else "pending" if retry_after and row[0] < 5 else "failed"
            payload_json = row["payload_json"]
            if search_comparison is not None or search_price is not None:
                payload = json.loads(payload_json)
                if search_comparison is not None:
                    payload["search_comparison"] = search_comparison
                if search_price is not None:
                    payload["search_price"] = search_price
                payload_json = _json(payload)
            conn.execute(
                "UPDATE jobs SET state=?,last_error=?,run_after_utc=?,lease_until_utc=NULL,lease_token=NULL,updated_at_utc=?,"
                "payload_json=? "
                "WHERE job_id=? AND state='leased' AND lease_token=?",
                (state, error, _utc(retry_after or stamp), stamp, payload_json, job_id, lease_token),
            )

    def enqueue_delivery(self, profile_id: str, profile_version: int, payload: Mapping[str, Any], *, batch_key: str, now: str | None = None) -> str:
        stamp = _utc(now or utc_now())
        daily_comparison = payload.get("kind") == "airbnb_comparison"
        identity = f"{profile_id}:{batch_key}" if daily_comparison else f"{profile_id}:{profile_version}:{batch_key}"
        message_key = hashlib.sha256(identity.encode()).hexdigest()
        # A new profile version may replace only a comparison never attempted by the sender.
        on_conflict = (
            "ON CONFLICT(message_key) DO UPDATE SET profile_version=excluded.profile_version,payload_json=excluded.payload_json,"
            "state='pending',last_error=NULL,run_after_utc=excluded.run_after_utc,created_at_utc=excluded.created_at_utc,"
            "updated_at_utc=excluded.updated_at_utc WHERE delivery_outbox.profile_version<excluded.profile_version "
            "AND delivery_outbox.attempts=0 AND delivery_outbox.state IN ('pending','cancelled')"
            if daily_comparison else "ON CONFLICT(message_key) DO NOTHING"
        )
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO delivery_outbox(message_key,profile_id,profile_version,payload_json,state,run_after_utc,created_at_utc,updated_at_utc) "
                "VALUES(?,?,?,?,'pending',?,?,?) " + on_conflict,
                (message_key, profile_id, profile_version, _json(payload), stamp, stamp, stamp),
            )
        return message_key

    def enqueue_digest_group(self, profile_id: str, profile_version: int, payload: Mapping[str, Any], *,
                             batch_key: str, member_keys: Iterable[str], messages: Iterable[tuple[str, Mapping[str, Any]]] = (),
                             now: str | None = None) -> str | None:
        stamp = _utc(now or utc_now())
        message_key = hashlib.sha256(f"{profile_id}:{profile_version}:{batch_key}".encode()).hexdigest()
        with self.transaction() as conn:
            existing = conn.execute("SELECT 1 FROM delivery_outbox WHERE message_key=?", (message_key,)).fetchone()
            if existing:
                return message_key
            keys = list(dict.fromkeys(member_keys))
            rows = conn.execute(
                f"SELECT message_key FROM delivery_outbox WHERE message_key IN ({','.join('?' for _ in keys)}) AND state='pending'",
                keys,
            ).fetchall() if keys else []
            if len(rows) != len(keys):
                return None
            conn.execute(
                "INSERT INTO delivery_outbox(message_key,profile_id,profile_version,payload_json,state,run_after_utc,created_at_utc,updated_at_utc) "
                "VALUES(?,?,?,?,'pending',?,?,?)",
                (message_key, profile_id, profile_version, _json(payload), stamp, stamp, stamp),
            )
            all_keys = [message_key]
            for identity, message in messages:
                object_key = hashlib.sha256(f"{profile_id}:{profile_version}:{batch_key}:{identity}".encode()).hexdigest()
                conn.execute(
                    "INSERT INTO delivery_outbox(message_key,profile_id,profile_version,payload_json,state,run_after_utc,created_at_utc,updated_at_utc) "
                    "VALUES(?,?,?,?,'pending',?,?,?)",
                    (object_key, profile_id, profile_version, _json(message), stamp, stamp, stamp),
                )
                all_keys.append(object_key)
            if keys:
                for destination in all_keys:
                    conn.execute(
                        f"INSERT OR IGNORE INTO delivery_visibility_suppression(message_key,source,listing_id) "
                        f"SELECT ?,source,listing_id FROM delivery_visibility_suppression "
                        f"WHERE message_key IN ({','.join('?' for _ in keys)})",
                        [destination, *keys],
                    )
                conn.execute(
                    f"UPDATE delivery_outbox SET state='cancelled',last_error='superseded_by_group',updated_at_utc=? "
                    f"WHERE message_key IN ({','.join('?' for _ in keys)}) AND state='pending'",
                    [stamp, *keys],
                )
        return message_key

    def digest_baseline(self, profile_id: str, profile_version: int, stay: Mapping[str, Any], *, now: str, run_id: str | None = None, group_key: str | None = None) -> dict[tuple[str, str], dict[str, Any]]:
        """Read scheduled event history, or reconcile the legacy cursor from delivery evidence."""
        if run_id is not None:
            # Sibling stays belong to the same event, not its previous history.
            with closing(self.connect()) as conn:
                group_runs = {run_id}
                group_started = now
                if group_key:
                    group_runs.update(f"job-{row[0]}" for row in conn.execute(
                        "SELECT job_id FROM jobs WHERE substr(job_key,1,?)=?",
                        (len(group_key) + 1, group_key + ":")))
                    group_started = conn.execute(
                        "SELECT min(created_at_utc) FROM jobs WHERE substr(job_key,1,?)=?",
                        (len(group_key) + 1, group_key + ":")).fetchone()[0] or now
                placeholders = ",".join("?" for _ in group_runs)
                known = conn.execute(
                    "SELECT source,listing_id FROM listings EXCEPT "
                    f"SELECT source,listing_id FROM listing_observations WHERE run_id IN ({placeholders}) "
                    "UNION SELECT source,listing_id FROM listings WHERE first_seen_at_utc<? "
                    "UNION SELECT source,listing_id FROM listing_observations "
                    f"WHERE run_id NOT IN ({placeholders}) UNION SELECT source,listing_id FROM delivery_cursor",
                    (*group_runs, group_started, *group_runs)).fetchall()
                baseline = {(r["source"], r["listing_id"]): {} for r in known}
                for key, quote in self._delivery_quote_history(conn, exclude_group=group_key).items():
                    pid, version, source, listing_id, checkin, checkout, guests, *basis = key
                    baseline.setdefault((source, listing_id), {})
                    if (pid, version, checkin, checkout, guests) == (profile_id, profile_version,
                            stay["checkin"], stay["checkout"], stay["guests"]):
                        baseline.setdefault((source, listing_id), {}).setdefault("quotes", {})[tuple(basis)] = quote
                return baseline
        checkin, checkout, guests = stay["checkin"], stay["checkout"], stay["guests"]
        baseline: dict[tuple[str, str], dict[str, Any]] = {}
        with self.transaction() as conn:
            cursor_rows = conn.execute(
                "SELECT source,listing_id,property_type,candidate_status,quote_kind,quote_currency,quote_amount,updated_at_utc "
                "FROM delivery_cursor WHERE profile_id=? AND profile_version=? AND checkin=? AND checkout=? AND guests=?",
                (profile_id, profile_version, checkin, checkout, guests),
            ).fetchall()
            for row in cursor_rows:
                baseline[(row["source"], row["listing_id"])] = {**dict(row), "state_at": row["updated_at_utc"]}

            rows = conn.execute(
                "SELECT state,payload_json,created_at_utc,updated_at_utc FROM delivery_outbox "
                "WHERE profile_id=? AND profile_version=? AND state IN ('delivered','pending','leased','ambiguous') "
                "ORDER BY updated_at_utc,created_at_utc",
                (profile_id, profile_version),
            ).fetchall()
            pending_cutoff = _utc(datetime.fromisoformat(now.replace("Z", "+00:00")) - timedelta(hours=1))
            for row in rows:
                payload = json.loads(row["payload_json"])
                if row["state"] == "pending" and row["created_at_utc"] < pending_cutoff and not payload.get("delivery_unit"):
                    continue
                at = row["updated_at_utc"]
                state = "uncertain" if row["state"] in {"pending", "leased", "ambiguous"} else "delivered"
                for status, field in (("qualified", "qualified"), ("preliminary", "preliminary_under_budget"),
                                      ("needs_clarification", "needs_clarification"), ("over_budget", "over_budget"),
                                      ("excluded_property", "excluded_property")):
                    for item in payload.get(field, []):
                        if not isinstance(item, Mapping) or not item.get("source") or not item.get("listing_id"):
                            continue
                        item_stay = item.get("stay", payload.get("stay"))
                        if not isinstance(item_stay, Mapping) or item_stay != dict(stay):
                            continue
                        key = (item["source"], item["listing_id"])
                        if baseline.get(key, {}).get("state_at", "") > at:
                            continue
                        baseline[key] = {
                            "property_type": item.get("property_type", "type_unknown"),
                            "candidate_status": status,
                            "quote_kind": item.get("quote_kind", "unknown"),
                            "quote_currency": item.get("quote_currency"),
                            "quote_amount": item.get("quote_amount"),
                            "state_at": at,
                            "state": state,
                        }
                        if state == "delivered":
                            self._save_digest_cursor(conn, profile_id, profile_version, item_stay, item, status, at)
        return baseline

    @staticmethod
    def _delivery_quote_history(conn, *, exclude_group=None):
        """Read delivery evidence per comparable quote; uncertain sends suppress replay."""
        history = {}
        # Threshold-only versions keep the quote base; any intervening filter edit breaks lineage.
        rows = conn.execute(
            "SELECT o.*,p.active_version AS effective_profile_version FROM delivery_outbox o JOIN profiles p USING(profile_id) "
            "JOIN profile_versions active ON active.profile_id=p.profile_id AND active.version=p.active_version "
            "WHERE o.profile_version<=p.active_version AND NOT (o.profile_version<p.active_version "
            "AND (o.state='pending' OR (o.state='cancelled' AND o.last_error='retention_expired'))) "
            "AND (SELECT COUNT(*) FROM profile_versions v "
            "WHERE v.profile_id=p.profile_id AND v.version BETWEEN o.profile_version AND p.active_version) "
            "=p.active_version-o.profile_version+1 AND NOT EXISTS ("
            "SELECT 1 FROM profile_versions v WHERE v.profile_id=p.profile_id "
            "AND v.version BETWEEN o.profile_version AND p.active_version "
            "AND json_remove(v.config_json,'$.price_drop_threshold_usd','$.metadata_interval_hours') != "
            "json_remove(active.config_json,'$.price_drop_threshold_usd','$.metadata_interval_hours')) "
            "AND (o.state IN ('delivered','pending','leased','ambiguous') "
            "OR (o.state='cancelled' AND o.last_error='retention_expired')) "
            "ORDER BY o.updated_at_utc,o.created_at_utc,o.message_key")
        for row in rows:
            payload = json.loads(row["payload_json"])
            if not payload.get("digest_type") or (exclude_group and payload.get("digest_group_key") == exclude_group):
                continue
            unsent = suppressed(conn, row["message_key"]) if row["state"] in {"pending", "leased", "cancelled"} else ()
            for field in ("qualified", "preliminary_under_budget"):
                for item in payload.get(field, []):
                    if (item.get("source"), item.get("listing_id")) in unsent:
                        continue
                    stay = item.get("stay", payload.get("stay", {}))
                    if (not item.get("source") or not item.get("listing_id")
                            or any(stay.get(k) is None for k in ("checkin", "checkout", "guests"))):
                        continue
                    key = (row["profile_id"], row["effective_profile_version"], item["source"], item["listing_id"],
                           stay["checkin"], stay["checkout"], stay["guests"], *_delivery_quote_basis(item))
                    history[key] = {**item, "state": row["state"], "message_key": row["message_key"]}
        return history

    @staticmethod
    def _save_digest_cursor(conn, profile_id, profile_version, stay, item, status, stamp):
        conn.execute(
            "INSERT INTO delivery_cursor(profile_id,profile_version,source,listing_id,checkin,checkout,guests,property_type,candidate_status,quote_kind,quote_currency,quote_amount,updated_at_utc) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(profile_id,profile_version,source,listing_id,checkin,checkout,guests) "
            "DO UPDATE SET property_type=excluded.property_type,candidate_status=excluded.candidate_status,quote_kind=excluded.quote_kind,quote_currency=excluded.quote_currency,quote_amount=excluded.quote_amount,updated_at_utc=excluded.updated_at_utc "
            "WHERE delivery_cursor.updated_at_utc<=excluded.updated_at_utc",
            (profile_id, profile_version, item["source"], item["listing_id"], stay["checkin"], stay["checkout"],
             stay["guests"], item.get("property_type", "type_unknown"), status, item.get("quote_kind", "unknown"),
             item.get("quote_currency"), item.get("quote_amount"), stamp),
        )

    def record_digest(self, run_id: str, digest_type: str, digest_status: str, change_count: int) -> None:
        if digest_type not in {"morning", "evening"} or digest_status not in {"full", "changed", "no_change", "delivery_off"}:
            raise ValueError("invalid digest status")
        with self.transaction() as conn:
            conn.execute("UPDATE runs SET digest_type=?,digest_status=?,digest_change_count=? WHERE run_id=?",
                         (digest_type, digest_status, change_count, run_id))

    def claim_delivery(self, *, now: str | None = None, lease_seconds: int = DELIVERY_LEASE_SECONDS) -> dict[str, Any] | None:
        stamp = _utc(now or utc_now())
        expires = _utc(datetime.fromisoformat(stamp.replace("Z", "+00:00")) + timedelta(seconds=lease_seconds))
        lease_token = uuid4().hex
        with self.transaction() as conn:
            conn.execute("UPDATE delivery_outbox SET state='ambiguous',last_error='lease_expired',lease_until_utc=NULL,lease_token=NULL,updated_at_utc=? WHERE state='leased' AND lease_until_utc<=?", (stamp, stamp))
            conn.execute("UPDATE delivery_outbox SET state='failed',last_error='retry_limit',lease_until_utc=NULL,lease_token=NULL,updated_at_utc=? WHERE attempts>=5 AND state='pending'", (stamp,))
            rows = conn.execute(
                "SELECT o.*,p.active_version FROM delivery_outbox o LEFT JOIN profiles p USING(profile_id) "
                "WHERE o.attempts<5 AND o.state='pending' AND o.run_after_utc<=? "
                "AND (json_extract(o.payload_json,'$.digest_group_key') IS NULL "
                "OR json_extract(o.payload_json,'$.digest_group')=1) ORDER BY CASE WHEN json_extract(o.payload_json,'$.kind')='incident' THEN 0 ELSE 1 END,o.run_after_utc,o.rowid", (stamp,)
            ).fetchall()
            for row in rows:
                if row["active_version"] != row["profile_version"]:
                    conn.execute("UPDATE delivery_outbox SET state='cancelled',last_error='stale_profile_version',lease_token=NULL,updated_at_utc=? WHERE message_key=?", (stamp, row["message_key"]))
                    continue
                conn.execute("UPDATE delivery_outbox SET state='leased',attempts=attempts+1,lease_until_utc=?,lease_token=?,updated_at_utc=? WHERE message_key=?", (expires, lease_token, stamp, row["message_key"]))
                return {**dict(row), "state": "leased", "attempts": row["attempts"] + 1, "lease_until_utc": expires, "lease_token": lease_token}
        return None

    def delivery_is_current(self, message_key: str, lease_token: str, *, now: str | None = None, renew: bool = False) -> bool:
        stamp = _utc(now or utc_now())
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT o.profile_version,o.lease_until_utc,p.active_version FROM delivery_outbox o LEFT JOIN profiles p USING(profile_id) "
                "WHERE o.message_key=? AND o.state='leased' AND o.lease_token=?", (message_key, lease_token),
            ).fetchone()
            if row is None:
                return False
            if row["lease_until_utc"] <= stamp:
                conn.execute("UPDATE delivery_outbox SET state='ambiguous',last_error='lease_expired',lease_until_utc=NULL,lease_token=NULL,updated_at_utc=? WHERE message_key=? AND lease_token=?", (stamp, message_key, lease_token))
                return False
            if row["profile_version"] != row["active_version"]:
                conn.execute("UPDATE delivery_outbox SET state='cancelled',last_error='stale_profile_version',lease_until_utc=NULL,lease_token=NULL,updated_at_utc=? WHERE message_key=?", (stamp, message_key))
                return False
            if renew:
                # Renew only the live owner, never revive an uncertain remote outcome.
                expires = _utc(datetime.fromisoformat(stamp.replace("Z", "+00:00")) + timedelta(seconds=DELIVERY_LEASE_SECONDS))
                conn.execute("UPDATE delivery_outbox SET lease_until_utc=?,updated_at_utc=? WHERE message_key=? AND lease_token=?",
                             (expires, stamp, message_key, lease_token))
            return True

    def finish_delivery(self, message_key: str, lease_token: str, outcome: str, *, error: str | None = None, retry_after: str | None = None, message_id: str | None = None, inline_hide: bool = False, now: str | None = None) -> None:
        if outcome not in {"delivered", "ambiguous", "failed", "retry", "cancelled"}:
            raise ValueError("unsupported delivery outcome")
        error = _reason(error)
        stamp = _utc(now or utc_now())
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT o.attempts,o.profile_id,o.profile_version,o.payload_json,o.lease_until_utc,p.active_version "
                "FROM delivery_outbox o LEFT JOIN profiles p USING(profile_id) "
                "WHERE o.message_key=? AND o.state='leased' AND o.lease_token=?", (message_key, lease_token),
            ).fetchone()
            if row is None:
                return
            state = "pending" if outcome == "retry" and retry_after and row[0] < 5 else "failed" if outcome == "retry" else outcome
            # Completion and loss of ownership settle in the same transaction.
            if row["lease_until_utc"] <= stamp:
                state, error = "ambiguous", "lease_expired"
            elif row["profile_version"] != row["active_version"]:
                state, error = "cancelled", "stale_profile_version"
            conn.execute("UPDATE delivery_outbox SET state=?,last_error=?,run_after_utc=?,lease_until_utc=NULL,lease_token=NULL,updated_at_utc=? WHERE message_key=? AND state='leased' AND lease_token=?", (state, error, _utc(retry_after or stamp), stamp, message_key, lease_token))
            if state == "delivered":
                payload = json.loads(row["payload_json"])
                if payload.get("delivery_unit") and message_id and re.fullmatch(r"[1-9][0-9]{0,19}", message_id):
                    payload["delivery_receipt"] = {"message_id": message_id}
                    if payload["delivery_unit"] == "object" and inline_hide:
                        payload["delivery_receipt"]["inline_hide"] = True
                    conn.execute("UPDATE delivery_outbox SET payload_json=? WHERE message_key=?", (_json(payload), message_key))
                stay = payload.get("stay", {})
                if payload.get("digest_type"):
                    for status, field in (("qualified", "qualified"), ("preliminary", "preliminary_under_budget"),
                                          ("needs_clarification", "needs_clarification"), ("over_budget", "over_budget"),
                                          ("excluded_property", "excluded_property")):
                        for item in payload.get(field, []):
                            if isinstance(item, Mapping) and item.get("source") and item.get("listing_id"):
                                item_stay = item.get("stay", stay)
                                if isinstance(item_stay, Mapping) and all(item_stay.get(k) is not None for k in ("checkin", "checkout", "guests")):
                                    self._save_digest_cursor(conn, row["profile_id"], row["profile_version"], item_stay, item, status, stamp)

    def coverage(self, run_id: str, source: str) -> dict[str, Any] | None:
        with closing(self.connect()) as conn:
            row = conn.execute("SELECT * FROM source_run_coverage WHERE run_id=? AND source=?", (run_id, source)).fetchone()
            return dict(row) if row else None

    def observations(self, run_id: str) -> list[dict[str, Any]]:
        with closing(self.connect()) as conn:
            return [dict(row) for row in conn.execute("SELECT * FROM listing_observations WHERE run_id=? ORDER BY observation_id", (run_id,))]

    def run_observations(self, run_id: str) -> list[dict[str, Any]]:
        with closing(self.connect()) as conn:
            return [dict(row) for row in conn.execute(
                "SELECT o.*,l.property_type,l.title,l.original_url,l.canonical_url,l.details_json,"
                "json_extract(l.details_snapshot_json,'$.data.room_type') AS airbnb_room_type,"
                "l.details_snapshot_json -> '$.data.amenities' AS airbnb_amenities FROM listing_observations o "
                "JOIN listings l USING(source,listing_id) WHERE o.run_id=? ORDER BY o.observation_id", (run_id,)
            )]

    def run_coverage(self, run_id: str) -> list[dict[str, Any]]:
        with closing(self.connect()) as conn:
            return [dict(row) for row in conn.execute("SELECT * FROM source_run_coverage WHERE run_id=? ORDER BY source", (run_id,))]

    def listing_count(self) -> int:
        with closing(self.connect()) as conn:
            return int(conn.execute("SELECT COUNT(*) FROM listings").fetchone()[0])

    @staticmethod
    def latest_metadata_attempt(conn):
        # Empty or skipped slots do not clear an outstanding provider limit.
        return conn.execute(
            """SELECT job_id, updated_at_utc, last_error, payload_json,
                      json_extract(payload_json, '$.metadata_429_pending') AS pending,
                      json_extract(payload_json, '$.cooldown_until_utc') AS retry_at,
                      json_extract(payload_json, '$.metadata_429_listing_id') AS listing_id
               FROM jobs WHERE kind IN ('airbnb_metadata','airbnb_details') AND state IN ('complete','failed')
               AND (last_error='http_429' OR json_extract(payload_json, '$.detail_api_requests')>0)
               ORDER BY updated_at_utc DESC, job_id DESC LIMIT 1"""
        ).fetchone()

    def prune_before(self, cutoff_utc: str, *, now: str | None = None) -> dict[str, int]:
        """Delete expired observations and terminal queue/run history under the configured retention cutoff."""
        cutoff = _utc(cutoff_utc)
        counts: dict[str, int] = {}
        with self.transaction() as conn:
            # Expired pending payloads remain evidence, never newly sendable backlog.
            conn.execute("UPDATE delivery_outbox SET state='cancelled',last_error='retention_expired' "
                         "WHERE state='pending' AND created_at_utc<? AND json_extract(payload_json,'$.delivery_unit') IS NULL", (cutoff,))
            # The latest future-stay delivery is state, not expiring observation history.
            anchors = {quote["message_key"] for key, quote in self._delivery_quote_history(conn).items()
                       if key[5] >= cutoff[:10]}
            active_queue = [json.loads(row[0]) for row in conn.execute(
                "SELECT payload_json FROM delivery_outbox WHERE state IN ('pending','leased') "
                "AND json_extract(payload_json,'$.delivery_unit') IS NOT NULL")]
            protected_runs = sorted({run for payload in active_queue for run in payload.get("member_run_ids", [])})
            protected_jobs = sorted({member["job_id"] for payload in active_queue for member in payload.get("member_jobs", [])})
            latest_metadata = self.latest_metadata_attempt(conn)
            if latest_metadata and (latest_metadata["last_error"] == "http_429" or latest_metadata["pending"] == 1):
                protected_jobs.append(latest_metadata["job_id"])
            for table, query in (
                ("listing_observations", "DELETE FROM listing_observations WHERE observed_at_utc<?"),
                ("source_run_coverage", "DELETE FROM source_run_coverage WHERE finished_at_utc IS NOT NULL AND finished_at_utc<?"),
                ("runs", "DELETE FROM runs WHERE finished_at_utc IS NOT NULL AND finished_at_utc<?"),
                ("jobs", "DELETE FROM jobs WHERE state IN ('complete','failed') AND updated_at_utc<?"),
                ("delivery_outbox", "DELETE FROM delivery_outbox WHERE state IN ('pending','delivered','ambiguous','cancelled','failed') AND CASE WHEN state='pending' THEN created_at_utc ELSE updated_at_utc END<?"),
                ("delivery_cursor", "DELETE FROM delivery_cursor WHERE updated_at_utc<?"),
            ):
                if table == "runs" and protected_runs:
                    query += " AND run_id NOT IN (SELECT value FROM json_each(?))"
                    cur = conn.execute(query, (cutoff, _json(protected_runs)))
                elif table == "jobs":
                    query += " AND job_id NOT IN (SELECT value FROM json_each(?))"
                    query += (" AND NOT (kind IN ('airbnb_metadata','airbnb_details') AND last_error IS 'http_429' "
                              "AND COALESCE(json_extract(payload_json,'$.cooldown_until_utc')>?,0))")
                    cur = conn.execute(query, (cutoff, _json(protected_jobs), _utc(now or utc_now())))
                elif table == "delivery_outbox":
                    query += " AND NOT (state='pending' AND json_extract(payload_json,'$.delivery_unit') IS NOT NULL)"
                    if anchors:
                        query += " AND message_key NOT IN (SELECT value FROM json_each(?))"
                        cur = conn.execute(query, (cutoff, _json(sorted(anchors))))
                    else:
                        cur = conn.execute(query, (cutoff,))
                else:
                    cur = conn.execute(query, (cutoff,))
                counts[table] = cur.rowcount
            cur = conn.execute(
                "DELETE FROM listings WHERE last_seen_at_utc<? AND NOT EXISTS "
                "(SELECT 1 FROM listing_observations o WHERE o.source=listings.source AND o.listing_id=listings.listing_id)",
                (cutoff,),
            )
            counts["listings"] = cur.rowcount
            cur = conn.execute(
                "DELETE FROM profile_versions WHERE created_at_utc<? AND version!=(SELECT active_version FROM profiles WHERE profiles.profile_id=profile_versions.profile_id) "
                "AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.profile_id=profile_versions.profile_id AND r.profile_version=profile_versions.version) "
                "AND NOT EXISTS (SELECT 1 FROM delivery_outbox o WHERE o.profile_id=profile_versions.profile_id "
                "AND o.profile_version<=profile_versions.version AND (o.state IN ('delivered','pending','leased','ambiguous') "
                "OR (o.state='cancelled' AND o.last_error='retention_expired')))",
                (cutoff,),
            )
            counts["profile_versions"] = cur.rowcount
        return counts


def source_stages(conn, row: Mapping[str, Any]) -> dict:
    """Details jobs retain search evidence before they change combined coverage."""
    search = {"status": row.get("status", "unknown"), "reason": row.get("stop_reason")}
    details = "unknown"
    if row.get("source") == "airbnb":
        jobs = [dict(job) for job in conn.execute(
            "SELECT state,last_error,payload_json FROM jobs WHERE kind='airbnb_details' AND json_extract(payload_json,'$.run_id')=?",
            (row["run_id"],))]
        if jobs:
            proofs = {(data.get("search_status"), data.get("search_reason"))
                      for data in (json.loads(job["payload_json"]) for job in jobs)}
            status, reason = next(iter(proofs)) if len(proofs) == 1 else ("unknown", "search_evidence_conflict")
            search = {"status": status, "reason": reason}
            if any(job["state"] == "failed" and job["last_error"] != "details_budget_deferred" for job in jobs):
                details = "failed"
            elif any(job["last_error"] == "details_budget_deferred" for job in jobs):
                details = "budget_deferred"
            elif any(job["state"] in {"pending", "leased"} for job in jobs):
                details = "pending"
            elif all(job["state"] == "complete" for job in jobs):
                details = "complete"
    available = search["status"] == "complete" or (row.get("source") == "airbnb" and
                search["status"] == "partial" and search["reason"] == "page_limit")
    availability = "available" if available else "failed" if search["status"] in {"failed", "partial"} else "pending"
    return {"search_availability": availability, "search_coverage": search, "details_status": details}


def ingest_pages(
    store: RentalStore,
    *, run_id: str,
    source: str,
    pages: Iterable[Iterable[Mapping[str, Any]]],
    profile_id: str,
    profile_version: int,
    checkin: str | None = None,
    checkout: str | None = None,
    guests: int | None = None,
    api_requests: int = 0,
    coverage_status: str = "partial",
    stop_reason: str | None = None,
    now: str | None = None,
    clock: Callable | None = None,
) -> dict[str, Any]:
    """Commit each page independently so later source failures retain earlier discoveries."""
    clock = clock or (lambda: now or utc_now())
    started = _utc(clock())
    if coverage_status not in {"complete", "partial", "failed"}:
        raise ValueError("coverage_status must be complete, partial, or failed")
    stop_reason = _reason(stop_reason)
    if checkin and date.fromisoformat(checkin).isoformat() != checkin:
        raise ValueError("checkin must be ISO date")
    if checkout and date.fromisoformat(checkout).isoformat() != checkout:
        raise ValueError("checkout must be ISO date")
    if (checkin is None) != (checkout is None) or (checkin and checkout <= checkin):
        raise ValueError("checkin and checkout must be supplied as an ordered pair")
    guests = _int(guests, "guests")
    if guests == 0:
        raise ValueError("guests must be positive")
    api_requests = _int(api_requests, "api_requests") or 0
    with store.transaction() as conn:
        conn.execute(
            "INSERT INTO source_run_coverage(run_id,source,started_at_utc,status) VALUES(?,?,?,'running') "
            "ON CONFLICT(run_id,source) DO UPDATE SET started_at_utc=excluded.started_at_utc,finished_at_utc=NULL,status='running',stop_reason=NULL",
            (run_id, source, started),
        )
        conn.execute("UPDATE runs SET status='running',finished_at_utc=NULL WHERE run_id=?", (run_id,))
    seen: set[str] = set()
    received = 0
    pages_seen = 0
    deduped = 0
    try:
        for page in pages:
            page_items = list(page)
            normalized = [_normalized_listing(item) for item in page_items]
            page_ids: set[str] = set()
            page_deduped = 0
            for item in normalized:
                listing_id = item["listing_id"]
                if listing_id in seen or listing_id in page_ids:
                    page_deduped += 1
                page_ids.add(listing_id)
            committed_seen = seen | page_ids
            committed_pages = pages_seen + 1
            committed_received = received + len(page_items)
            committed_deduped = deduped + page_deduped
            with store.transaction() as conn:
                for item in normalized:
                    if item["source"] != source:
                        raise ValueError("page source does not match run source")
                    listing_id = item["listing_id"]
                    stamp = _utc(clock())
                    conn.execute(
                        "INSERT INTO listings(source,listing_id,property_type,original_url,canonical_url,bedrooms,beds,bathrooms,accommodates,first_seen_at_utc,last_seen_at_utc) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(source,listing_id) DO UPDATE SET "
                        "property_type=CASE WHEN excluded.property_type='type_unknown' THEN listings.property_type ELSE excluded.property_type END,original_url=COALESCE(excluded.original_url,listings.original_url),"
                        "canonical_url=COALESCE(excluded.canonical_url,listings.canonical_url),bedrooms=COALESCE(excluded.bedrooms,listings.bedrooms),"
                        "beds=COALESCE(excluded.beds,listings.beds),bathrooms=COALESCE(excluded.bathrooms,listings.bathrooms),"
                        "accommodates=COALESCE(excluded.accommodates,listings.accommodates),last_seen_at_utc=excluded.last_seen_at_utc",
                        (source, listing_id, item["property_type"], item["original_url"], item["canonical_url"],
                         item["attributes"]["bedrooms"], item["attributes"]["beds"], item["attributes"]["bathrooms"], item["attributes"]["accommodates"], stamp, stamp),
                    )
                    conn.execute("UPDATE listings SET title=COALESCE(?,title) WHERE source=? AND listing_id=?",
                                 (item["title"], source, listing_id))
                    conn.execute(
                        "INSERT INTO listing_observations(run_id,source,listing_id,profile_version,stay_key,checkin,checkout,guests,observed_at_utc,quote_amount,quote_kind,quote_currency,monthly_total_amount,monthly_total_currency,stay_total_amount,stay_total_currency,extra_fees_known,total_complete,price_breakdown_json,provenance,completeness,filter_attributes_json) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(run_id,source,listing_id,profile_version,stay_key) DO UPDATE SET "
                        "quote_amount=excluded.quote_amount,quote_kind=excluded.quote_kind,quote_currency=excluded.quote_currency,"
                        "monthly_total_amount=excluded.monthly_total_amount,monthly_total_currency=excluded.monthly_total_currency,"
                        "stay_total_amount=excluded.stay_total_amount,stay_total_currency=excluded.stay_total_currency,"
                        "extra_fees_known=excluded.extra_fees_known,total_complete=excluded.total_complete,"
                        "price_breakdown_json=excluded.price_breakdown_json,provenance=excluded.provenance,"
                        "completeness=excluded.completeness,filter_attributes_json=CASE "
                        "WHEN json_extract(listing_observations.filter_attributes_json,'$.airbnb_shared_room')=1 "
                        "THEN json_set(excluded.filter_attributes_json,'$.airbnb_shared_room',json('true')) "
                        "ELSE excluded.filter_attributes_json END "
                        "WHERE listing_observations.source='airbnb' "
                        "AND excluded.quote_amount IS NOT NULL AND excluded.quote_currency IS NOT NULL "
                        "AND excluded.quote_kind!='unknown' AND (listing_observations.quote_kind='unknown' OR ("
                        "listing_observations.quote_kind='monthly' AND NOT listing_observations.total_complete "
                        "AND excluded.quote_kind='monthly' "
                        "AND instr(';' || listing_observations.provenance || ';',';search_price=display;')>0 "
                        "AND instr(';' || excluded.provenance || ';',';search_price=display;')=0))",
                        (run_id, source, listing_id, profile_version, _json([checkin, checkout, guests]), checkin, checkout, guests, stamp,
                         item["quote_amount"], item["quote_kind"], item["quote_currency"], item["monthly_total_amount"],
                         item["monthly_total_currency"], item["stay_total_amount"], item["stay_total_currency"],
                         item["extra_fees_known"], item["total_complete"], _json(item["price_breakdown"]), item["provenance"], item["completeness"], _json(item["filter_attributes"])),
                    )
                    if item["filter_attributes"].get("airbnb_shared_room") is True:
                        # A duplicate can establish the label without replacing the quote.
                        conn.execute(
                            "UPDATE listing_observations SET filter_attributes_json="
                            "json_set(filter_attributes_json,'$.airbnb_shared_room',json('true')) "
                            "WHERE run_id=? AND source=? AND listing_id=? AND profile_version=? AND stay_key=?",
                            (run_id, source, listing_id, profile_version, _json([checkin, checkout, guests])),
                        )
                detail_calls = 0
                if source == "airbnb":
                    detail_calls = conn.execute(
                        "SELECT COALESCE(SUM(CAST(json_extract(payload_json,'$.detail_api_requests') AS INTEGER)),0) "
                        "FROM jobs WHERE kind='airbnb_details' AND json_extract(payload_json,'$.run_id')=?", (run_id,),
                    ).fetchone()[0]
                conn.execute(
                    "UPDATE source_run_coverage SET api_requests=?,pages_seen=?,received_count=?,unique_count=?,deduped_count=? "
                    "WHERE run_id=? AND source=?",
                    (api_requests + detail_calls, committed_pages, committed_received, len(committed_seen), committed_deduped, run_id, source),
                )
            pages_seen = committed_pages
            received = committed_received
            seen = committed_seen
            deduped = committed_deduped
    except Exception as exc:
        ended = _utc(clock())
        with store.transaction() as conn:
            failed_status = "partial" if pages_seen and not isinstance(exc, sqlite3.Error) else "failed"
            detail_calls = 0
            if source == "airbnb":
                detail_calls = conn.execute(
                    "SELECT COALESCE(SUM(CAST(json_extract(payload_json,'$.detail_api_requests') AS INTEGER)),0) "
                    "FROM jobs WHERE kind='airbnb_details' AND json_extract(payload_json,'$.run_id')=?", (run_id,),
                ).fetchone()[0]
            conn.execute("UPDATE source_run_coverage SET status=?,stop_reason=?,api_requests=?,pages_seen=?,received_count=?,unique_count=?,deduped_count=?,finished_at_utc=? WHERE run_id=? AND source=?", (failed_status, type(exc).__name__, api_requests + detail_calls, pages_seen, received, len(seen), deduped, ended, run_id, source))
            conn.execute("UPDATE runs SET status=?,finished_at_utc=? WHERE run_id=?", (failed_status, ended, run_id))
        if isinstance(exc, sqlite3.Error):
            raise  # Storage failure is not a provider result; the worker must stop.
        return {"status": failed_status, "error": type(exc).__name__, **(store.coverage(run_id, source) or {})}
    ended = _utc(clock())
    final_status = coverage_status
    if final_status == "failed" and pages_seen:
        final_status = "partial"
    if final_status != "complete" and not stop_reason:
        stop_reason = "adapter_incomplete" if final_status == "partial" else "source_failed"
    with store.transaction() as conn:
        conn.execute("UPDATE source_run_coverage SET status=?,stop_reason=?,finished_at_utc=?,last_success_at_utc=? WHERE run_id=? AND source=?", (final_status, stop_reason, ended, ended if final_status == "complete" else None, run_id, source))
        if final_status in {"partial", "failed"}:
            conn.execute("UPDATE runs SET status=?,finished_at_utc=? WHERE run_id=?", (final_status, ended, run_id))
    return {"status": final_status, **(store.coverage(run_id, source) or {})}


def qualify_monthly_total(
    amount: str | None,
    currency: str | None,
    *,
    fees_known: int | None,
    total_complete: int | None,
    max_usd: str = "1000",
    mastercard_db: str | Path | None = None,
    as_of: date | None = None,
    max_rate_age_days: int = 7,
) -> tuple[str, Decimal | None]:
    """Return qualified/over_budget/needs_clarification using only current Mastercard rows."""
    if amount is None or currency is None or fees_known != 1 or total_complete != 1:
        return "needs_clarification", None
    try:
        total = Decimal(amount)
        limit = Decimal(max_usd)
    except InvalidOperation:
        return "needs_clarification", None
    if not total.is_finite() or total < 0 or not limit.is_finite() or limit <= 0:
        return "needs_clarification", None
    if currency == "USD":
        usd_total = total
    else:
        if mastercard_db is None:
            return "needs_clarification", None
        path = Path(mastercard_db).resolve().as_uri() + "?mode=ro"
        try:
            with closing(sqlite3.connect(path, uri=True, timeout=SQLITE_TIMEOUT)) as conn:
                conn.execute("PRAGMA query_only=ON")
                row = conn.execute(
                    "SELECT fx_date,conversion_rate FROM mastercard_rates WHERE base_currency='USD' AND quote_currency=? "
                    "AND api_mode='public_chromedp' AND source_url LIKE '%mastercard.com%' ORDER BY fx_date DESC LIMIT 1",
                    (currency,),
                ).fetchone()
        except sqlite3.Error:
            return "needs_clarification", None
        if not row:
            return "needs_clarification", None
        rate_date = date.fromisoformat(row[0])
        age = (as_of or datetime.now(UTC).date()) - rate_date
        if age < timedelta(0) or age > timedelta(days=max_rate_age_days):
            return "needs_clarification", None
        try:
            rate = Decimal(row[1])
            if not rate.is_finite() or rate <= 0:
                return "needs_clarification", None
            usd_total = total / rate
        except InvalidOperation:
            return "needs_clarification", None
    return ("qualified" if usd_total < limit else "over_budget"), usd_total


def _price_drop_threshold(threshold: Any = "10") -> Decimal:
    if not isinstance(threshold, str) or len(threshold) > 64:
        raise ValueError("invalid_price_drop_threshold_usd")
    try:
        drop = Decimal(threshold)
    except InvalidOperation:
        raise ValueError("invalid_price_drop_threshold_usd") from None
    if not drop.is_finite() or not 0 < drop <= 100000000:
        raise ValueError("invalid_price_drop_threshold_usd")
    return drop


def is_airbnb_display_quote(provenance: str | None) -> bool:
    return "search_price=display" in (provenance or "").split(";")


def _delivery_quote_basis(item: Mapping[str, Any]) -> tuple:
    kind = item.get("quote_kind")
    return (kind, item.get("quote_currency"), item.get("extra_fees_known"), item.get("total_complete"),
            kind == "monthly" and is_airbnb_display_quote(item.get("provenance")))


def _digest_delta(payload: dict[str, Any], baseline: Mapping[tuple[str, str], Mapping[str, Any]], *,
                  allow_new: bool = True, price_drop_threshold_usd: str = "10") -> tuple[dict[str, Any], int]:
    threshold = _price_drop_threshold(price_drop_threshold_usd)
    delta = {**payload, **{field: [] for field in ("qualified", "preliminary_under_budget",
             "needs_clarification", "over_budget", "excluded_property")}}
    changes = 0
    for field in ("qualified", "preliminary_under_budget"):
        for item in payload.get(field, []):
            previous = baseline.get((item["source"], item["listing_id"]))
            if previous is None:
                if not allow_new:
                    continue
                item = {**item, "delta_kind": "new"}
            else:
                basis = _delivery_quote_basis(item)
                if "quotes" in previous:
                    previous = previous["quotes"].get(basis, {})
                same_basis = (previous.get("state", "delivered") == "delivered"
                              and item.get("quote_currency") == "USD"
                              and all(key in previous for key in ("extra_fees_known", "total_complete"))
                              and item.get("quote_kind") in {"monthly", "full_period"}
                              and _delivery_quote_basis(previous) == basis)
                decreased = False
                if same_basis:
                    try:
                        old, new = Decimal(previous["quote_amount"]), Decimal(item["quote_amount"])
                        decreased = old.is_finite() and new.is_finite() and old - new >= threshold
                    except (KeyError, InvalidOperation, TypeError, ValueError):
                        pass
                if not decreased:
                    continue
                item = {**item, "delta_kind": "price_decreased", "previous_quote_amount": previous["quote_amount"]}
            delta[field].append(item)
            changes += 1
    return delta, changes


def airbnb_amenity_facts(raw_amenities: str | None) -> dict[str, set[bool]]:
    try:
        groups = json.loads(raw_amenities or "[]")
    except (json.JSONDecodeError, TypeError):
        return {}
    facts: dict[str, set[bool]] = {}
    for value in _airbnb_amenity_values(groups):
        if isinstance(value, dict) and isinstance(title := value.get("title"), str) and type(value.get("available")) is bool:
            facts.setdefault(title, set()).add(value["available"])
    return facts


def _airbnb_amenity_values(groups):
    for group in groups if isinstance(groups, list) else []:
        values = group.get("values") if isinstance(group, dict) else None
        if isinstance(values, list):
            yield from values


def _airbnb_kitchen_indicator(facts: dict[str, set[bool]]) -> str | None:
    kitchen, kitchenette = facts.get("Kitchen", set()), facts.get("Kitchenette", set())
    if True in kitchen:
        return None
    if kitchenette == {True}:
        return "kitchenette"
    if kitchen == {False}:
        return "no_kitchen" if kitchenette == {False} else "no_full_kitchen"
    return None


def _airbnb_wifi_indicator(facts):
    if facts.get("Wifi") != {False}:
        return None
    if any(True in flags and name.startswith(("Wifi – ", "Fast wifi")) for name, flags in facts.items()):
        return None
    pocket = facts.get("Pocket wifi", set())
    if len(pocket) > 1:
        return None
    return "pocket_only" if True in pocket else "no_wifi"


def _airbnb_card_fields(attrs, raw_amenities):
    facts = airbnb_amenity_facts(raw_amenities)
    fields = {}
    if (place := airbnb_location_label(attrs.get("airbnb_location_label"))) and place.casefold() != "montevideo":
        fields["airbnb_location_label"] = place
    if available := [name for name in AIRBNB_CARD_AMENITIES if facts.get(name) == {True}]:
        fields["airbnb_card_amenities"] = available
    if indicator := _airbnb_kitchen_indicator(facts):
        fields["kitchen_indicator"] = indicator
    if indicator := _airbnb_wifi_indicator(facts):
        fields["wifi_indicator"] = indicator
    return fields


def build_digest(store: RentalStore, *, run_id: str, profile_version: int, config: dict,
                 profile_config: dict, expected: list[str], run_status: str, baseline: dict,
                 digest_type: str, digest_group_key: str | None, scheduled_events: bool,
                 budget_usd, mastercard_db=None, delivery_enabled: bool = True,
                 allow_new: bool | None = None, observations=None, coverage=None, hidden=()) -> tuple[dict, str, int]:
    """Classify persisted observations and apply the shared event delta; never ingest or enqueue."""
    checkin, checkout, guests = (config.get(k) for k in ("checkin", "checkout", "guests"))
    qualified: list[dict[str, Any]] = []
    clarification: list[dict[str, Any]] = []
    preliminary_under_budget: list[dict[str, Any]] = []
    over_budget: list[dict[str, Any]] = []
    excluded_property: list[dict[str, Any]] = []
    for row in store.run_observations(run_id) if observations is None else observations:
        if (row["source"], row["listing_id"]) in hidden:
            continue
        attrs = json.loads(row["filter_attributes_json"])
        if row["source"] == "airbnb" and (
                row.get("airbnb_room_type") == "Shared room" or attrs.get("airbnb_shared_room") is True):
            continue
        selected_type = config.get("property_type", "entire_home_apt")
        excluded = (selected_type != "any" and row["property_type"] != "type_unknown"
                    and row["property_type"] != selected_type)
        if excluded and baseline.get((row["source"], row["listing_id"]), {}).get("candidate_status") not in {"qualified", "preliminary"}:
            continue
        if excluded:
            status, usd_total = "excluded_property", None
        elif row["property_type"] == "type_unknown" and selected_type != "any":
            status, usd_total = "needs_clarification", None
        elif checkin is not None and checkout is not None:
            if (
                guests is not None
                and row["quote_kind"] == "full_period"
                and row["profile_version"] == profile_version
                and row["checkin"] == checkin
                and row["checkout"] == checkout
                and row["guests"] == guests
            ):
                status, usd_total = qualify_monthly_total(
                    row["stay_total_amount"], row["stay_total_currency"],
                    fees_known=row["extra_fees_known"], total_complete=row["total_complete"],
                    max_usd=str(budget_usd or "0"), mastercard_db=mastercard_db,
                )
            else:
                status, usd_total = "needs_clarification", None
        elif row["quote_kind"] == "monthly":
            status, usd_total = qualify_monthly_total(
                row["monthly_total_amount"], row["monthly_total_currency"],
                fees_known=row["extra_fees_known"], total_complete=row["total_complete"],
                max_usd=str(budget_usd or "0"), mastercard_db=mastercard_db,
            )
        else:
            status, usd_total = "needs_clarification", None
        if status == "over_budget" and baseline.get((row["source"], row["listing_id"]), {}).get("candidate_status") not in {"qualified", "preliminary"}:
            continue
        unknown_filter = False
        rejected_filter = False
        for field, minimum in (() if excluded else (("bedrooms", config.get("bedrooms")), ("area_m2", config.get("min_area_m2")))):
            if minimum is not None:
                if attrs.get(field) is None:
                    unknown_filter = True
                elif Decimal(str(attrs[field])) < minimum:
                    rejected_filter = True
        for field in (() if excluded else ("furnished", "pets", "parking")):
            if field in config and (field == "furnished" or config[field]):
                if attrs.get(field) is None:
                    unknown_filter = True
                elif attrs[field] != config[field]:
                    rejected_filter = True
        if not excluded and config.get("districts"):
            if attrs.get("district") is None:
                unknown_filter = True
            elif attrs["district"] not in config["districts"]:
                rejected_filter = True
        if not excluded and config.get("housing_type"):
            if attrs.get("housing_type") is None:
                unknown_filter = True
            elif attrs["housing_type"] != config["housing_type"]:
                rejected_filter = True
        if not excluded and config.get("guarantees"):
            if attrs.get("guarantees") is None:
                unknown_filter = True
            elif not set(attrs["guarantees"]) & set(config["guarantees"]):
                rejected_filter = True
        if rejected_filter:
            continue
        if unknown_filter:
            status, usd_total = "needs_clarification", None
        item = {
            "source": row["source"], "listing_id": row["listing_id"],
            "url": row["canonical_url"] or row["original_url"],
            "property_type": row["property_type"], "title": row["title"],
            "details": json.loads(row.get("details_json", "{}")),
            "district": attrs.get("district"),
            "quote_amount": row["quote_amount"], "quote_kind": row["quote_kind"],
            "quote_currency": row["quote_currency"],
            "monthly_total_amount": row["monthly_total_amount"],
            "monthly_total_currency": row["monthly_total_currency"],
            "stay_total_amount": row["stay_total_amount"], "stay_total_currency": row["stay_total_currency"],
            "price_breakdown": json.loads(row["price_breakdown_json"]), "provenance": row["provenance"],
            "extra_fees_known": row["extra_fees_known"], "total_complete": row["total_complete"],
            "budget_status": status,
        }
        if row["source"] == "airbnb":
            item.update(_airbnb_card_fields(attrs, row.get("airbnb_amenities")))
        if scheduled_events and row["source"] == "airbnb" and row.get("observed_at_utc"):
            item["observed_on"] = row["observed_at_utc"][:10]
        if usd_total is not None:
            item["stay_total_usd" if row["quote_kind"] == "full_period" else "monthly_total_usd"] = format(usd_total, "f")
        if excluded:
            excluded_property.append(item)
        elif status == "over_budget":
            over_budget.append(item)
        elif status == "qualified":
            qualified.append(item)
        elif (checkin and row["quote_kind"] == "monthly" and row["monthly_total_currency"] == "USD"
              and row["monthly_total_amount"] is not None):
            if Decimal(row["monthly_total_amount"]) < Decimal(budget_usd or "0"):
                item["preliminary_monthly_usd"] = row["monthly_total_amount"]
                preliminary_under_budget.append(item)
            elif baseline.get((row["source"], row["listing_id"]), {}).get("candidate_status") in {"qualified", "preliminary"}:
                item["budget_status"] = "over_budget"
                over_budget.append(item)
        else:
            clarification.append(item)
    qualified.sort(key=lambda item: (Decimal(item.get("stay_total_usd", item.get("monthly_total_usd"))), item["source"], item["listing_id"]))
    preliminary_under_budget.sort(key=lambda item: (Decimal(item["preliminary_monthly_usd"]), item["source"], item["listing_id"]))
    payload = {
        "run_id": run_id,
        "profile_version": profile_version,
        "expected_sources": expected,
        "stay": {"checkin": checkin, "checkout": checkout, "guests": guests},
        "budget_usd": str(budget_usd) if budget_usd is not None else None,
        "run_status": run_status,
        "coverage": store.run_coverage(run_id) if coverage is None else coverage,
        "qualified": qualified,
        "preliminary_under_budget": preliminary_under_budget if config.get("include_incomplete") is not False or "months_ahead" in profile_config else [],
        "needs_clarification": clarification if config.get("include_incomplete") is not False else [],
        "over_budget": over_budget,
        "excluded_property": excluded_property,
        "needs_clarification_count": len(clarification),
    }
    change_count = len(qualified) + len(payload["preliminary_under_budget"])
    digest_status = "full"
    if "months_ahead" in profile_config:
        payload["digest_type"] = digest_type
        if digest_type == "morning":
            payload["needs_clarification"] = []
            payload["over_budget"] = []
            payload["excluded_property"] = []
        elif config.get("include_incomplete") is False:
            payload["needs_clarification"] = [item for item in clarification
                                               if baseline.get((item["source"], item["listing_id"]), {}).get("candidate_status") in {"qualified", "preliminary"}]
        if scheduled_events or digest_type == "evening":
            payload, change_count = _digest_delta(payload, baseline, allow_new=(
                allow_new if allow_new is not None else bool(baseline) if scheduled_events else True),
                price_drop_threshold_usd=config.get("price_drop_threshold_usd", "10"))
            if scheduled_events:
                payload["notification_events"] = True
            digest_status = "changed" if change_count else "no_change"
        if digest_group_key is not None:
            payload["digest_group_key"] = digest_group_key
        if not delivery_enabled:
            digest_status = "delivery_off"
    return payload, digest_status, change_count


def run_worker(
    store: RentalStore,
    *,
    run_id: str,
    profile_id: str,
    profile_version: int,
    expected_sources: Iterable[str] | None,
    source_batches: Iterable[Mapping[str, Any]],
    mastercard_db: str | Path | None = None,
    now: str | None = None,
    delivery_enabled: bool = True,
    stay: Mapping[str, Any] | None = None,
    enrich=None,
    digest_type: str = "morning",
    digest_group_key: str | None = None,
    details_session: str | None = None,
    clock: Callable | None = None,
) -> dict[str, Any]:
    """Run the provider-neutral core over normalized batches; sending remains an external seam."""
    clock = clock or (lambda: now or utc_now())
    batches = list(source_batches)
    config = store.profile(profile_id, profile_version)
    profile_config = config
    if expected_sources is None:
        from .control import connected_sources
        raw_expected = connected_sources(config)
    else:
        raw_expected = list(expected_sources) + config.get("required_sources", [])
    if not raw_expected or any(not isinstance(source, str) or not source for source in raw_expected):
        raise ValueError("expected_sources must contain at least one source")
    expected = list(dict.fromkeys(raw_expected))
    if any(not isinstance(batch, Mapping) or not isinstance(batch.get("source"), str) or not batch["source"] for batch in batches):
        raise ValueError("each source batch must name a source")
    sources = [batch["source"] for batch in batches]
    if len(sources) != len(set(sources)) or not set(sources) <= set(expected):
        raise ValueError("source batches must be unique and declared as expected")
    active_version, _ = store.active_profile(profile_id)
    if active_version != profile_version or config.get("paused"):
        raise ValueError("inactive_profile")
    if stay is not None:
        from .control import search_stays, validate_profile
        if "months_ahead" in config:
            if dict(stay) not in search_stays(config, datetime.fromisoformat(_utc(now or clock()).replace("Z", "+00:00"))):
                raise ValueError("invalid_job_stay")
            config = validate_profile({k: v for k, v in config.items() if k not in {"months_ahead", "rolling_start_date"}} | dict(stay))
        elif dict(stay) != {k: config[k] for k in ("checkin", "checkout", "guests") if k in config}:
            raise ValueError("invalid_job_stay")
    checkin, checkout = config.get("checkin"), config.get("checkout")
    guests = config.get("guests")
    if config.get("mode") == "temporary" and (not checkin or not checkout or not guests):
        raise ValueError("missing_stay_dates")
    digest_type = digest_type if "months_ahead" in profile_config else "morning"
    if digest_type not in {"morning", "evening"}:
        raise ValueError("digest_type must be morning or evening")
    _, budget_usd = qualify_monthly_total(
        str(config.get("budget_amount", config.get("budget_usd", "1000"))),
        config.get("budget_currency", "USD"), fees_known=1, total_complete=1,
        max_usd="100000000", mastercard_db=mastercard_db,
    )
    scheduled_events = ("months_ahead" in profile_config and config.get("mode") == "temporary"
                        and bool(digest_group_key and digest_group_key.startswith("scheduled:")))
    baseline = (store.digest_baseline(profile_id, profile_version,
                {"checkin": checkin, "checkout": checkout, "guests": guests}, now=_utc(clock()),
                run_id=run_id, group_key=digest_group_key) if scheduled_events else {})
    store.start_run(run_id, profile_id, profile_version, now=now or _utc(clock()), stay={"checkin": checkin, "checkout": checkout, "guests": guests})
    for batch in batches:
        ingest_pages(
            store, run_id=run_id, source=batch["source"], pages=batch["pages"],
            profile_id=profile_id, profile_version=profile_version, checkin=checkin,
            checkout=checkout, guests=guests, api_requests=int(batch.get("api_requests", 0)),
            coverage_status=str(batch.get("coverage_status", "partial")), stop_reason=batch.get("stop_reason"), clock=clock,
        )
    if enrich is not None:
        enrichment_config = config
        if scheduled_events:
            preview, _, _ = build_digest(
                store, run_id=run_id, profile_version=profile_version, config=config,
                profile_config=profile_config, expected=expected, run_status="partial", baseline=baseline,
                digest_type=digest_type, digest_group_key=digest_group_key, scheduled_events=True,
                budget_usd=budget_usd, mastercard_db=mastercard_db)
            enrichment_config = config | {"_notification_ids": [item["listing_id"]
                for field in ("qualified", "preliminary_under_budget") for item in preview[field]
                if item["source"] == "airbnb"]}
        enrich(store, run_id=run_id, config=enrichment_config | {"_details_session": details_session or digest_group_key or run_id}, now=_utc(clock()))
    run_status = store.finish_run(run_id, expected, now=_utc(clock()))
    if not scheduled_events and "months_ahead" in profile_config and digest_type == "evening":
        baseline = store.digest_baseline(profile_id, profile_version,
                   {"checkin": checkin, "checkout": checkout, "guests": guests}, now=_utc(clock()))
    with closing(store.connect()) as conn:
        hidden = hidden_identities(conn)
    payload, digest_status, change_count = build_digest(
        store, run_id=run_id, profile_version=profile_version, config=config,
        profile_config=profile_config, expected=expected, run_status=run_status, baseline=baseline,
        digest_type=digest_type, digest_group_key=digest_group_key, scheduled_events=scheduled_events,
        budget_usd=budget_usd, mastercard_db=mastercard_db, delivery_enabled=delivery_enabled, hidden=hidden)
    with store.connect() as conn:
        search = {row["source"]: source_stages(conn, row)["search_coverage"]["status"]
                  for row in payload["coverage"]}
    payload["search_status"] = run_status if run_status == "failed" else (
        "complete" if all(search.get(source) == "complete" for source in expected) else "partial")
    if "months_ahead" in profile_config:
        store.record_digest(run_id, digest_type, digest_status, change_count)
    message_key = store.enqueue_delivery(profile_id, profile_version, payload, batch_key=run_id, now=_utc(clock())) if delivery_enabled and (digest_status != "no_change") else None
    if config.get("notifications_enabled") and "months_ahead" not in profile_config:
        from .control import notify_source
        coverage = {row["source"]: row for row in payload["coverage"]}
        for source in expected:
            row = coverage.get(source, {})
            with store.connect() as conn:
                stages = source_stages(conn, row)
            if stages["search_availability"] == "pending":
                continue
            notify_source(store, profile_id=profile_id, profile_version=profile_version,
                          source=source, healthy=stages["search_availability"] == "available",
                          reason=stages["search_coverage"]["reason"] or "ok", now=_utc(clock()), delivery_enabled=delivery_enabled)
    return {"run_status": run_status, "message_key": message_key, "payload": payload,
            "digest_type": digest_type if "months_ahead" in profile_config else None,
            "digest_status": digest_status if "months_ahead" in profile_config else None,
            "digest_change_count": change_count}
