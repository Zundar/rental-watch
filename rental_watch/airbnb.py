"""Bounded pyairbnb search; only normalized candidates cross into the worker."""
from __future__ import annotations

import contextlib
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from functools import partial
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import re
import tempfile
import time
from urllib.parse import urlencode, urlparse

from .telemetry import provider_env
from .core import _normalized_listing, airbnb_location_label, airbnb_shared_search_title, qualify_monthly_total

UPSTREAM_SHA = "1ee4151d7fcc2fc02dca1985753b67b0d45b2877"
SEARCH_HASH = "58d7ae3d927963c14176145186ec1f28814c942d7203b5bd179a77b161566263"
SEARCH_REQUEST_LIMIT = 20
AIRBNB_RUN_REQUEST_LIMIT = 30
COMPARISON_RUN_REQUEST_LIMIT = 40
HTTP_TIMEOUT_SECONDS = 15
MAX_SECONDS = 90
MAX_RESPONSE_BYTES = 2 * 1024 * 1024
BBOX = {"sw_lat": -34.9380585, "sw_lng": -56.3770277,
        "ne_lat": -34.7308398, "ne_lng": -56.0179155}


def search_url(config):
    checkin, checkout, guests = config.get("checkin"), config.get("checkout"), config.get("guests")
    if not checkin or not checkout or type(guests) is not int or guests < 1:
        raise ValueError("missing_stay_dates")
    start, end = date.fromisoformat(checkin), date.fromisoformat(checkout)
    if start.isoformat() != checkin or end.isoformat() != checkout or end <= start:
        raise ValueError("invalid_stay_dates")
    params = {"query": "Montevideo, Uruguay", "place_id": "ChIJ0_c7xv-An5URmexbNS4bMms",
              **BBOX, "zoom": 13, "checkin": checkin, "checkout": checkout, "adults": guests,
              "children": 0, "infants": 0}
    room_type = config.get("room_type", "Entire home/apt")
    if room_type not in {None, "Entire home/apt", "Private room"}:
        raise ValueError("invalid_room_type")
    if room_type is not None:
        params["room_types[]"] = room_type
    price_max = config.get("price_max")
    if price_max is not None:
        if type(price_max) is not int or price_max < 0:
            raise ValueError("invalid_price_max")
        if price_max:
            params["price_max"] = price_max
    if config.get("bedrooms"):
        params["min_bedrooms"] = config["bedrooms"]
    return "https://www.airbnb.com/s/Montevideo--Uruguay/homes?" + urlencode(params)


def search_parameters(config):
    """Use the observed 2026-11-10 StaysSearch contract, keeping explicit stays."""
    from pyairbnb import search

    names = {"room_types": "roomTypes", "price_max": "priceMax", "min_bedrooms": "minBedrooms"}
    params = {names.get(p["filterName"], p["filterName"]): p["filterValues"]
              for p in search.url_to_raw_params(search_url(config))
              if p["filterName"] not in {"datePickerType", "searchByMap", "zoomLevel"}}
    try:
        items_per_grid = int(os.environ.get("RENTAL_WATCH_AIRBNB_ITEMS_PER_GRID", "50"))
    except ValueError:
        raise ValueError("invalid_airbnb_items_per_grid") from None
    if not 1 <= items_per_grid <= 100:
        raise ValueError("invalid_airbnb_items_per_grid")
    params.update(version=["1.8.8"], itemsPerGrid=[str(items_per_grid)], priceFilterInputType=["1"],
                  refinementPaths=["/homes"], tabId=["home_tab"])
    order = [f"{name}:{params[key][0]}" for name, key in
             (("room_types", "roomTypes"), ("price_max", "priceMax"), ("min_bedrooms", "minBedrooms"))
             if key in params]
    if order:
        params["selectedFilterOrder"] = order
    return [{"filterName": name, "filterValues": values} for name, values in params.items()]


def search_page(*, api_key, cursor, raw_params):
    """Keep upstream parsing; form the current search/map envelope in this adapter."""
    from curl_cffi import requests
    from pyairbnb import search

    request = dict(cursor=cursor, requestedPageType="STAYS_SEARCH", metadataOnly=False,
                   treatmentFlags=["upfront_pricing_enabled", "feed_map_decouple_m11_treatment",
                       "recommended_amenities_2024_treatment_b", "filter_redesign_2024_treatment",
                       "filter_reordering_2024_roomtype_treatment", "p2_category_bar_removal_treatment",
                       "selected_filters_2024_treatment", "recommended_filters_2024_treatment_b",
                       "m13_search_input_phase2_treatment", "m13_search_input_services_enabled",
                       "m13_2025_experiences_p2_treatment", "homes_p25_refresh_2025_treatment"])
    payload = {"operationName": "StaysSearch",
               "extensions": {"persistedQuery": {"version": 1, "sha256Hash": SEARCH_HASH}},
               "variables": {
                   "staysSearchRequest": request | {"maxMapItems": 9999, "rawParams": raw_params},
                   "staysMapSearchRequestV2": request | {"rawParams": [p for p in raw_params if p["filterName"] != "itemsPerGrid"]}}}
    response = requests.post(
        "https://www.airbnb.com/api/v3/StaysSearch/" + SEARCH_HASH + "?operationName=StaysSearch&locale=en&currency=USD",
        json=payload, headers=search.headers_global | {"X-Airbnb-Api-Key": api_key}, impersonate="chrome124", timeout=HTTP_TIMEOUT_SECONDS)
    return response.json()


def next_search_cursor(pagination, page):
    if "pageCursors" not in pagination:
        return pagination["nextPageCursor"]
    cursors = pagination["pageCursors"]
    if not isinstance(cursors, list) or len(cursors) > 1000 or any(
            not isinstance(value, str) or not value or len(value) > 4096 for value in cursors):
        raise ValueError("invalid_cursor")
    # The current API supplies cursors for every page, including page one.
    return cursors[page] if page < len(cursors) else None


def search_location(coordinates, eyebrow_location):
    coords = coordinates if isinstance(coordinates, dict) else {}
    lat, lng = coords.get("latitude"), coords.get("longitud")
    inside = (type(lat) in {int, float} and type(lng) in {int, float}
              and BBOX["sw_lat"] <= lat <= BBOX["ne_lat"] and BBOX["sw_lng"] <= lng <= BBOX["ne_lng"])
    attrs = {"location": {"latitude": lat, "longitude": lng}} if inside else {}
    if label := airbnb_location_label(eyebrow_location):
        attrs["airbnb_location_label"] = label
    return attrs, inside


def normalize(card, config, *, page, cursor, request_identity, display_price=None, eyebrow_location=None):
    """Monthly display quote is evidence, never a complete full-stay total."""
    listing_id = card.get("room_id")
    if type(listing_id) is int:
        listing_id = str(listing_id)
    if not isinstance(listing_id, str) or not listing_id.isascii() or not listing_id.isdigit() or int(listing_id) <= 0:
        raise ValueError("invalid_listing_id")
    expected = {k: config[k] for k in ("checkin", "checkout", "guests")}
    identity_known = request_identity == expected
    price = card.get("price")
    price = price if isinstance(price, dict) else {}
    unit = price.get("unit")
    unit = unit if isinstance(unit, dict) else {}
    lines = price.get("break_down")
    lines = lines if isinstance(lines, list) and all(isinstance(line, dict) for line in lines) else []
    total = None
    currency_ok = unit.get("curency_symbol") in {"$", "USD", "US$"}
    try:
        totals = [Decimal(str(line["amount"])) for line in lines
                  if line.get("description") == "Monthly total"]
        parts = [Decimal(str(line["amount"])) for line in lines
                 if line.get("description") != "Monthly total"]
        currency_ok = currency_ok and all(line.get("currency") in {"$", "USD", "US$"} for line in lines)
        if (identity_known and currency_ok and unit.get("qualifier") == "monthly"
                and len(totals) == 1 and parts and all(x.is_finite() for x in totals + parts)
                and totals[0] > 0 and abs(sum(parts) - totals[0]) <= Decimal("0.01")):
            total = format(totals[0], "f")
    except (KeyError, TypeError, InvalidOperation):
        pass  # Keep the ID even when the quote cannot be verified.
    display_quote = False
    primary = display_price.get("primaryLine") if isinstance(display_price, dict) else None
    if (total is None and identity_known and price.get("break_down") == [] and isinstance(primary, dict)
            and not display_price.get("explanationData")
            and primary.get("__typename") == "QualifiedDisplayPriceLine"
            and primary.get("qualifier") == "month"
            and not (primary.get("originalPrice") or primary.get("discountedPrice"))):
        amount = primary.get("price")
        if isinstance(amount, str) and re.fullmatch(r"\$(?:[0-9]{1,8}|[0-9]{1,3}(?:,[0-9]{3}){1,2})(?:\.[0-9]{2})?", amount):
            value = Decimal(amount[1:].replace(",", ""))
            if value > 0:
                total = format(value, "f")
                display_quote = True
    location_attrs, inside = search_location(card.get("coordinates"), eyebrow_location)
    cursor_hash = hashlib.sha256(cursor.encode()).hexdigest()[:16] if cursor else "first"
    request_hash = hashlib.sha256(json.dumps(request_identity, sort_keys=True).encode()).hexdigest()[:16]
    item = {"source": "airbnb", "listing_id": listing_id, "property_type": "type_unknown",
            "canonical_url": "https://www.airbnb.com/rooms/" + listing_id,
            "title": safe_text(card.get("title")),
            "price": {"quote_amount": total, "quote_currency": "USD" if total else None,
                      "quote_kind": "monthly" if total else "unknown",
                      "monthly_total_amount": total, "monthly_total_currency": "USD" if total else None,
                      "extra_fees_known": None, "total_complete": False,
                      "completeness": "partial" if total else "unknown",
                      "provenance": f"pyairbnb:{UPSTREAM_SHA};page={page};cursor={cursor_hash};request={request_hash};identity={int(identity_known)};bbox={int(inside)}"}}
    if display_quote:
        item["price"]["provenance"] += ";search_price=display"
    item["attributes"] = location_attrs | {"airbnb_shared_room": airbnb_shared_search_title(item["title"])}
    _normalized_listing(item)
    return item, inside



PRICE_HASH = "b4e68e2374e453d598e4cdf9dad60447bd1b64372e8d6deb80df3cd11d3e84db"
DETAIL_CANDIDATES = 3
METADATA_REQUEST_LIMIT = 20
METADATA_COOLDOWN_HOURS = int(os.environ.get("RENTAL_WATCH_METADATA_COOLDOWN_HOURS", "10"))
if not 1 <= METADATA_COOLDOWN_HOURS <= 168:
    raise ValueError("invalid_metadata_cooldown_hours")
DETAIL_SECONDS = 60
DETAIL_RUN_REQUEST_LIMIT = 20


def safe_text(value, limit=200):
    return value if isinstance(value, str) and value and len(value) <= limit and not any(ord(c) < 32 for c in value) else None


def price_book_it(data):
    node = data.get("data", {}).get("node") if isinstance(data, dict) and isinstance(data.get("data"), dict) else None
    presentation = node.get("pdpPresentation") if isinstance(node, dict) else None
    return presentation.get("bookIt") if isinstance(presentation, dict) else None


def parse_price_quote(data):
    from pyairbnb import price

    if isinstance(data, dict) and data.get("errors"):
        raise ValueError("price_graphql_error")
    book_it = price_book_it(data)
    availability = book_it.get("availability") if isinstance(book_it, dict) else None
    if not isinstance(availability, dict) or type(availability.get("isAvailable")) is not bool:
        raise ValueError("invalid_price_availability")
    if not availability["isAvailable"]:
        raise price.UnavailableError("listing_unavailable")
    structured = book_it.get("structuredDisplayPrice")
    explanation = structured.get("explanationData") if isinstance(structured, dict) else None
    groups = explanation.get("priceDetails") if isinstance(explanation, dict) else None
    if not isinstance(groups, list):
        raise ValueError("invalid_price_details")
    lines = {}
    for group in groups:
        if not isinstance(group, dict) or not isinstance(group.get("items"), list):
            raise ValueError("invalid_price_details")
        for item in group["items"]:
            if (not isinstance(item, dict) or not isinstance(item.get("description"), str)
                    or not item["description"] or not isinstance(item.get("priceString"), str)
                    or re.fullmatch(r"-?\$[0-9]+(?:,[0-9]{3})*(?:\.[0-9]{2})?", item["priceString"]) is None
                    or item["description"] in lines):
                raise ValueError("invalid_price_details")
            lines[item["description"]] = item["priceString"]
    if not lines:
        raise ValueError("missing_price_details")
    return {"raw": [], "main": {"details": lines}}


def price_response_shape(data):
    """Keep bounded diagnostic fields; sidebar now denotes the BookIt container."""
    book_it = price_book_it(data)
    structured = book_it.get("structuredDisplayPrice") if isinstance(book_it, dict) else None
    explanation = structured.get("explanationData") if isinstance(structured, dict) else None
    groups = explanation.get("priceDetails") if isinstance(explanation, dict) else None
    return {"response": "observed" if isinstance(book_it, dict) else "missing_book_it",
            "sidebar": isinstance(book_it, dict), "structured": isinstance(structured, dict),
            "details": isinstance(groups, list), "detail_groups": min(len(groups), 100) if isinstance(groups, list) else 0,
            "detail_items": min(100, sum(len(g["items"]) for g in groups
                if isinstance(g, dict) and isinstance(g.get("items"), list))) if isinstance(groups, list) else 0,
            "raw_groups": 0}


def checkpoint_failure(batch, output, exc, *, stage, started, replace=False, **numbers):
    """Retain the first precise failure before the outer catch reduces stop_reason."""
    try:
        from .telemetry import exception_fields, failure_fields, save_private_diagnostic
        response_fields = batch.setdefault("_response_diagnostic", {})
        new_detail = "detail_status" not in response_fields
        if new_detail:
            response_fields.update(save_private_diagnostic(
                exc, body=batch.get("_response_body"), response_headers=batch.get("_response_headers"),
                response_limited=response_fields.get("response_limited", False),
                fields=exception_fields(exc, stage=stage) | response_fields | numbers))
        if replace or "failure" not in batch or new_detail:
            fields = exception_fields(exc, stage=stage)
            fields.update(batch.get("_response_diagnostic", {}))
            fields.update(duration_ms=round((time.monotonic() - started) * 1000), **numbers)
            fields = failure_fields(fields)
            if replace or "failure" not in batch:
                batch["failure"] = fields
            output.write(json.dumps({"failure": fields}) + "\n")
            output.flush()
    except Exception:
        pass


@contextlib.contextmanager
def checkpoint_errors(result):
    """Report reader/record-dispatch failures before preserving their original exception."""
    try:
        yield
    except Exception as exc:
        try:
            from .telemetry import exception_fields, report_failure, failure_fields
            fields = exception_fields(exc, stage="checkpoint")
            fields["api_requests"] = result.get("api_requests", 0)
            result["failure"] = failure_fields(fields)
            report_failure(result["failure"])
        except Exception:
            pass  # Diagnostics must not replace the original reader exception.
        raise


def retry_after_seconds(value):
    if not isinstance(value, str) or len(value) > 128:
        return None
    value = value.strip()
    try:
        if re.fullmatch(r"[0-9]{1,10}", value):
            seconds = int(value)
        else:
            stamp = parsedate_to_datetime(value)
            if stamp.tzinfo is None:
                return None
            seconds = max(0, int((stamp - datetime.now(UTC)).total_seconds()))
        return seconds if 0 <= seconds <= 2147483647 else None
    except (ValueError, TypeError, OverflowError):
        return None


def http_error_fields(value):
    """Project child/provider diagnostics onto finite fields before log export."""
    if (not isinstance(value, dict) or not isinstance(value.get("stage"), str) or
            value["stage"] not in {"homepage", "search", "metadata", "price"}):
        return None
    status, used, limit = (value.get(key) for key in ("status", "api_requests", "request_limit"))
    if (any(type(x) is not int for x in (status, used, limit)) or
            not 100 <= status <= 599 or status == 200 or not 1 <= used <= limit <= (COMPARISON_RUN_REQUEST_LIMIT if value["stage"] in {"homepage", "search"} else DETAIL_RUN_REQUEST_LIMIT)):
        return None
    result = {"stage": value["stage"], "status": status, "api_requests": used, "request_limit": limit}
    from .telemetry import failure_fields
    fields = failure_fields(value)
    result.update({key: fields[key] for key in ("response_bytes", "response_limited", "provider_error_code", "detail_status", "diagnostic_id",
                  "search_variant", "search_page", "search_cursor_hash", "search_room_type", "search_price_max", "search_guests") if key in fields})
    seconds = value.get("retry_after_seconds")
    if type(seconds) is int and 0 <= seconds <= 2147483647:
        result["retry_after_seconds"] = seconds
    request_id = value.get("request_id")
    if isinstance(request_id, str) and len(request_id) in {32, 36} and re.fullmatch(r"(?:[0-9a-fA-F]{32}|[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12})", request_id):
        result["request_id"] = request_id.lower()
    return result


def log_http_error(value, *, run_id):
    from . import telemetry

    try:
        diagnostic = http_error_fields(value)
        if diagnostic:
            telemetry.event("rental.airbnb.http_error", run_id=run_id, **diagnostic)
    except Exception:
        pass  # Log export must not change collection or persisted outcomes.


def log_http_timing(value):
    from .telemetry import event

    if not isinstance(value, dict):
        return
    stage, outcome, duration = (value.get(key) for key in ("stage", "outcome", "duration_ms"))
    if (stage not in ("homepage", "search", "metadata", "price")
            or outcome not in ("ok", "timeout", "transport_error", "http_error", "deadline")
            or type(duration) is not int or not 0 <= duration <= MAX_SECONDS * 1000):
        return
    variant = value.get("variant")
    fields = {"variant": variant} if stage == "search" and variant in ("C", "D", "E", "single") else {}
    event("rental.airbnb.http", stage=stage, outcome=outcome, duration_ms=duration, **fields)


def log_deadline_request(request, *, stopped, limit):
    if not isinstance(request, dict) or type(request.get("started")) not in (int, float):
        return
    elapsed = stopped - request["started"]
    if elapsed >= 0:
        log_http_timing(request | {"outcome": "deadline", "duration_ms": round(min(elapsed, limit) * 1000)})


@contextlib.contextmanager
def bounded_http(batch, output, *, limit, details_mode=False, background_metadata=False, on_request=None, on_http_error=None):
    from curl_cffi import requests
    from curl_cffi.curl import CURL_WRITEFUNC_ERROR
    original_request = requests.request
    original_session = requests.Session.request
    original_get, original_post = requests.get, requests.post

    def bounded_request(method, url, *, session=None, **kwargs):
        batch.pop("_response_diagnostic", None)
        batch.pop("_response_body", None)
        batch.pop("_response_headers", None)
        batch.pop("_details_http_ok", None)
        parsed = urlparse(url)
        if parsed.scheme != "https" or parsed.hostname != "www.airbnb.com" or not (
                parsed.path in {"", "/"} or (not details_mode and parsed.path.startswith("/api/v3/StaysSearch/"))
                or (details_mode and re.fullmatch(r"/rooms/[0-9]+", parsed.path))):
            raise RuntimeError("unexpected_endpoint")
        if batch["api_requests"] >= limit:
            raise RuntimeError("request_limit")
        if on_request:
            on_request()
        retry = batch.pop("_retry_dispatch", None)
        body = bytearray()
        response_limited = False

        def receive(chunk):
            nonlocal response_limited
            if len(body) + len(chunk) > MAX_RESPONSE_BYTES:
                response_limited = True
                return CURL_WRITEFUNC_ERROR
            body.extend(chunk)
            return len(chunk)

        kwargs.update(timeout=HTTP_TIMEOUT_SECONDS, allow_redirects=False, content_callback=receive)
        stage = ("metadata" if parsed.path.startswith("/rooms/") else
                 "search" if parsed.path.startswith("/api/v3/StaysSearch/") else "homepage")
        context = batch.get("_search_context", {}) if stage == "search" else {}
        started = None
        identity = {"stage": stage}
        if "search_variant" in context:
            identity["variant"] = context["search_variant"]

        if retry is None:
            started = time.monotonic()
            batch["api_requests"] += 1
            output.write(json.dumps({"api_requests": batch["api_requests"],
                                     "http_started": identity | {"started": started}}) + "\n")
            output.flush()

        def record_timing(outcome):
            timing = identity | {"outcome": outcome, "duration_ms": round((time.monotonic() - started) * 1000)}
            record = {"http_timing": timing}
            if retry is not None:
                _, stats = retry
                record.update(api_requests=batch["api_requests"],
                              variant=stats | {"api_requests": stats["api_requests"] + 1})
            output.write(json.dumps(record) + "\n")
            output.flush()

        def dispatch(active_session):
            nonlocal started
            if retry is not None:
                deadline, _ = retry
                # Previously saved pages stay durable even if the retry never returns.
                output.flush()
                dispatch_at = time.monotonic()
                if dispatch_at + HTTP_TIMEOUT_SECONDS >= deadline:
                    raise RuntimeError("page_retry_deadline")
                started = dispatch_at
                batch["api_requests"] += 1
            return original_session(active_session, method, url, **kwargs)

        try:
            if session is None:
                with requests.Session() as active_session:
                    response = dispatch(active_session)
            else:
                response = dispatch(session)
        except Exception as exc:
            if started is None:
                raise
            record_timing("timeout" if isinstance(exc, (TimeoutError, requests.exceptions.Timeout)) else "transport_error")
            batch["_response_body"] = body if body else None
            batch["_response_diagnostic"] = dict(context, response_bytes=len(body), response_limited=response_limited, provider_error_code="unknown")
            checkpoint_failure(batch, output, exc, stage=stage, started=started, replace=True,
                               api_requests=batch["api_requests"], request_limit=limit)
            raise
        if background_metadata and stage == "metadata" and response.status_code == 429:
            try:
                wait_seconds = retry_after_seconds(response.headers.get("Retry-After"))
            except (AttributeError, TypeError, ValueError):
                wait_seconds = None
            rate_limit = {"stage": "metadata", "status": 429, "api_requests": batch["api_requests"],
                          "request_limit": limit, "retry_after_seconds": wait_seconds}
            # Keep the provider deadline even when the child cannot finish diagnostics.
            output.write(json.dumps({"metadata_429": rate_limit,
                "metadata_429_listing_id": parsed.path.rsplit("/", 1)[-1]}) + "\n")
            output.flush()
        record_timing("ok" if response.status_code == 200 else "http_error")
        response.content = bytes(body)
        batch["_response_body"] = response.content
        try:
            batch["_response_headers"] = getattr(response, "headers", None)
        except Exception:
            pass  # Header diagnostics must not replace the request outcome.
        batch["_response_diagnostic"] = dict(context, response_bytes=len(body), response_limited=response_limited, provider_error_code="unknown")
        if response.status_code != 200:
            if on_http_error:
                on_http_error(response.status_code, stage)
            try:
                data = json.loads(response.content)
                if isinstance(data, dict) and "error_code" in data:
                    from .telemetry import failure_fields
                    batch["_response_diagnostic"]["provider_error_code"] = failure_fields({"provider_error_code": data["error_code"]})["provider_error_code"]
            except Exception:
                pass  # Diagnostics must not replace the original HTTP failure.
            exc = RuntimeError("http_" + str(response.status_code))
            try:
                raise exc
            except RuntimeError:
                checkpoint_failure(batch, output, exc, stage=stage, started=started,
                                   replace=True, http_status=response.status_code,
                                   api_requests=batch["api_requests"], request_limit=limit)
            try:
                stage = ("metadata" if parsed.path.startswith("/rooms/") else
                         "search" if parsed.path.startswith("/api/v3/StaysSearch/") else "homepage")
                headers = getattr(response, "headers", {})
                diagnostic = http_error_fields({
                    **batch["_response_diagnostic"],
                    "stage": stage, "status": response.status_code,
                    "api_requests": batch["api_requests"], "request_limit": limit,
                    "retry_after_seconds": retry_after_seconds(headers.get("Retry-After")),
                    "request_id": headers.get("X-Airbnb-Request-Id") or headers.get("X-Request-Id"),
                })
                output.write(json.dumps({"http_error": diagnostic}) + "\n")
                output.flush()
            except Exception:
                pass  # Diagnostics must not replace the original HTTP failure.
            raise exc
        if details_mode:
            batch["_details_http_ok"] = True
        return response

    requests.get = lambda url, **kwargs: bounded_request("GET", url, **kwargs)
    requests.post = lambda url, **kwargs: bounded_request("POST", url, **kwargs)
    requests.Session.request = lambda session, method, url, **kwargs: bounded_request(method, url, session=session, **kwargs)
    try:
        yield
    finally:
        batch.pop("_response_diagnostic", None)
        batch.pop("_response_body", None)
        batch.pop("_response_headers", None)
        requests.request = original_request
        requests.get, requests.post = original_get, original_post
        requests.Session.request = original_session

def run_request_limit(mode):
    return COMPARISON_RUN_REQUEST_LIMIT if mode == "compare" else AIRBNB_RUN_REQUEST_LIMIT


def search_request_limit(config):
    mode = config.get("scheduled_airbnb_search")
    return run_request_limit(mode) if mode in {"c", "compare"} else SEARCH_REQUEST_LIMIT


def comparison_summary(ids, statuses, batch, *, homepage_retried=None):
    c, d, e = (ids.get(v, set()) for v in "CDE")
    additional = (d | e) - c
    result = {"c": len(c), "d": len(d), "e": len(e), "additional": len(additional),
              "additional_ids": sorted(additional), "requests": batch["api_requests"],
              "complete": batch["coverage_status"] == "complete",
              "variant_status": dict.fromkeys("CDE", "not_started") | statuses,
              "reason": batch["stop_reason"]}
    if homepage_retried is not None:
        result["homepage_retried"] = homepage_retried
    return result


def search_price_shape(display_price):
    def field_names(value):
        if not isinstance(value, dict):
            return []
        return sorted(key for key in value if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,39}", key))[:12]

    primary = display_price.get("primaryLine")
    qualifier = primary.get("qualifier") if isinstance(primary, dict) else None
    return {
        "price_fields": field_names(display_price), "primary_fields": field_names(primary),
        "qualifier": qualifier if isinstance(qualifier, str) and re.fullmatch(r"[a-z]{1,24}", qualifier) else "unknown",
    }


def search_page_cards(raw):
    result = raw["data"]["presentation"]["staysSearch"]["results"]
    cards = result["searchResults"]
    pagination = result["paginationInfo"]
    if (not isinstance(cards, list) or len(cards) > 200 or not isinstance(pagination, dict)
            or not {"pageCursors", "nextPageCursor"} & pagination.keys()):
        raise ValueError("invalid_page")
    return cards, pagination


def parse_search_card(card, display_price, config, *, page, cursor, identity, report_failure):
    from pyairbnb import standardize

    try:
        # Upstream can fail or skip one malformed card.
        with contextlib.redirect_stdout(io.StringIO()):
            standardized = standardize.from_search({
                "data": {"presentation": {"staysSearch": {"results": {"searchResults": [card]}}}},
            })
        if len(standardized) != 1:
            raise ValueError("unparsed_card")
        return normalize(standardized[0], config, page=page, cursor=cursor,
                         request_identity=identity, display_price=display_price,
                         eyebrow_location=card.get("eyebrowLocation"))
    except (ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
        report_failure(exc)
        try:
            listing_id = standardize.decode_listing_id(card["demandStayListing"]["id"])
            item, _ = normalize({"room_id": listing_id}, config, page=page, cursor=cursor, request_identity=identity)
            return item, False
        except (ValueError, TypeError, KeyError, IndexError, AttributeError):
            return None, False  # No stable ID exists to persist.


def parse_search_page(raw, config, *, page, cursor, identity, report_failure):
    cards, pagination = search_page_cards(raw)
    items = []
    search_price = {"cards": len(cards), "with_block": 0, "parsed": 0}
    price_shape = None
    has_parse_error = False
    for card in cards:
        display_price = card.get("structuredDisplayPrice") if isinstance(card, dict) else None
        if isinstance(display_price, dict) and display_price:
            search_price["with_block"] += 1
            if price_shape is None:
                price_shape = search_price_shape(display_price)
        item, inside = parse_search_card(card, display_price, config, page=page, cursor=cursor,
                                         identity=identity, report_failure=report_failure)
        if item is not None:
            search_price["parsed"] += item["price"]["monthly_total_amount"] is not None
            items.append(item)
        has_parse_error = has_parse_error or not inside
    return items, pagination, search_price, price_shape, has_parse_error


def collect(config, checkpoint):
    """Child process contains upstream output and has a hard parent deadline."""
    from curl_cffi.requests.exceptions import Timeout
    from pyairbnb import api

    batch = {"source": "airbnb", "coverage_status": "failed", "stop_reason": "source_failed", "api_requests": 0}
    variants = [("single", config)]
    request_limit = search_request_limit(config)
    if mode := config.get("scheduled_airbnb_search"):
        config = config | {"price_max": 1500}
        variants = [("C", config)]
        if mode == "compare":
            variants += [("D", config | {"room_type": "Private room"}),
                         ("E", config | {"room_type": "Entire home/apt"})]
    elif (config.get("mode") == "temporary" and config.get("room_type", "Entire home/apt") is None
            and config.get("price_max") == 2000 and config.get("property_type") == "any"
            and config.get("budget_currency", "USD") == "USD"
            and Decimal(str(config.get("budget_amount", config.get("budget_usd", "0")))) == 1000):
        variants = [("C", config), ("D", config | {"room_type": "Private room"}),
                    ("E", config | {"room_type": "Entire home/apt", "price_max": 1000})]
    unique, problems = set(), []
    states = []
    stats = None
    stage, started = "preflight", time.monotonic()
    homepage_retried = False
    retry_page = None
    retry_started = False
    search_deadline = config.get("_search_deadline", started + MAX_SECONDS)
    with checkpoint.open("w") as output, bounded_http(batch, output, limit=request_limit):
        report_parse_failure = partial(checkpoint_failure, batch, output, stage="search_parse", started=started)
        try:
            identity = {k: config[k] for k in ("checkin", "checkout", "guests")}
            prepared = [(variant, filters, search_parameters(filters)) for variant, filters in variants]
            stage = "homepage"
            try:
                api_key = api.get("", timeout=HTTP_TIMEOUT_SECONDS)
            except (Timeout, TimeoutError):
                if (not (config.get("scheduled_search") or config.get("scheduled_airbnb_search"))
                        or batch["api_requests"] >= request_limit
                        or time.monotonic() - started + HTTP_TIMEOUT_SECONDS >= MAX_SECONDS):
                    raise
                homepage_retried = True
                api_key = api.get("", timeout=HTTP_TIMEOUT_SECONDS)
            for variant, filters, params in prepared:
                states.append({"variant": variant, "params": params, "filters": filters,
                               "cursor": "", "seen": set(), "ids": set(), "received": 0,
                               "stats": {"variant": variant, "raw_unique": 0,
                                         "new_unique_vs_previous_passes": 0, "duplicates": 0,
                                         "unique": len(unique), "pages": 0, "api_requests": 0}})
            # One page per active variant; exhausted cursors leave the budget to the rest.
            while True:
                if all(state["cursor"] is None for state in states):
                    if (retry_page is None or retry_started or batch["api_requests"] >= request_limit
                            or time.monotonic() + HTTP_TIMEOUT_SECONDS >= search_deadline):
                        break
                    state, cursor = retry_page
                    state["cursor"] = cursor
                    retry_started = True
                    batch["_retry_dispatch"] = (search_deadline, state["stats"])
                    problems.remove("Timeout")
                if batch["api_requests"] >= request_limit:
                    problems.append("page_limit")
                    break
                for state in states:
                    if state["cursor"] is None or batch["api_requests"] >= request_limit:
                        continue
                    variant, raw_params = state["variant"], state["params"]
                    cursor, seen, raw_ids = state["cursor"], state["seen"], state["ids"]
                    stats = state["stats"]
                    stats.update(unique=len(unique), status="partial")
                    page = stats["pages"] + 1
                    requests_before = batch["api_requests"]
                    # Keep the previous timeout on disk until the retry yields an outcome.
                    if "_retry_dispatch" not in batch:
                        output.write(json.dumps({"variant": stats}) + "\n")
                        output.flush()
                    stage = "search"
                    batch["_search_context"] = dict(search_variant=variant, search_page=page,
                        search_cursor_hash=hashlib.sha256(cursor.encode()).hexdigest()[:16] if cursor else "first",
                        search_room_type=state["filters"].get("room_type", "Entire home/apt") or "any",
                        search_price_max=state["filters"].get("price_max"), search_guests=config.get("guests"))
                    try:
                        raw = search_page(api_key=api_key, cursor=cursor, raw_params=raw_params)
                    except (Timeout, TimeoutError):
                        if not mode:
                            raise
                        if retry_page is None:
                            retry_page = (state, cursor)
                        state["cursor"] = None
                        stats["status"] = "timeout"
                        problems.append("Timeout")
                        continue
                    except RuntimeError as exc:
                        if exc.args == ("page_retry_deadline",):
                            state["cursor"] = None
                            stats["status"] = "timeout"
                            problems.append("Timeout")
                            continue
                        if exc.args != ("http_400",):
                            if exc.args in {("http_403",), ("http_429",)}:
                                stats["status"] = exc.args[0]
                            raise
                        # A rejected cursor/filter must not stop independent variants.
                        state["cursor"] = None
                        stats["status"] = "http_400"
                        problems.append("http_400")
                        continue
                    finally:
                        batch.pop("_retry_dispatch", None)
                        stats["api_requests"] += batch["api_requests"] - requests_before
                        if state["cursor"] is None:
                            output.write(json.dumps({"variant": stats}) + "\n")
                            output.flush()
                    stage = "search_parse"
                    items, pagination, search_price, price_shape, has_parse_error = parse_search_page(
                        raw, config, page=page, cursor=cursor, identity=identity, report_failure=report_parse_failure,
                    )
                    if has_parse_error:
                        problems.append("parse_error")
                    previous = unique.copy()
                    for item in items:
                        item["price"]["provenance"] += ";variant=" + variant
                        raw_ids.add(item["listing_id"])
                    state["received"] += len(items)
                    new_count = len(raw_ids - previous)
                    unique.update(raw_ids)
                    stats.update(raw_unique=len(raw_ids),
                                 new_unique_vs_previous_passes=stats["new_unique_vs_previous_passes"] + new_count,
                                 duplicates=state["received"] - stats["new_unique_vs_previous_passes"] - new_count,
                                 unique=len(unique), pages=page)
                    output.write(json.dumps({"variant": stats}) + "\n")
                    output.write(json.dumps({"page": items, "page_variant": variant,
                                             "search_price": search_price, "search_price_shape": price_shape}) + "\n")
                    output.flush()
                    batch["coverage_status"] = "partial"
                    next_cursor = next_search_cursor(pagination, page)
                    if next_cursor is None:
                        state["cursor"] = None
                        stats["status"] = "complete"
                        output.write(json.dumps({"variant": stats}) + "\n")
                        output.flush()
                        continue
                    if not isinstance(next_cursor, str) or not next_cursor or len(next_cursor) > 4096 or next_cursor in seen:
                        raise ValueError("invalid_cursor")
                    seen.add(next_cursor)
                    state["cursor"] = next_cursor
            batch.update(coverage_status=(batch["coverage_status"] if {"http_400", "Timeout"}.intersection(problems) else "partial" if problems else "complete"),
                         stop_reason=next((p for p in problems if p != "page_limit"),
                                          "page_limit" if problems else "cursor_exhausted_market_unknown"))
        except Exception as exc:
            # Never expose response bodies, API keys or upstream exception text.
            from .telemetry import exception_fields
            reason = str(exc) if isinstance(exc, RuntimeError) else None
            checkpoint_failure(batch, output, exc, stage=stage, started=started,
                               api_requests=batch["api_requests"], request_limit=request_limit)
            batch["stop_reason"] = reason if reason in {"unexpected_endpoint", "request_limit", "page_limit", "parse_error", "response_limit"} or (isinstance(reason, str) and re.fullmatch(r"http_[0-9]{3}", reason)) else exception_fields(exc, stage=stage)["error_type"]
        if stats is not None:
            output.write(json.dumps({"variant": stats}) + "\n")
        if mode == "compare":
            batch["search_comparison"] = comparison_summary(
                {state["variant"]: state["ids"] for state in states},
                {state["variant"]: state["stats"].get("status", "not_started") for state in states},
                batch, homepage_retried=homepage_retried)
        output.write(json.dumps({"summary": {k: v for k, v in batch.items() if not k.startswith("_")}}) + "\n")


def run_search_child(args, config, *, deadline, cwd):
    with subprocess.Popen(args, stdin=subprocess.PIPE, text=True, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, env=provider_env(), cwd=cwd) as process:
        try:
            process.communicate(json.dumps(config | {"_search_deadline": deadline}),
                                timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise
    return process


def fetch(config):
    batch = {"source": "airbnb", "pages": [], "coverage_status": "failed", "stop_reason": "missing_stay_dates", "api_requests": 0}
    try:
        search_url(config)
    except (ValueError, TypeError) as exc:
        from .telemetry import exception_fields
        batch["failure"] = exception_fields(exc, stage="preflight")
        return batch
    if date.fromisoformat(config["checkin"]) < date.today():
        batch["stop_reason"] = "stale_stay_dates"
        batch["failure"] = dict(stage="preflight", error_type="unknown")
        return batch
    request_limit = search_request_limit(config)
    process_started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="rental-airbnb-") as directory:
        checkpoint = Path(directory) / "pages.jsonl"
        deadline_stopped = None
        process = None
        try:
            args = [sys.executable, "-m", "rental_watch.airbnb", str(checkpoint)]
            cwd = Path(__file__).resolve().parents[1]
            if config.get("scheduled_airbnb_search"):
                process = run_search_child(args, config, deadline=process_started + MAX_SECONDS, cwd=cwd)
            else:
                process = subprocess.run(args, input=json.dumps(config), text=True, stdout=subprocess.DEVNULL,
                                         stderr=subprocess.DEVNULL, timeout=MAX_SECONDS, env=provider_env(), cwd=cwd)
            if getattr(process, "returncode", 0):
                batch["stop_reason"] = "provider_process_failed"
                from .telemetry import failure_fields
                batch["failure"] = failure_fields(dict(stage="search_process", exit_code=process.returncode))
        except subprocess.TimeoutExpired:
            deadline_stopped = time.monotonic()
        except OSError as exc:
            from .telemetry import exception_fields, report_failure
            report_failure(exception_fields(exc, stage="search_process"))
            raise
        saw_summary = False
        unfinished_http = None
        comparison_ids = {}
        with checkpoint_errors(batch):
            if checkpoint.exists():
                for line in checkpoint.read_text().splitlines():
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError as exc:
                        from .telemetry import exception_fields
                        batch["failure"] = exception_fields(exc, stage="checkpoint")
                        break  # A killed child may leave only its last line incomplete.
                    if "page" in record:
                        batch["pages"].append(record["page"])
                        if counts := record.get("search_price"):
                            aggregate = batch.setdefault("search_price", dict.fromkeys(("cards", "with_block", "parsed"), 0))
                            for field in aggregate:
                                aggregate[field] += counts[field]
                            if record.get("search_price_shape"):
                                batch.setdefault("search_price_shape", record["search_price_shape"])
                        variant = record.get("page_variant")
                        if config.get("scheduled_airbnb_search") == "compare" and variant in ("C", "D", "E"):
                            comparison_ids.setdefault(variant, set()).update(item["listing_id"] for item in record["page"])
                    elif "variant" in record:
                        variants = batch.setdefault("variants", {})
                        variants[record["variant"]["variant"]] = record["variant"]
                        if "http_timing" in record:
                            batch["api_requests"] = record["api_requests"]
                            log_http_timing(record["http_timing"])
                            unfinished_http = None
                    elif "summary" in record:
                        saw_summary = True
                        batch.update(record["summary"])
                    elif "failure" in record:
                        from .telemetry import failure_fields
                        batch["failure"] = failure_fields(record["failure"])
                        if "detail_status" in batch["failure"] and len(batch.get("diagnostics", [])) < request_limit + 1:
                            batch.setdefault("diagnostics", []).append(batch["failure"])
                    elif "http_timing" in record:
                        log_http_timing(record["http_timing"])
                        unfinished_http = None
                    elif "http_error" in record:
                        batch["http_error"] = record["http_error"]
                    else:
                        batch["api_requests"] = record["api_requests"]
                        unfinished_http = record.get("http_started")
        if not saw_summary and "failure" not in batch:
            batch["failure"] = dict(stage="checkpoint", error_type="unknown")
        if deadline_stopped is not None:
            log_deadline_request(unfinished_http, stopped=deadline_stopped, limit=MAX_SECONDS)
            from .telemetry import failure_fields
            batch["failure"] = failure_fields(dict(stage="search_process", error_type="TimeoutExpired",
                duration_ms=round((deadline_stopped - process_started) * 1000)))
            batch.update(coverage_status="partial" if batch["pages"] else "failed", stop_reason="time_limit")
        if batch["pages"] and batch["coverage_status"] == "failed":
            batch["coverage_status"] = "partial"
        if config.get("scheduled_airbnb_search") == "compare" and (deadline_stopped is not None or not saw_summary):
            batch["search_comparison"] = comparison_summary(comparison_ids,
                {variant: stats.get("status", "partial") for variant, stats in batch.get("variants", {}).items()},
                batch)
        if "failure" in batch:
            from .telemetry import failure_fields
            fields = failure_fields(batch["failure"])
            fields.setdefault("duration_ms", round((time.monotonic() - process_started) * 1000))
            fields.setdefault("api_requests", batch["api_requests"])
            fields.setdefault("request_limit", request_limit)
            if process is not None and getattr(process, "returncode", 0):
                fields["exit_code"] = process.returncode
            batch["failure"] = failure_fields(fields)
    return batch


SPACE_TYPES = {"PRIVATE_ROOM": "Private room", "SHARED_ROOM": "Shared room", "ENTIRE_HOME": "Entire home/apt"}
ROOM_TYPES = {"Entire home/apt": "entire_home_apt", "Private room": "room", "Shared room": "room", "Hotel room": "other"}
BUILDING_TYPES = {"APARTMENT", "BNB", "CASA_PARTICULAR", "CONDOMINIUM", "GUESTHOUSE", "HOUSE", "LOFT",
                  "TINY_HOUSE", "TOWNHOUSE"}


def normalize_details(listing_id, config, metadata, price):
    """Only explicit USD full-stay totals with every fee component can qualify."""
    item = {"source": "airbnb", "listing_id": listing_id,
            "canonical_url": "https://www.airbnb.com/rooms/" + listing_id,
            "title": safe_text(metadata.get("title")),
            "property_type": ROOM_TYPES.get(metadata.get("room_type"), "type_unknown"),
            "attributes": {}, "price": {"quote_kind": "unknown", "total_complete": False,
                "extra_fees_known": None, "completeness": "partial",
                "provenance": f"pyairbnb:{UPSTREAM_SHA};details;fees_unknown"}}
    details = {}
    parking = {}
    capacity = metadata.get("person_capacity")
    if type(capacity) is int and 1 <= capacity <= 100:
        details["accommodates"] = capacity
    rating = metadata.get("rating")
    if isinstance(rating, dict):
        score, count = rating.get("guest_satisfaction"), rating.get("review_count")
        if type(score) in {int, float} and 0 < score <= 5:
            details["rating"] = score
        if type(count) is int and 1 <= count <= 1000000:
            details["review_count"] = count
    rules_data = metadata.get("house_rules")
    rules_data = rules_data if isinstance(rules_data, dict) else {}
    # shortcut: exact English titles only; extend after a permitted real fixture.
    for key, groups, allowed in (
        ("amenities", metadata.get("amenities"), {
            "Free parking on premises": "free_parking", "Free street parking": "free_parking",
            "Wifi": "wifi", "Kitchen": "kitchen", "Washer": "washer",
            "Air conditioning": "air_conditioning", "Heating": "heating",
            "Dedicated workspace": "workspace", "BBQ grill": "grill"}),
        ("house_rules", rules_data.get("general"), {
            "No smoking": "no_smoking", "No pets": "no_pets",
            "Pets allowed": "pets_allowed", "No parties or events": "no_parties"}),
    ):
        found, unavailable = set(), set()
        for group in groups if isinstance(groups, list) else []:
            values = group.get("values") if isinstance(group, dict) else None
            for value in values if isinstance(values, list) else []:
                if isinstance(value, dict) and isinstance(value.get("title"), str):
                    code = allowed.get(value["title"])
                    if key == "amenities" and code == "free_parking" and type(value.get("available")) is bool:
                        kind = {"Free parking on premises": "premises", "Free street parking": "street"}[value["title"]]
                        parking[kind] = parking.get(kind, False) or value["available"]
                    if code and (key != "amenities" or value.get("available") is True):
                        found.add(code)
                    elif code and key == "amenities" and value.get("available") is False:
                        unavailable.add(code)
        if key == "amenities" and unavailable - found:
            details["unavailable_amenities"] = [
                code for code in dict.fromkeys(allowed.values()) if code in unavailable - found]
        if key == "house_rules" and {"no_pets", "pets_allowed"} <= found:
            found -= {"no_pets", "pets_allowed"}
        if found:
            details[key] = [code for code in dict.fromkeys(allowed.values()) if code in found]
    if parking:
        details["parking_availability"] = parking
    if details:
        item["details"] = {**details, "provenance": f"pyairbnb:{UPSTREAM_SHA};details"}
    coords = metadata.get("coordinates", {})
    lat, lng = coords.get("latitude"), coords.get("longitude")
    if type(lat) in {int, float} and type(lng) in {int, float} and -90 <= lat <= 90 and -180 <= lng <= 180 and (lat != 0 or lng != 0):
        item["attributes"]["location"] = {"latitude": round(lat, 3), "longitude": round(lng, 3)}
    lines = price.get("main", {}).get("details", {})
    if not isinstance(lines, dict):
        raise ValueError("invalid_price_schema")
    components = {}
    breakdown = {"rent": [], "total": [], "fees": [], "taxes": [], "discounts": []}
    unsupported = bool(price.get("raw"))  # Unrecognized raw price groups cannot prove a complete total.
    nights = (date.fromisoformat(config["checkout"]) - date.fromisoformat(config["checkin"])).days if lines else 0
    for label, value in lines.items():
        kind = {"Airbnb service fee": "service", "Service fee": "service", "Cleaning fee": "cleaning",
                "Taxes": "taxes", "Total (USD)": "total", "Monthly discount": "discounts",
                "Long stay discount": "discounts", "Average monthly price": "average_monthly_price",
                "Monthly stay discount": "monthly_stay_discount",
                "Airbnb monthly stay savings": "airbnb_monthly_stay_savings",
                "Monthly total": "monthly_total"}.get(label)
        if re.fullmatch(r"\$[0-9,]+(?:\.[0-9]{2})? x " + str(nights) + r" nights", label):
            kind = "rent"
        if kind is None or kind in components or not isinstance(value, str):
            unsupported = True
            continue
        category = {"service": "fees", "cleaning": "fees", "average_monthly_price": "rent",
                    "monthly_stay_discount": "discounts", "airbnb_monthly_stay_savings": "discounts",
                    "monthly_total": "total"}.get(kind, kind)
        if kind in {"average_monthly_price", "monthly_stay_discount", "airbnb_monthly_stay_savings", "monthly_total"}:
            unsupported = True  # Monthly display amounts cannot prove an exact-stay total.
        match = re.fullmatch(r"(-?)\$([0-9]+(?:,[0-9]{3})*(?:\.[0-9]{2})?)", value)
        if not match:
            unsupported = True
            continue
        amount = Decimal(match[1] + match[2].replace(",", ""))
        if (category != "discounts" and amount < 0) or (category == "discounts" and amount > 0):
            unsupported = True
            continue
        components[kind] = amount
        breakdown[category].append({"kind": kind, "amount": str(abs(amount)), "currency": "USD"})
    item["price"]["price_breakdown"] = breakdown
    total = components.get("total")
    # A platform total cannot disprove separately payable utilities/mandatory host charges.
    rules = rules_data.get("aditional")
    external_clear = rules == "No additional fees or utility charges."
    complete = (not unsupported and external_clear and total is not None and total > 0
                and {"rent", "service", "cleaning", "taxes"} <= components.keys()
                and abs(sum(v for k, v in components.items() if k != "total") - total) <= Decimal("0.01"))
    if complete:
        item["price"].update(quote_kind="full_period", quote_amount=str(total), quote_currency="USD",
                             stay_total_amount=str(total), stay_total_currency="USD",
                             total_complete=True, extra_fees_known=True, completeness="complete",
                             provenance=f"pyairbnb:{UPSTREAM_SHA};details;explicit_usd_total_and_fees")
    if price:
        item["price"]["provenance"] += f";price_operation=StaysPdpBookItQuery;price_hash={PRICE_HASH}"
    _normalized_listing(item)
    return item


def allowed_code(value, allowed):
    return value if isinstance(value, str) and value in allowed else None


def clean_details(metadata):
    """Keep pinned property fields, never host data or authored/free-form text."""
    def label(value):
        text = safe_text(value, 160)
        if text and not re.search(r"[@<>/\\%]|\b[a-z][a-z0-9+.-]*:|www\.|\d[\d\s().+-]{5,}\d", text, re.I):
            return text
        return None

    result = {}
    for field, allowed in (("room_type", ROOM_TYPES), ("space_type", SPACE_TYPES), ("airbnb_property_type", BUILDING_TYPES)):
        if code := allowed_code(metadata.get(field), allowed):
            result[field] = code
    capacity = metadata.get("person_capacity")
    if type(capacity) is int and 0 <= capacity <= 100:
        result["person_capacity"] = capacity
    if type(metadata.get("is_guest_favorite")) is bool:
        result["is_guest_favorite"] = metadata["is_guest_favorite"]
    if metadata.get("zero_reviews") is True:
        result["zero_reviews"] = True
    rating = metadata.get("rating")
    if isinstance(rating, dict):
        result["rating"] = {key: value for key, value in rating.items()
                            if key in {"accuracy", "checking", "cleanliness", "communication", "location", "value",
                                       "guest_satisfaction", "review_count"}
                            and type(value) in {int, float} and 0 <= value <= (1000000 if key == "review_count" else 100 if key == "guest_satisfaction" else 5)
                            and (key != "review_count" or type(value) is int)}
    # These titles are platform catalogue labels; subtitles and additional rules are authored text.
    for key, groups in (("amenities", metadata.get("amenities")),
                        ("house_rules", metadata.get("house_rules", {}).get("general")
                         if isinstance(metadata.get("house_rules"), dict) else None)):
        if not isinstance(groups, list):
            continue
        cleaned = []
        for group in groups[:30]:
            if not isinstance(group, dict) or not isinstance(group.get("values"), list):
                continue
            values = []
            for value in group["values"][:100]:
                title = label(value.get("title")) if isinstance(value, dict) else None
                if title:
                    entry = {"title": title}
                    if key == "amenities" and type(value.get("available")) is bool:
                        entry["available"] = value["available"]
                    values.append(entry)
            cleaned.append({"values": values})
        result[key] = cleaned if key == "amenities" else {"general": cleaned}
    sub = metadata.get("sub_description")
    if isinstance(sub, dict) and isinstance(sub.get("items"), list):
        result["sub_description"] = {"items": [value for value in sub["items"][:20]
            if isinstance(value, str) and re.fullmatch(
                r"[0-9]{1,3}(?:\.[05])? (?:guests?|bedrooms?|beds?|baths?|bathrooms?|shared baths?|private baths?)", value)]}
    return result


def details_snapshot(metadata):
    from .core import utc_now

    return {"data": clean_details(metadata), "fetched_at_utc": utc_now(),
            "provenance": f"pyairbnb:{UPSTREAM_SHA};details"}


def checked_snapshot(snapshot):
    from .core import _utc

    if (not isinstance(snapshot, dict) or not isinstance(snapshot.get("data"), dict)
            or not isinstance(snapshot.get("fetched_at_utc"), str)
            or snapshot.get("provenance") != f"pyairbnb:{UPSTREAM_SHA};details"):
        raise ValueError("invalid_details_snapshot")
    cleaned = {"data": clean_details(snapshot["data"]),
               "fetched_at_utc": _utc(snapshot["fetched_at_utc"]), "provenance": snapshot["provenance"]}
    encoded = json.dumps(cleaned, ensure_ascii=False, allow_nan=False)
    if len(encoded.encode()) > 64 * 1024:
        raise ValueError("details_snapshot_size")
    return encoded



def restore_card_fields(raw, details):
    from pyairbnb import utils

    for field in ("rating", "person_capacity", "coordinates"):
        details.pop(field, None)
    capacity = utils.get_nested_value(raw, "data.node.personCapacity")
    if type(capacity) is int and 1 <= capacity <= 100:
        details["person_capacity"] = capacity
    return details


def room_label(value):
    if not isinstance(value, str):
        return None
    if value.startswith("Entire "):
        return "Entire home/apt"
    for room in ("Private room", "Shared room"):
        if value == room or value.startswith(room + " in "):
            return room
    return None


def label_room_type(presentation):
    if not isinstance(presentation, dict):
        return None
    sharing = presentation.get("sharingConfig")
    calendar = presentation.get("availabilityCalendarDescriptionItems")
    labels = (sharing.get("propertyType") if isinstance(sharing, dict) else None,
              calendar[0] if isinstance(calendar, list) and calendar else None)
    types = {room_label(label) for label in labels} - {None}
    return types.pop() if len(types) == 1 else None


def restore_room_type(raw, details):
    node = raw["data"].get("node")
    if not isinstance(node, dict):
        node = {}
    if building := allowed_code(node.get("propertyType"), BUILDING_TYPES):
        details["airbnb_property_type"] = building
    logged = allowed_code(details.pop("room_type", None), ROOM_TYPES)
    if space := allowed_code(node.get("spaceType"), SPACE_TYPES):
        details["space_type"] = space
        if logged and logged != SPACE_TYPES[space]:
            return details
        details["room_type"] = SPACE_TYPES[space]
    elif room := logged or label_room_type(node.get("pdpPresentation")):
        details["room_type"] = room
    return details


def normalize_card_metadata(raw, upstream):
    sections = raw["data"]["presentation"]["stayProductDetailPage"]["sections"]
    metadata = sections.get("metadata") or {}
    logging = metadata.get("loggingContext") or {}
    evidence = logging.get("eventDataLogging")
    if isinstance(evidence, dict):
        details = upstream(raw)
        # The upstream normalizer also substitutes zero when the count is absent.
        count = evidence.get("visibleReviewCount")
        if type(count) in (int, float) and count == 0:
            details["zero_reviews"] = True
        return restore_room_type(raw, details)

    cards = sections.get("sections")
    if not isinstance(cards, list) or not cards:
        raise ValueError("missing_listing_sections")
    # pyairbnb needs the container even to read independent card sections.
    sections["metadata"] = metadata | {"loggingContext": {"eventDataLogging": {}}}
    return restore_room_type(raw, restore_card_fields(raw, upstream(raw)))


@contextlib.contextmanager
def normalize_card_responses():
    from pyairbnb import standardize

    upstream = standardize.from_details
    standardize.from_details = lambda raw: normalize_card_metadata(raw, upstream)
    try:
        yield
    finally:
        standardize.from_details = upstream


def collect_details(config, checkpoint):
    from pyairbnb import details
    batch = {"api_requests": 0, "stop_reason": "details_complete", "object_errors": []}
    metadata_only = all(x in config.get("metadata_only_ids", []) for x in config["listing_ids"])
    continue_410 = metadata_only and config.get("continue_metadata_410") is True
    if continue_410:
        batch["http_410_errors"] = []
    max_requests = METADATA_REQUEST_LIMIT if metadata_only else DETAIL_CANDIDATES * 2
    request_limit = config.get("details_request_limit", DETAIL_CANDIDATES * 2)
    if type(request_limit) is not int or not 1 <= request_limit <= max_requests:
        raise ValueError("invalid_details_request_limit")
    remaining_400 = config.get("http_400_remaining", 3)
    if type(remaining_400) is not int or not 0 <= remaining_400 <= 3:
        raise ValueError("invalid_http_400_remaining")
    count_attempt = record_error = None
    if "_details_counter_db" in config:
        from .core import RentalStore

        counter_store = RentalStore(config["_details_counter_db"])

        def count_attempt():
            counter_store.record_detail_request_attempt(
                config["_details_job_id"], config["_details_lease_token"], listing_id=listing_id
            )
        def record_error(status, stage):
            if status == 400:
                counter_store.record_detail_http_400(config["_details_job_id"], config["_details_lease_token"], listing_id, stage)
    stage, started = "metadata", time.monotonic()
    processed = False
    with checkpoint.open("w") as output, normalize_card_responses(), bounded_http(
            batch, output, limit=request_limit, details_mode=True, background_metadata=metadata_only, on_request=count_attempt,
            on_http_error=record_error):
        try:
            for listing_id in config["listing_ids"][:max_requests if metadata_only else DETAIL_CANDIDATES]:
                if len(batch["object_errors"]) >= remaining_400:
                    raise RuntimeError("details_http_400_limit")
                try:
                    stage = "metadata"
                    before = batch["api_requests"]
                    try:
                        metadata, _, _ = details.get("https://www.airbnb.com/rooms/" + listing_id,
                                                     "en", "", timeout=HTTP_TIMEOUT_SECONDS)
                    except (ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
                        if batch["api_requests"] <= before or not batch.get("_details_http_ok"):
                            raise
                        checkpoint_failure(batch, output, exc, stage=stage, started=started,
                                           replace=True, api_requests=batch["api_requests"], request_limit=request_limit)
                        error = {"listing_id": listing_id, "stage": stage, "attempt": batch["api_requests"]}
                        batch.setdefault("schema_errors", []).append(error)
                        output.write(json.dumps({"object_schema_error": error}) + "\n")
                        output.flush()
                        continue
                    try:
                        snapshot = json.loads(checked_snapshot(details_snapshot(metadata)))
                    except (ValueError, TypeError, KeyError):
                        snapshot = None  # Snapshot rejection must not suppress facts or later IDs.
                    stage = "metadata_parse"
                    item = normalize_details(listing_id, config, metadata, {})
                    if snapshot is not None:
                        item["details_snapshot"] = snapshot
                    output.write(json.dumps({"detail": item, "stage": "metadata_complete"}) + "\n")
                    output.flush()
                    processed = True
                except RuntimeError as exc:
                    if not batch["api_requests"]:
                        raise  # An object error requires an observed provider attempt.
                    if str(exc) == "http_410" and continue_410 and stage == "metadata":
                        errors, record = "http_410_errors", "object_410_error"
                    elif str(exc) == "http_400":
                        errors, record = "object_errors", "object_error"
                    else:
                        raise
                    error = {"listing_id": listing_id, "stage": stage, "attempt": batch["api_requests"]}
                    batch.setdefault(errors, []).append(error)
                    output.write(json.dumps({record: error}) + "\n")
                    output.flush()
                    if len(batch["object_errors"]) >= remaining_400:
                        raise RuntimeError("details_http_400_limit") from None
        except Exception as exc:
            from .telemetry import exception_fields
            reason = str(exc) if isinstance(exc, RuntimeError) else None
            checkpoint_failure(batch, output, exc, stage=stage, started=started,
                               api_requests=batch["api_requests"], request_limit=request_limit)
            batch["stop_reason"] = reason if reason in {"unavailable", "request_limit", "unexpected_endpoint", "response_limit", "details_http_400_limit"} or (isinstance(reason, str) and re.fullmatch(r"http_[0-9]{3}", reason)) else exception_fields(exc, stage=stage)["error_type"]
        if batch["stop_reason"] == "details_complete" and any(
                batch.get(field) for field in ("object_errors", "http_410_errors", "schema_errors")):
            batch["stop_reason"] = "details_schema_error" if batch.get("schema_errors") and not processed else "details_partial"
        output.write(json.dumps({"summary": {k: v for k, v in batch.items() if not k.startswith("_")}}) + "\n")


def fetch_details(config):
    if "_details_counter_db" in config:
        config = config | {"_details_counter_db": str(Path(config["_details_counter_db"]).absolute())}
    result = {"items": [], "completed_ids": [], "price_diagnostics": [], "api_requests": 0, "stop_reason": "details_process_failed"}
    items = {}
    deadline_stopped = None
    process_started = time.monotonic()
    process = None
    with tempfile.TemporaryDirectory(prefix="rental-airbnb-details-") as directory:
        checkpoint = Path(directory) / "details.jsonl"
        try:
            process = subprocess.run([sys.executable, "-m", "rental_watch.airbnb", "details", str(checkpoint)],
                           input=json.dumps(config), text=True, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=DETAIL_SECONDS,
                           env=provider_env(), cwd=Path(__file__).resolve().parents[1])
            if getattr(process, "returncode", 0):
                from .telemetry import failure_fields
                result["failure"] = failure_fields(dict(stage="details_process", exit_code=process.returncode))
        except subprocess.TimeoutExpired:
            deadline_stopped = time.monotonic()
        except OSError as exc:
            from .telemetry import exception_fields, report_failure
            report_failure(exception_fields(exc, stage="details_process"))
            raise
        saw_summary = False
        unfinished_http = None
        with checkpoint_errors(result):
            if checkpoint.exists():
                for line in checkpoint.read_text().splitlines():
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError as exc:
                        from .telemetry import exception_fields
                        result["failure"] = exception_fields(exc, stage="checkpoint")
                        break
                    if "detail" in record:
                        item = record["detail"]
                        items[item["listing_id"]] = item
                        if record.get("stage") in {"price", "metadata_complete"}:
                            result["completed_ids"].append(item["listing_id"])
                    elif "price_diagnostic" in record:
                        if len(result["price_diagnostics"]) < DETAIL_CANDIDATES:
                            result["price_diagnostics"].append(record["price_diagnostic"])
                    elif "summary" in record:
                        saw_summary = True
                        result.update(record["summary"])
                    elif "failure" in record:
                        from .telemetry import failure_fields
                        result["failure"] = failure_fields(record["failure"])
                        if "detail_status" in result["failure"] and len(result.get("diagnostics", [])) < DETAIL_RUN_REQUEST_LIMIT + 1:
                            result.setdefault("diagnostics", []).append(result["failure"])
                    elif "http_timing" in record:
                        log_http_timing(record["http_timing"])
                        unfinished_http = None
                    elif "metadata_429" in record or "http_error" in record:
                        result["http_error"] = record.get("metadata_429", record.get("http_error"))
                        unfinished_http = None
                        listing_id = record.get("metadata_429_listing_id")
                        if listing_id in config.get("listing_ids", []):
                            result["metadata_429_listing_id"] = listing_id
                    elif "object_error" in record:
                        result.setdefault("object_errors", []).append(record["object_error"])
                    elif "object_410_error" in record:
                        result.setdefault("http_410_errors", []).append(record["object_410_error"])
                    elif "object_schema_error" in record:
                        result.setdefault("schema_errors", []).append(record["object_schema_error"])
                    elif "object_unavailable" in record:
                        result.setdefault("unavailable_errors", []).append(record["object_unavailable"])
                    else:
                        result["api_requests"] = record["api_requests"]
                        unfinished_http = record.get("http_started")
    if not saw_summary and "failure" not in result:
        result["failure"] = dict(stage="checkpoint", error_type="unknown")
    result["items"] = list(items.values())
    if deadline_stopped is not None:
        log_deadline_request(unfinished_http, stopped=deadline_stopped, limit=DETAIL_SECONDS)
        from .telemetry import failure_fields
        result["failure"] = failure_fields(dict(stage="details_process", error_type="TimeoutExpired",
            duration_ms=round((deadline_stopped - process_started) * 1000)))
        result["stop_reason"] = "details_time_limit"
    if "failure" in result:
        from .telemetry import failure_fields
        fields = failure_fields(result["failure"])
        fields.setdefault("duration_ms", round((time.monotonic() - process_started) * 1000))
        fields.setdefault("api_requests", result["api_requests"])
        fields.setdefault("request_limit", config.get("details_request_limit", DETAIL_CANDIDATES * 2))
        if process is not None and getattr(process, "returncode", 0):
            fields["exit_code"] = process.returncode
        result["failure"] = failure_fields(fields)
    return result


def shared_room_ids(conn):
    # Search labels belong to observations. The saved title can be replaced by host text.
    return {row[0] for row in conn.execute("""
        SELECT listing_id FROM listing_observations
        WHERE source='airbnb' AND json_extract(filter_attributes_json,'$.airbnb_shared_room')=1
        UNION SELECT listing_id FROM listings
        WHERE source='airbnb' AND json_extract(details_snapshot_json,'$.data.room_type')='Shared room'
    """)}


def uncached_details(conn, ids, now):
    from .core import _utc, utc_now
    stamp = _utc(now or utc_now())
    cutoff = _utc(datetime.fromisoformat(stamp) - timedelta(days=7))
    cached = {row[0] for row in conn.execute(
        """SELECT listing_id FROM listings WHERE source='airbnb' AND property_type='type_unknown'
           AND listing_id IN (SELECT value FROM json_each(?))
           AND json_extract(details_snapshot_json,'$.fetched_at_utc') > ?
           AND json_extract(details_snapshot_json,'$.fetched_at_utc') <= ?""",
        (json.dumps(list(ids)), cutoff, stamp))}
    if ids:
        cached.update(shared_room_ids(conn))
    return [lid for lid in ids if lid not in cached]


def enrich(store, *, run_id, config, now=None, fetcher=None, scheduled_airbnb_search=None, clock=None):
    """Search pages have committed before this existing queue owner is used."""
    _, budget_usd = qualify_monthly_total(
        str(config.get("budget_amount", config.get("budget_usd", "1000"))),
        config.get("budget_currency", "USD"), fees_known=1, total_complete=1,
        max_usd="100000000",
    )
    notification_ids = set(config.get("_notification_ids", []))
    candidates = {}
    selected_type = config.get("property_type", "entire_home_apt")
    for row in store.run_observations(run_id):
        property_type = row["property_type"]
        if row["source"] != "airbnb" or (selected_type != "any" and property_type not in {selected_type, "type_unknown"}):
            continue
        amount = row["monthly_total_amount"]
        comparable = row["quote_kind"] == "monthly" and row["monthly_total_currency"] == "USD" and amount is not None
        if comparable and budget_usd is not None and Decimal(amount) >= budget_usd:
            continue
        # Unknown search prices still need verifiable Montevideo coordinates.
        if not comparable and ";bbox=1" not in row["provenance"]:
            continue
        if property_type != "type_unknown" and (comparable or (row["total_complete"] and row["extra_fees_known"])):
            continue
        listing_id = row["listing_id"]
        candidates[listing_id] = (listing_id not in notification_ids, property_type != "type_unknown",
                                  not comparable, Decimal(amount) if comparable else Decimal("Infinity"), listing_id)
    with store.connect() as conn:
        eligible = uncached_details(conn, candidates, now)
        prior_jobs = conn.execute("SELECT payload_json FROM jobs WHERE kind='airbnb_details' AND json_extract(payload_json,'$.run_id')=?", (run_id,)).fetchall()
    known_ids = set()
    for row in prior_jobs:
        data = json.loads(row["payload_json"])
        known_ids.update(data["listing_ids"])
        known_ids.update(data.get("completed_ids", []))
        for field in ("http_400_errors", "unavailable_errors"):
            known_ids.update(error["listing_id"] for error in data.get(field, []))
    if not candidates and not prior_jobs:
        return
    coverage = store.coverage(run_id, "airbnb")
    with store.connect() as conn:
        run = conn.execute("SELECT profile_id,profile_version FROM runs WHERE run_id=?", (run_id,)).fetchone()
    ordered = [x for x in sorted(eligible, key=candidates.get) if x not in known_ids]
    payload = {"run_id": run_id, "profile_id": run["profile_id"],
               "details_session": config.get("_details_session", run_id),
               "scheduled_airbnb_search": scheduled_airbnb_search,
               "profile_version": run["profile_version"],
               "config": {k: config[k] for k in ("checkin", "checkout", "guests")},
               "listing_ids": ordered, "search_status": coverage["status"],
               "search_reason": coverage["stop_reason"]}
    for offset in range(0, len(ordered), DETAIL_CANDIDATES):
        chunk = ordered[offset:offset + DETAIL_CANDIDATES]
        store.enqueue_job("airbnb-details:" + run_id + ":" + chunk[0], "airbnb_details",
                          payload | {"listing_ids": chunk,
                                     "metadata_only_ids": chunk}, now=now)
    with store.transaction() as conn:
        jobs = conn.execute("SELECT state,last_error,payload_json FROM jobs WHERE kind='airbnb_details' AND json_extract(payload_json,'$.run_id')=?", (run_id,)).fetchall()
        pending = any(row["state"] in {"pending", "leased"} for row in jobs)
        failed = ("details_budget_deferred" if any(
            row["last_error"] == "details_budget_deferred" for row in jobs
        ) else next((row["last_error"] for row in jobs if row["state"] == "failed"), None))
        status = "partial" if pending or failed else coverage["status"]
        reason = "details_pending" if pending else failed or coverage["stop_reason"]
        conn.execute("UPDATE source_run_coverage SET status=?,stop_reason=? WHERE run_id=? AND source='airbnb'", (status, reason, run_id))
    if not pending:
        return
    process_details(store, now=now, fetcher=fetcher, clock=clock)


def kitchen_evidence(data):
    return [value for group in data.get("amenities", []) for value in group["values"]
            if value["title"] in {"Kitchen", "Kitchenette"} and type(value.get("available")) is bool]


def retain_filter_evidence(snapshot, previous):
    data = snapshot["data"]
    if "room_type" in previous:
        data.setdefault("room_type", previous["room_type"])
    present = {value["title"] for value in kitchen_evidence(data)}
    missing = [value for value in kitchen_evidence(previous) if value["title"] not in present]
    if missing:
        data["amenities"] = [{"values": missing}] + data.get("amenities", [])


def save_listing_details(conn, raw, item):
    """Merge listing facts without changing price observations or delivery history."""
    from .core import _json

    saved = conn.execute(
        "SELECT details_json,details_snapshot_json FROM listings WHERE source='airbnb' AND listing_id=?",
        (item["listing_id"],)).fetchone()
    if "details_snapshot" in raw:
        try:
            snapshot_json = checked_snapshot(raw["details_snapshot"])
            if saved["details_snapshot_json"]:
                snapshot = json.loads(snapshot_json)
                previous = clean_details(json.loads(saved["details_snapshot_json"])["data"])
                retain_filter_evidence(snapshot, previous)
                snapshot_json = checked_snapshot(snapshot)
        except (ValueError, TypeError, KeyError):
            pass  # Keep the prior snapshot without losing otherwise valid normalized facts.
        else:
            conn.execute("UPDATE listings SET details_snapshot_json=? WHERE source='airbnb' AND listing_id=?",
                         (snapshot_json, item["listing_id"]))
    conn.execute("UPDATE listings SET title=COALESCE(?,title),property_type=CASE WHEN ?='type_unknown' THEN property_type ELSE ? END WHERE source='airbnb' AND listing_id=?", (item["title"], item["property_type"], item["property_type"], item["listing_id"]))
    saved_details = json.loads(saved["details_json"])
    fresh_details = item["details"].copy()
    unavailable = fresh_details.pop("unavailable_amenities", [])
    if "parking_availability" in fresh_details:
        parking = saved_details.get("parking_availability", {}).copy()
        # Legacy aggregate evidence has no known kind; one denial cannot refute it.
        if not parking and "free_parking" in saved_details.get("amenities", []):
            parking["legacy_unknown"] = True
        parking.update(fresh_details["parking_availability"])
        if parking.get("premises") is False and parking.get("street") is False:
            parking.pop("legacy_unknown", None)
        fresh_details["parking_availability"] = parking
        unavailable = [code for code in unavailable if code != "free_parking"]
        fresh_details["amenities"] = [code for code in fresh_details.get("amenities", [])
                                      if code != "free_parking"]
        if any(parking.values()):
            fresh_details["amenities"].append("free_parking")
        else:
            unavailable.append("free_parking")
    if "amenities" in fresh_details or unavailable:
        fresh_details["amenities"] = list(dict.fromkeys(
            [code for code in saved_details.get("amenities", []) if code not in unavailable]
            + fresh_details.get("amenities", [])))
    saved_details.update(fresh_details)
    conn.execute("UPDATE listings SET details_json=?,accommodates=COALESCE(?,accommodates) WHERE source='airbnb' AND listing_id=?",
                 (_json(saved_details), item["details"].get("accommodates"), item["listing_id"]))


def metadata_complete(property_type, details):
    return property_type != "type_unknown" and bool(details.get("accommodates")) and bool(details.get("amenities"))


def metadata_cooldown(store, stamp):
    return metadata_cooldown_reason(store, stamp) is not None


def metadata_cooldown_reason(store, stamp):
    from .core import _utc
    cutoff = _utc(datetime.fromisoformat(stamp.replace("Z", "+00:00")) - timedelta(hours=METADATA_COOLDOWN_HOURS))
    with store.connect() as conn:
        search = conn.execute(
            "SELECT reason FROM (SELECT CASE WHEN c.stop_reason IN ('http_403','http_429') "
            "AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.kind='airbnb_details' AND "
            "json_extract(j.payload_json,'$.run_id')=c.run_id AND j.last_error=c.stop_reason) THEN c.stop_reason "
            "ELSE (SELECT json_extract(j.payload_json,'$.search_reason') FROM jobs j "
            "WHERE j.kind='airbnb_details' AND json_extract(j.payload_json,'$.run_id')=c.run_id "
            "AND json_extract(j.payload_json,'$.search_reason') IN ('http_403','http_429') LIMIT 1) END AS reason "
            "FROM source_run_coverage c WHERE c.source='airbnb' AND c.finished_at_utc>? "
            "ORDER BY c.finished_at_utc DESC) WHERE reason IS NOT NULL LIMIT 1", (cutoff,),
        ).fetchone()
        if search:
            return search[0]
        details = conn.execute(
            "SELECT last_error FROM jobs WHERE kind IN ('airbnb_metadata','airbnb_details') AND "
            "(json_extract(payload_json,'$.cooldown_until_utc')>? OR "
            "(last_error IN ('http_403','http_429') AND json_extract(payload_json,'$.cooldown_until_utc') IS NULL AND updated_at_utc>?)) "
            "ORDER BY (last_error IN ('http_403','http_429')) DESC, updated_at_utc DESC LIMIT 1", (stamp, cutoff),
        ).fetchone()
        if details:
            return details[0] if details[0] in {"http_403", "http_429"} else "other"
        return None


def metadata_429_recovery(store, conn):
    """Return single-request mode, the 429 deadline and the last rate-limited listing."""
    from .core import _utc

    previous = store.latest_metadata_attempt(conn)
    if previous is None:
        return False, None, None
    if previous["last_error"] == "http_429":
        retry_at = previous["retry_at"]
        if retry_at is None:
            at = datetime.fromisoformat(previous["updated_at_utc"].replace("Z", "+00:00"))
            retry_at = _utc(at + timedelta(hours=METADATA_COOLDOWN_HOURS))
        listing_id = previous["listing_id"]
        if listing_id is None:
            payload = json.loads(previous["payload_json"])
            attempted = set(payload.get("attempted_at", {}))
            if not attempted and payload.get("detail_api_requests") and len(payload.get("listing_ids", [])) == 1:
                attempted.update(payload["listing_ids"])
            attempted.difference_update(payload.get("completed_ids", []))
            for key in ("http_400_errors", "http_410_errors", "schema_errors"):
                attempted.difference_update(item.get("listing_id") for item in payload.get(key, []))
            if len(attempted) == 1:
                listing_id = next(iter(attempted))
        return True, retry_at, listing_id
    return previous["pending"] == 1, None, None


def merge_detail_errors(payload, result, *, live, requests_before, allow_410=False):
    """Only a proven failed attempt owns an object error; 410 never charges the 400 guard."""
    groups = [
        ("http_400_errors", result.get("object_errors", []), DETAIL_CANDIDATES, {"metadata", "price"}, live),
        ("schema_errors", result.get("schema_errors", []), METADATA_REQUEST_LIMIT, {"metadata"}, False),
    ]
    if allow_410:
        groups.append(("http_410_errors", result.get("http_410_errors", []), METADATA_REQUEST_LIMIT, {"metadata"}, False))
    elif result.get("http_410_errors"):
        raise ValueError("invalid_detail_errors")
    if "unavailable_errors" in result or "unavailable_errors" in payload:
        if allow_410:
            raise ValueError("invalid_detail_errors")
        groups.append(("unavailable_errors", result.get("unavailable_errors", []), DETAIL_CANDIDATES, {"price"}, False))
    failed, seen = set(), set()
    for field, incoming, limit, stages, durable in groups:
        errors = payload.setdefault(field, [])
        if not isinstance(incoming, list) or len(incoming) > limit:
            raise ValueError("invalid_detail_errors")
        for raw in incoming:
            if (not isinstance(raw, dict) or set(raw) != {"listing_id", "stage", "attempt"}
                    or raw["listing_id"] not in payload["listing_ids"] or raw["stage"] not in stages
                    or type(raw["attempt"]) is not int or not 1 <= raw["attempt"] <= result["api_requests"]
                    or raw["attempt"] in seen):
                raise ValueError("invalid_detail_errors")
            seen.add(raw["attempt"])
            error = raw | {"attempt": requests_before + raw["attempt"]}
            if error not in errors:
                if durable:
                    raise ValueError("details_error_accounting_mismatch")
                errors.append(error)
        failed.update(error["listing_id"] for error in errors)
    if failed & set(result.get("completed_ids", [])):
        raise ValueError("unexpected_completed_identity")
    return failed


def detail_reason(result, requests, request_limit):
    reason = result["stop_reason"]
    http_error = http_error_fields(result.get("http_error"))
    if (reason in {"details_process_failed", "details_time_limit"} and http_error
            and http_error["status"] == 429 and http_error["stage"] == "metadata"
            and http_error["api_requests"] == requests and http_error["request_limit"] == request_limit):
        reason = "http_429"
    return reason


def apply_detail_cooldown(payload, result, reason, at, probe, limited):
    from .core import _utc
    retry = (result.get("http_error") or {}).get("retry_after_seconds", 0)
    retry = retry if type(retry) is int and 0 <= retry <= 2147483647 else 0
    delay = timedelta(hours=METADATA_COOLDOWN_HOURS)
    if reason == "http_429":
        delay = timedelta(hours=2) if probe else timedelta(minutes=5)
        payload["metadata_429_pending"] = True
        listing_id = result.get("metadata_429_listing_id")
        if listing_id not in limited and len(limited) == 1:
            listing_id = next(iter(limited))
        if listing_id in limited:
            payload["metadata_429_listing_id"] = listing_id
    payload["cooldown_until_utc"] = _utc(at + max(delay, timedelta(seconds=retry)))


def process_metadata(store, *, now=None, fetcher=None):
    """Fetch listing facts only; the slot owns its own request budget."""
    from .core import _json, _utc, utc_now
    from .control import search_stays
    from .worker import metadata_idle, metadata_backlog
    stamp = now or utc_now()
    at = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    if metadata_cooldown(store, stamp) or not metadata_idle(store, at):
        return
    job = store.claim_job(now=stamp, kind="airbnb_metadata", lease_seconds=120)
    if job is None:
        return
    try:
        import python_trace as tracing
    except Exception:
        tracing = None
    scope = tracing.span("rental.metadata", job_id=job["job_id"], outcome="unknown") if tracing else contextlib.nullcontext()
    with scope as span:
        payload = json.loads(job["payload_json"])
        version, profile = store.active_profile(payload["profile_id"])
        today = at.astimezone(ZoneInfo("America/Montevideo")).date().isoformat()
        error = None
        if (version != payload["profile_version"] or profile.get("paused") or
                "airbnb" not in profile.get("sources", []) or (not payload.get("metadata_backlog") and (
                    payload["config"] not in search_stays(profile, at) or payload["config"]["checkin"] < today))):
            error = "inactive_profile"
        elif job["attempts"] != 1:
            # A killed child may have sent requests; never retry a background slot.
            error = "metadata_lease_expired"
        if error:
            store.finish_job(job["job_id"], job["lease_token"], error=error, now=stamp)
            if tracing:
                tracing.attribute(span, "outcome", "skipped")
            return
        with store.connect() as conn:
            probe, _, recovery_listing = metadata_429_recovery(store, conn)
            eligible, _, _ = metadata_backlog(store, conn, name=payload["profile_id"], config=profile,
                                               now=at, recovery_listing=recovery_listing)
        eligible = set(eligible)
        skipped = len(payload["listing_ids"])
        payload["listing_ids"] = [lid for lid in payload["listing_ids"] if lid in eligible]
        skipped -= len(payload["listing_ids"])
        if not payload["listing_ids"]:
            payload["metadata_progress"] = dict(processed=0, resolved=0, deferred=0, failed=0, unconfirmed=0, skipped=skipped)
            with store.transaction() as conn:
                conn.execute("UPDATE jobs SET payload_json=? WHERE job_id=? AND lease_token=?",
                             (_json(payload), job["job_id"], job["lease_token"]))
            store.finish_job(job["job_id"], job["lease_token"], now=stamp)
            if tracing:
                tracing.attribute(span, "outcome", "skipped")
            return
        payload.setdefault("details_session", job["job_key"])
        request_limit = 1 if probe else METADATA_REQUEST_LIMIT
        if probe:
            payload["listing_ids"] = payload["listing_ids"][:request_limit]
            payload["metadata_429_pending"] = True
            payload.setdefault("detail_api_requests", 0)
        payload["detail_api_reserved"] = request_limit
        with store.transaction() as conn:
            conn.execute("UPDATE jobs SET payload_json=? WHERE job_id=? AND lease_token=?", (_json(payload), job["job_id"], job["lease_token"]))
        config = payload["config"] | {"listing_ids": payload["listing_ids"],
            "metadata_only_ids": payload["listing_ids"], "details_request_limit": request_limit, "http_400_remaining": 3,
            "continue_metadata_410": True}
        if fetcher is None:
            config.update(_details_counter_db=str(store.path), _details_job_id=job["job_id"], _details_lease_token=job["lease_token"])
        try:
            result = (fetcher or fetch_details)(config)
            log_http_error(result.get("http_error"), run_id=f"metadata-job-{job['job_id']}")
            from .telemetry import report_failure
            for fields in result.get("diagnostics", []):
                report_failure(fields, job_id=job["job_id"])
            if result.get("failure") and result["failure"] not in result.get("diagnostics", []):
                report_failure(result["failure"], job_id=job["job_id"])
            with store.transaction() as conn:
                row = conn.execute("SELECT payload_json FROM jobs WHERE job_id=? AND state='leased' AND lease_token=? AND lease_until_utc>?",
                                   (job["job_id"], job["lease_token"], stamp)).fetchone()
                if row is None:
                    raise ValueError("details_job_lease_lost")
                payload = json.loads(row[0])
                requests = payload.get("detail_api_requests", 0) if fetcher is None else result["api_requests"]
                if type(requests) is not int or not 0 <= requests <= request_limit or requests != result["api_requests"]:
                    raise ValueError("details_request_accounting_mismatch")
                failed_ids = merge_detail_errors(payload, result, live=fetcher is None, requests_before=0, allow_410=True)
                successful, resolved = set(), set()
                for raw in result["items"]:
                    item = _normalized_listing(raw)
                    if item["source"] != "airbnb" or item["listing_id"] not in payload["listing_ids"]:
                        raise ValueError("unexpected_detail_identity")
                    if conn.execute("SELECT 1 FROM listings WHERE source='airbnb' AND listing_id=?", (item["listing_id"],)).fetchone() is None:
                        continue  # Retention owns deletion; metadata must never recreate an identity.
                    save_listing_details(conn, raw, item)
                    successful.add(item["listing_id"])
                    saved = conn.execute(
                        "SELECT property_type,details_json FROM listings WHERE source='airbnb' AND listing_id=?", (item["listing_id"],)
                    ).fetchone()
                    if metadata_complete(saved["property_type"], json.loads(saved["details_json"])):
                        resolved.add(item["listing_id"])
                completed = set(result.get("completed_ids", []))
                if not completed <= successful:
                    raise ValueError("unexpected_completed_identity")
                reason = detail_reason(result, requests, request_limit)
                if reason == "details_complete" and not set(payload["listing_ids"]) <= completed | failed_ids:
                    reason = "details_incomplete"
                elif reason == "details_complete" and failed_ids:
                    reason = "details_partial"
                payload.update(detail_api_requests=requests, detail_api_reserved=0, completed_ids=sorted(completed))
                times = payload.setdefault("attempted_at", {})
                for lid in completed | failed_ids:
                    times.setdefault(lid, stamp)
                if not times and requests:
                    # Missing child identity after failure: conservatively defer the reserved IDs.
                    times.update({lid: stamp for lid in payload["listing_ids"]})
                payload["metadata_progress"] = dict(processed=len(completed), resolved=len(resolved),
                    deferred=len(set(times) - resolved), failed=len(failed_ids),
                    unconfirmed=len(set(times) - completed - failed_ids), skipped=skipped)
                if reason in {"http_403", "http_429"} or (reason not in {
                        "details_complete", "details_partial", "http_400", "details_http_400_limit",
                        "request_limit", "response_limit", "details_time_limit", "details_process_failed",
                        "unavailable", "Timeout", "TimeoutError"} and not re.fullmatch(r"http_[0-9]{3}", reason)):
                    response_at = max(at, datetime.now(UTC)) if fetcher is None and reason == "http_429" else at
                    apply_detail_cooldown(payload, result, reason, response_at, probe, set(times) - completed - failed_ids)
                if probe and reason != "http_429" and (completed or result.get("schema_errors")):
                    payload.pop("metadata_429_pending", None)
                conn.execute("UPDATE jobs SET payload_json=? WHERE job_id=? AND lease_token=?", (_json(payload), job["job_id"], job["lease_token"]))
                store.finish_job(job["job_id"], job["lease_token"], error=None if reason == "details_complete" else reason,
                                 now=stamp, conn=conn)
            if tracing:
                tracing.attribute(span, "outcome", "complete" if reason == "details_complete" else "partial" if completed else "failed")
            from . import telemetry
            telemetry.event("rental.metadata.batch", job_id=job["job_id"], api_requests=requests,
                            candidates=len(payload["listing_ids"]), completed=len(completed), outcome=reason,
                            **payload["metadata_progress"])
        except Exception:
            # Invalid output must not leave a leased job or allow the next slot to retry.
            with store.transaction() as conn:
                row = conn.execute("SELECT payload_json FROM jobs WHERE job_id=? AND state='leased' AND lease_token=?",
                                   (job["job_id"], job["lease_token"])).fetchone()
                if row is not None:
                    failed = json.loads(row[0])
                    failed["cooldown_until_utc"] = _utc(at + timedelta(hours=METADATA_COOLDOWN_HOURS))
                    conn.execute("UPDATE jobs SET payload_json=? WHERE job_id=? AND lease_token=?",
                                 (_json(failed), job["job_id"], job["lease_token"]))
                    store.finish_job(job["job_id"], job["lease_token"], error="metadata_contract_error", now=stamp, conn=conn)
            raise


def merge_detail_attributes(saved, detailed):
    return saved | {k: v for k, v in detailed.items()
                    if v is not None and (k != "location" or saved.get(k) is None)}


def process_details(store, *, now=None, fetcher=None, clock=None):
    from .core import _json, _utc, utc_now
    job = store.claim_job(now=now, kind="airbnb_details", lease_seconds=120,
                          max_run_detail_requests=DETAIL_RUN_REQUEST_LIMIT,
                          max_run_http_requests=lambda payload: run_request_limit(payload.get("scheduled_airbnb_search")),
                          max_job_detail_requests=DETAIL_CANDIDATES)
    if not job:
        return
    payload = json.loads(job["payload_json"])
    active, profile = store.active_profile(payload["profile_id"])
    config = payload["config"]
    today = datetime.fromisoformat((now or utc_now()).replace("Z", "+00:00")).astimezone(ZoneInfo("America/Montevideo")).date().isoformat()
    with store.connect() as conn:
        retained = conn.execute("SELECT 1 FROM runs WHERE run_id=?", (payload["run_id"],)).fetchone()
    if not retained:
        payload["detail_api_reserved"] = 0
        with store.transaction() as conn:
            conn.execute("UPDATE jobs SET payload_json=? WHERE job_id=? AND lease_token=?", (_json(payload), job["job_id"], job["lease_token"]))
        store.finish_job(job["job_id"], job["lease_token"], error="run_expired", now=now)
        return
    if active != payload["profile_version"] or profile.get("paused") or config["checkin"] < today:
        payload["detail_api_reserved"] = 0
        with store.transaction() as conn:
            conn.execute("UPDATE jobs SET payload_json=? WHERE job_id=? AND lease_token=?", (_json(payload), job["job_id"], job["lease_token"]))
        store.finish_job(job["job_id"], job["lease_token"], error="inactive_profile", now=now)
        return
    session = payload.get("details_session", payload["run_id"])
    http_400_count = store.detail_http_400_count(session)
    if http_400_count >= 3:
        with store.transaction() as conn:
            payload["detail_api_reserved"] = 0
            conn.execute("UPDATE jobs SET payload_json=? WHERE job_id=? AND lease_token=?", (_json(payload), job["job_id"], job["lease_token"]))
            conn.execute("UPDATE jobs SET state='failed',last_error='details_session_stopped',updated_at_utc=? "
                "WHERE kind='airbnb_details' AND state='pending' AND COALESCE(json_extract(payload_json,'$.details_session'),json_extract(payload_json,'$.run_id'))=?", (now or utc_now(), session))
            conn.execute("UPDATE source_run_coverage SET status='partial',stop_reason='details_session_stopped' WHERE run_id=? AND source='airbnb'", (payload["run_id"],))
        store.finish_job(job["job_id"], job["lease_token"], error="details_session_stopped", now=now)
        return
    reservation = payload["detail_api_reserved"]
    requests_before = payload.get("detail_api_requests", 0)
    live_fetch = fetcher is None
    stamp = _utc(now or utc_now())
    with store.connect() as conn:
        probe, retry_at, _ = metadata_429_recovery(store, conn)
        ids = uncached_details(conn, payload["listing_ids"], stamp)
    paused = retry_at is not None and stamp < retry_at
    requested = ids[:1] if probe else ids
    request_config = config | {"listing_ids": requested, "metadata_only_ids": requested,
                               "details_request_limit": 1 if probe else reservation,
                               "http_400_remaining": 3 - http_400_count}
    if live_fetch:
        request_config.update(_details_counter_db=str(store.path), _details_job_id=job["job_id"],
                              _details_lease_token=job["lease_token"])
    try:
        import python_trace as tracing
    except Exception:
        tracing = None
    from .telemetry import exception_fields, report_failure
    scope = tracing.span("rental.details_fetch", run_id=payload["run_id"], job_id=job["job_id"], outcome="unknown") if tracing else contextlib.nullcontext()
    with scope as span:
        try:
            if not ids or paused:
                result = {"items": [], "api_requests": 0,
                          "stop_reason": "details_cooldown" if ids else "details_complete"}
            else:
                result = (fetcher or fetch_details)(request_config)
        except Exception as exc:
            report_failure(exception_fields(exc, stage="details_process"), run_id=payload["run_id"], job_id=job["job_id"])
            raise
        log_http_error(result.get("http_error"), run_id=payload["run_id"])
        for fields in result.get("diagnostics", []):
            report_failure(fields, run_id=payload["run_id"], job_id=job["job_id"])
        if result.get("failure") and result["failure"] not in result.get("diagnostics", []):
            report_failure(result["failure"], run_id=payload["run_id"], job_id=job["job_id"])
        elif not result.get("failure") and result.get("stop_reason") not in {"details_complete", "details_cooldown"}:
            report_failure(dict(stage="details_process"), run_id=payload["run_id"], job_id=job["job_id"])
        if tracing:
            tracing.attribute(span, "outcome", "complete" if result.get("stop_reason") == "details_complete" else "failed")
    successful = set()
    with store.transaction() as conn:
        finalized_at = _utc(clock() if clock else now or utc_now())
        current_job = conn.execute(
            "SELECT payload_json FROM jobs WHERE job_id=? AND state='leased' AND lease_token=? AND lease_until_utc>?",
            (job["job_id"], job["lease_token"], finalized_at),
        ).fetchone()
        if current_job is None:
            return  # A stale worker must leave settlement to the next claim.
        payload = json.loads(current_job["payload_json"])
        accounting_mismatch = False
        if live_fetch:
            persisted_requests = payload.get("detail_api_requests", 0) - requests_before
            if persisted_requests < result["api_requests"]:
                raise ValueError("details_request_accounting_mismatch")
            accounting_mismatch = persisted_requests != result["api_requests"]
        else:
            payload["detail_api_requests"] = payload.get("detail_api_requests", 0) + result["api_requests"]
        failed_ids = merge_detail_errors(payload, result, live=live_fetch, requests_before=requests_before)
        for raw in result["items"]:
            item = _normalized_listing(raw)
            if item["source"] != "airbnb" or item["listing_id"] not in requested[:DETAIL_CANDIDATES]:
                raise ValueError("unexpected_detail_identity")
            row = conn.execute("SELECT * FROM listing_observations WHERE run_id=? AND source='airbnb' AND listing_id=? AND checkin=? AND checkout=? AND guests=?", (payload["run_id"], item["listing_id"], config["checkin"], config["checkout"], config["guests"])).fetchone()
            if row is None:
                raise ValueError("missing_search_observation")
            save_listing_details(conn, raw, item)
            successful.add(item["listing_id"])
            attrs = merge_detail_attributes(json.loads(row["filter_attributes_json"]), item["filter_attributes"])
            conn.execute("UPDATE listing_observations SET filter_attributes_json=? WHERE observation_id=?", (_json(attrs), row["observation_id"]))
        reason = detail_reason(result, result["api_requests"], request_config["details_request_limit"])
        if accounting_mismatch and reason != "http_429":
            reason = "details_budget_deferred"
        completed = set(result.get("completed_ids", successful))
        if not completed <= successful:
            raise ValueError("unexpected_completed_identity")
        if reason == "http_429":
            apply_detail_cooldown(payload, result, reason, datetime.fromisoformat(finalized_at), probe,
                                  set(requested) - completed - failed_ids)
        elif probe and not (completed or result.get("schema_errors")):
            payload["metadata_429_pending"] = True
        if reason == "details_complete" and not set(requested) <= completed | failed_ids:
            reason = "details_incomplete"
        elif reason == "details_complete" and len(requested) < len(ids):
            reason = "request_limit"
        elif reason == "details_complete" and failed_ids:
            reason = "details_partial"
        session_errors = store._detail_http_400_count(conn, session)
        session_errors += len(payload["http_400_errors"]) - len(json.loads(current_job["payload_json"]).get("http_400_errors", []))
        if session_errors >= 3 and reason in {"details_complete", "details_partial", "http_400"}:
            reason = "details_http_400_limit"
        budget_stop = reason in {"request_limit", "details_time_limit"}
        if reason not in {"details_complete", "details_partial", "details_schema_error", "http_400"} and not budget_stop:
            scope = ("COALESCE(json_extract(payload_json,'$.details_session'),json_extract(payload_json,'$.run_id'))"
                     if reason == "details_http_400_limit" else "json_extract(payload_json,'$.run_id')")
            conn.execute("UPDATE jobs SET state='failed',last_error='details_session_stopped',updated_at_utc=? "
                "WHERE kind='airbnb_details' AND state='pending' AND " + scope + "=?",
                (finalized_at, session if reason == "details_http_400_limit" else payload["run_id"]))
        pending = conn.execute("SELECT COUNT(*) FROM jobs WHERE kind='airbnb_details' AND job_id!=? AND json_extract(payload_json,'$.run_id')=? AND state IN ('pending','leased')", (job["job_id"], payload["run_id"])).fetchone()[0]
        failed = conn.execute("SELECT 1 FROM jobs WHERE kind='airbnb_details' AND job_id!=? AND json_extract(payload_json,'$.run_id')=? AND state='failed' LIMIT 1", (job["job_id"], payload["run_id"])).fetchone()
        remaining = [x for x in ids if x not in completed and x not in failed_ids]
        payload["completed_ids"] = sorted(set(payload.get("completed_ids", [])) | completed)
        payload["metadata_only_ids"] = sorted(set(payload.get("metadata_only_ids", [])) | completed)
        payload["detail_api_reserved"] = 0
        if budget_stop and remaining:
            payload["listing_ids"] = remaining
        conn.execute("UPDATE jobs SET payload_json=? WHERE job_id=? AND lease_token=?", (_json(payload), job["job_id"], job["lease_token"]))
        used = conn.execute(
            "SELECT COALESCE(SUM(CAST(json_extract(payload_json,'$.detail_api_requests') AS INTEGER)),0) + "
            "COALESCE(SUM(CAST(json_extract(payload_json,'$.detail_api_reserved') AS INTEGER)),0) "
            "FROM jobs WHERE kind='airbnb_details' AND json_extract(payload_json,'$.run_id')=?", (payload["run_id"],),
        ).fetchone()[0]
        run_requests = conn.execute(
            "SELECT api_requests FROM source_run_coverage WHERE run_id=? AND source='airbnb'",
            (payload["run_id"],),
        ).fetchone()[0]
        reserved = conn.execute(
            "SELECT COALESCE(SUM(CAST(json_extract(payload_json,'$.detail_api_reserved') AS INTEGER)),0) "
            "FROM jobs WHERE kind='airbnb_details' AND json_extract(payload_json,'$.run_id')=?",
            (payload["run_id"],),
        ).fetchone()[0]
        budget_exhausted = (used >= DETAIL_RUN_REQUEST_LIMIT or
                            run_requests + reserved >= run_request_limit(payload.get("scheduled_airbnb_search")))
        if budget_exhausted and reason != "http_429" and (pending or remaining):
            conn.execute(
                "UPDATE jobs SET state='failed',last_error='details_budget_deferred',updated_at_utc=? "
                "WHERE kind='airbnb_details' AND job_id!=? AND (state='pending' OR (state='leased' AND lease_until_utc<=?)) "
                "AND json_extract(payload_json,'$.run_id')=?",
                (finalized_at, job["job_id"], finalized_at, payload["run_id"]),
            )
            if remaining:
                reason = "details_budget_deferred"
                budget_stop = False
            pending = 1
        complete = reason == "details_complete" and not pending and not failed
        status = payload["search_status"] if complete else "partial"
        if complete:
            stop = payload["search_reason"]
        elif budget_exhausted and pending:
            stop = "details_budget_deferred"
        elif reason == "details_complete":
            stop = "details_partial" if failed else "details_pending"
        else:
            stop = reason
        conn.execute("UPDATE source_run_coverage SET api_requests=api_requests+?,status=?,stop_reason=? WHERE run_id=? AND source='airbnb'", (0 if live_fetch else result["api_requests"], status, stop, payload["run_id"]))
        retry = finalized_at if budget_stop and remaining else None
        store.finish_job(job["job_id"], job["lease_token"], error=None if reason == "details_complete" else reason,
                         retry_after=retry, now=finalized_at, conn=conn)
    with store.connect() as conn:
        expected = [row[0] for row in conn.execute("SELECT source FROM source_run_coverage WHERE run_id=?", (payload["run_id"],))]
    store.finish_run(payload["run_id"], expected, now=finalized_at)


if __name__ == "__main__":
    checkpoint = Path(sys.argv[2] if sys.argv[1] == "details" else sys.argv[1])
    started = time.monotonic()
    try:
        if sys.argv[1] == "details":
            collect_details(json.load(sys.stdin), checkpoint)
        else:
            collect(json.load(sys.stdin), checkpoint)
    except Exception as exc:
        # Bootstrap/import/storage failures outside the inner collection catch.
        try:
            with checkpoint.open("a") as output:
                checkpoint_failure({}, output, exc, stage="startup", started=started)
        except Exception:
            pass  # Parent still observes a nonzero child exit if checkpoint storage failed.
        raise SystemExit(1) from None
