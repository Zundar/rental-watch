"""Visibility preferences for the owner's shared Rental topic."""
from base64 import urlsafe_b64encode
from hashlib import sha256
import json
import re
from secrets import token_urlsafe


OFFER_FIELDS = ("qualified", "preliminary_under_budget", "needs_clarification", "over_budget", "excluded_property")


def identity_key(source, listing_id):
    return urlsafe_b64encode(sha256(json.dumps([source, listing_id]).encode()).digest()[:12]).decode()


def revision(conn, identity):
    row = conn.execute(
        "SELECT revision FROM listing_visibility WHERE source=? AND listing_id=?", identity
    ).fetchone()
    return row[0] if row else "0"


def hidden_identities(conn):
    return {tuple(row) for row in conn.execute("SELECT source,listing_id FROM listing_visibility WHERE hidden=1")}


def without_hidden(payload, hidden):
    return {**payload, **{field: [
        offer for offer in payload[field] if not isinstance(offer, dict) or (offer.get("source"), offer.get("listing_id")) not in hidden
    ] for field in OFFER_FIELDS if isinstance(payload.get(field), list)}}


def change_visibility(conn, key, expected, *, hide, now):
    if (not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{16}", key)
            or not isinstance(expected, str) or not re.fullmatch(r"0|[A-Za-z0-9_-]{8}", expected)):
        raise ValueError("invalid_visibility")
    matches = [tuple(row) for row in conn.execute(
        "SELECT source,listing_id FROM listings UNION SELECT source,listing_id FROM listing_visibility"
    ) if identity_key(*row) == key]
    if len(matches) != 1:
        raise ValueError("unknown_listing")
    identity, = matches
    row = conn.execute(
        "SELECT hidden,revision,previous_revision FROM listing_visibility WHERE source=? AND listing_id=?", identity
    ).fetchone()
    current = row["revision"] if row else "0"
    if row and bool(row["hidden"]) == hide and row["previous_revision"] == expected:
        return current
    if current != expected or bool(row and row["hidden"]) == hide:
        raise ValueError("stale_visibility")
    next_revision = token_urlsafe(6)
    conn.execute(
        "INSERT INTO listing_visibility(source,listing_id,hidden,revision,previous_revision) VALUES(?,?,?,?,?) "
        "ON CONFLICT(source,listing_id) DO UPDATE SET hidden=excluded.hidden,revision=excluded.revision,"
        "previous_revision=excluded.previous_revision",
        (*identity, int(hide), next_revision, current),
    )
    if hide:
        conn.execute(
            "INSERT OR IGNORE INTO delivery_visibility_suppression(message_key,source,listing_id) "
            "SELECT d.message_key,?,? FROM delivery_outbox d "
            "WHERE d.state IN ('pending','leased') AND json_extract(d.payload_json,'$.kind') IS NULL "
            "AND EXISTS (SELECT 1 FROM json_each(d.payload_json) field, json_each(CASE WHEN field.type='array' THEN field.value ELSE '[]' END) offer "
            "WHERE field.key IN ('qualified','preliminary_under_budget','needs_clarification','over_budget','excluded_property') "
            "AND field.type='array' AND offer.type='object' "
            "AND json_extract(CASE WHEN offer.type='object' THEN offer.value ELSE '{}' END,'$.source')=? AND json_extract(CASE WHEN offer.type='object' THEN offer.value ELSE '{}' END,'$.listing_id')=?)",
            (*identity, *identity),
        )
        conn.execute(
            "UPDATE delivery_outbox SET state='cancelled',last_error='listing_hidden',updated_at_utc=? "
            "WHERE state='pending' AND json_extract(payload_json,'$.delivery_unit')='object' "
            "AND json_extract(payload_json,'$.listing_identity[0]')=? "
            "AND json_extract(payload_json,'$.listing_identity[1]')=?",
            (now, *identity),
        )
    return next_revision


def suppressed(conn, message_key):
    return {tuple(row) for row in conn.execute(
        "SELECT source,listing_id FROM delivery_visibility_suppression WHERE message_key=?", (message_key,)
    )}


def for_delivery(conn, payload, profile_id, version, message_key):
    """Project the durable payload into the currently visible user-facing digest."""
    if payload.get("kind") in {"incident", "airbnb_comparison"}:
        return payload, None
    hidden = hidden_identities(conn) | suppressed(conn, message_key)
    unit = payload.get("delivery_unit")
    if unit == "object":
        values = payload.get("listing_identity")
        if not isinstance(values, list) or len(values) != 2 or not all(isinstance(value, str) for value in values):
            return payload, None
        identity = tuple(values)
        if identity in hidden:
            return None, None
        return payload, f"renth:h:{identity_key(*identity)}:{revision(conn, identity)}"
    if unit == "header" and payload.get("digest_group_key"):
        objects = [(json.loads(row[0]), row[1] == "cancelled" and row[2] == "listing_hidden") for row in conn.execute(
            "SELECT payload_json,state,last_error FROM delivery_outbox WHERE profile_id=? AND profile_version=? "
            "AND json_extract(payload_json,'$.digest_group_key')=? "
            "AND json_extract(payload_json,'$.delivery_unit')='object' ORDER BY rowid",
            (profile_id, version, payload["digest_group_key"]),
        )]
        visible = [item for item, cancelled in objects
                   if not cancelled and tuple(item.get("listing_identity") or ()) not in hidden]
        if not visible:
            return None, None
        stored_text = payload.get("message_text")
        legacy = payload.get("header_format") != "compact"
        if legacy and len(visible) == len(objects) and isinstance(stored_text, str) and " · Показано: " not in stored_text:
            # Keep stored pre-counter headers when visibility did not change.
            return payload, None
        header = {**payload, **{field: [offer for item in visible for offer in item.get(field, [])]
                                for field in OFFER_FIELDS}}
        if legacy:
            header["header_format"] = "legacy"
        header.pop("message_text", None)
        return header, None
    if not hidden:
        return payload, None
    filtered = without_hidden(payload, hidden)
    if filtered != payload and not any(filtered.get(field) for field in OFFER_FIELDS):
        return None, None
    return filtered, None
