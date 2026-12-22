"""Plain-text Telegram messages from the worker payload; no price arithmetic."""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from datetime import date, datetime
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from .core import AIRBNB_CARD_AMENITIES, LISTING_AMENITIES, LISTING_RULES, _url


def _text(value: Any, limit: int | None = 160) -> str:
    return " ".join("".join(" " if ord(char) < 32 or 127 <= ord(char) <= 159 else char
                            for char in str(value)).split())[:limit]


def _cards(items: Any) -> list[Mapping[str, Any]]:
    return [item for item in items if isinstance(item, Mapping)] if isinstance(items, list) else []


def _type(item: Mapping[str, Any]) -> str:
    return {"entire_home_apt": "Жильё целиком", "room": "Комната", "other": "Другое"}.get(item.get("property_type"), "не уточнено")


def _wifi_line(items):
    for code, label in (("no_wifi", "⚠️ Без Wi-Fi"), ("pocket_only", "⚠️ Только карманный Wi-Fi")):
        if items and all(item.get("wifi_indicator") == code for item in items):
            return label
    return None


def _detail_lines(items: list[Mapping[str, Any]]) -> list[str]:
    details = {}
    for item in items:
        value = item.get("details")
        if isinstance(value, Mapping):
            for key, field in value.items():
                if key not in details:
                    details[key] = field
                elif details[key] != field:
                    details[key] = None
    lines = []
    capacity = details.get("accommodates")
    if type(capacity) is int and 1 <= capacity <= 100:
        lines.append(f"👥 Вместимость: {capacity}")
    rating, count = details.get("rating"), details.get("review_count")
    if type(rating) in {int, float} and 0 < rating <= 5:
        line = "⭐ " + f"{rating:.2f}".replace(".", ",")
        if type(count) is int and 1 <= count <= 1000000:
            line += f" · Отзывов: {count}"
        lines.append(line)
    elif type(count) is int and 1 <= count <= 1000000:
        lines.append(f"Отзывов: {count}")
    indicators = {value for item in items if isinstance(value := item.get("kitchen_indicator"), str)}
    kitchen_line = {"kitchenette": "🍳 Мини-кухня", "no_full_kitchen": "⚠️ Нет полноценной кухни",
                    "no_kitchen": "⚠️ Без кухни"}.get(next(iter(indicators))) if len(indicators) == 1 else None
    if kitchen_line:
        lines.append(kitchen_line)
    wifi_line = _wifi_line(items)
    if wifi_line:
        lines.append(wifi_line)
    for key, allowed in (("amenities", LISTING_AMENITIES), ("house_rules", LISTING_RULES)):
        values = details.get(key)
        if isinstance(values, list):
            labels = [label for code, label in allowed.items() if code in values
                      and not (code == "kitchen" and kitchen_line) and not (code == "wifi" and wifi_line)]
            if labels:
                lines.append(("Правила: " if key == "house_rules" else "✨ ") + " · ".join(labels))
    return lines


def _fee_lines(item: Mapping[str, Any]) -> list[str]:
    lines = []
    breakdown = item.get("price_breakdown")
    if isinstance(breakdown, Mapping):
        for category in ("fees", "taxes"):
            entries = breakdown.get(category)
            if isinstance(entries, list):
                for entry in entries:
                    if isinstance(entry, Mapping) and entry.get("amount") is not None:
                        raw_kind = _text(entry.get("kind", category), 64).lower()
                        kind = {"cleaning": "Уборка", "cleaning fee": "Уборка", "уборка": "Уборка",
                                "service": "Сервисный сбор", "service fee": "Сервисный сбор",
                                "tax": "Налоги", "taxes": "Налоги"}.get(raw_kind, "Дополнительный платёж")
                        currency = _text(entry.get("currency") or "неизвестная валюта", 12)
                        lines.append(f"  {kind}: {currency} {_text(entry['amount'], 40)}")
    return lines


def _price_extras(item: Mapping[str, Any], amount: Any, currency: str) -> list[str]:
    """Keep proven components separate from the displayed quote."""
    parts = [line.strip() for line in _fee_lines(item)]
    breakdown = item.get("price_breakdown")
    if isinstance(breakdown, Mapping):
        for entry in breakdown.get("discounts", []):
            if (isinstance(entry, Mapping) and entry.get("amount") is not None
                    and entry.get("kind") in {"monthly_stay_discount", "discounts"}):
                parts.append(f"💸 За длительное проживание: {_text(entry.get('currency') or '?', 12)} −{_text(entry['amount'], 40)}")
        for entry in breakdown.get("total", []):
            if isinstance(entry, Mapping) and entry.get("kind") == "monthly_total" and entry.get("amount") is not None:
                try:
                    repeated = entry.get("currency") == currency and Decimal(str(entry["amount"])) == Decimal(str(amount))
                except InvalidOperation:
                    repeated = False
                if not repeated:
                    parts.append(f"Месячная сумма Airbnb: {_text(entry.get('currency') or '?', 12)} {_text(entry['amount'], 40)}")
    return list(dict.fromkeys(parts))


def _price_lines(item: Mapping[str, Any], *, preliminary: bool) -> list[str]:
    if preliminary:
        amount = _text(item.get("preliminary_monthly_usd", item.get("monthly_total_amount", "неизвестно")), 40)
        lines = [f"Предварительно: USD {amount}/мес.; полная цена и сборы требуют проверки"]
        fees = _fee_lines(item)
        if fees:
            lines.extend(["Известные сборы и налоги:", *fees])
        return lines
    if "stay_total_usd" not in item and "monthly_total_usd" not in item:
        if item.get("quote_kind") == "monthly" and item.get("quote_amount") is not None and item.get("quote_currency"):
            return [f"Предварительная цена: {_text(item['quote_currency'], 12)} {_text(item['quote_amount'], 40)}/мес.; сравнение с бюджетом не выполнено"]
        if item.get("quote_kind") == "full_period" and item.get("quote_amount") is not None and item.get("quote_currency"):
            return [f"Предварительно за период: {_text(item['quote_currency'], 12)} {_text(item['quote_amount'], 40)}; полная сумма и сборы требуют проверки"]
        return ["Цена не подтверждена; требуется уточнение"]
    amount = _text(item.get("stay_total_usd", item.get("monthly_total_usd", "неизвестно")), 40)
    period = "за период" if "stay_total_usd" in item else "в месяц"
    lines = [f"Подтверждённая цена {period}: USD {amount}"]
    fees = _fee_lines(item)
    if fees:
        lines.append("Сборы и налоги учтены:")
    elif item.get("extra_fees_known"):
        lines.append("Обязательные расходы учтены")
    else:
        lines.append("Обязательные расходы требуют уточнения")
    lines.extend(fees)
    return lines


def _append_card(lines: list[str], item: Mapping[str, Any], stay: Mapping[str, Any], *, preliminary: bool) -> None:
    source = _text(item.get("source") or "Airbnb", 40)
    title = _text(item.get("title") or ("Объявление Airbnb" if source.lower() == "airbnb" else "Объявление"))
    if number := item.get("saved_card_number"):
        title = f"{number}. {title}"
    lines.extend(("", title, f"Район: {_text(item.get('district') or 'не уточнено', 80)} · Тип: {_type(item)}"))
    lines.extend(_detail_lines([item]))
    if stay.get("checkin") and stay.get("checkout"):
        lines.append(f"Период: {_text(stay['checkin'], 40)}–{_text(stay['checkout'], 40)}")
    if stay.get("guests") is not None:
        lines.append(f"Гостей: {_text(stay['guests'], 12)}")
    if item.get("delta_kind") == "new":
        lines.append("Впервые найдено нами")
    elif item.get("delta_kind") in {"price_changed", "price_decreased"}:
        lines.append(f"Исходная цена изменилась: {_text(item.get('quote_currency') or 'неизвестная валюта', 12)} {_text(item.get('previous_quote_amount'), 40)} → {_text(item.get('quote_amount'), 40)}")
        if item.get("candidate_status_changed"):
            lines.append("Также изменился статус кандидата")
    elif item.get("delta_kind") == "status_changed":
        lines.append("Изменился статус кандидата или полнота цены")
    lines.extend(_price_lines(item, preliminary=preliminary))
    try:
        url = _url(item.get("url"))
    except (TypeError, ValueError):
        url = None
    if url:
        lines.append(url)


def _units(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


_SHORT_MONTHS = ("Янв", "Фев", "Мар", "Апр", "Май", "Июн", "Июл", "Авг", "Сен", "Окт", "Ноя", "Дек")


def _short_date(value: date) -> str:
    month = "мая" if value.month == 5 else _SHORT_MONTHS[value.month - 1].lower()
    return f"{value.day} {month}"


def _month(stay: Mapping[str, Any], *, short: bool = False) -> str:
    try:
        value = date.fromisoformat(str(stay["checkin"]))
        if short:
            return _SHORT_MONTHS[value.month - 1]
        return ("Январь", "Февраль", "Март", "Апрель", "Май", "Июнь", "Июль", "Август",
                "Сентябрь", "Октябрь", "Ноябрь", "Декабрь")[value.month - 1] + f" {value.year}"
    except (KeyError, TypeError, ValueError):
        return "месяц"


def _search_horizon(payload: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    # Object stays cover its own quotes; coverage retains the whole search horizon.
    stays = [row["stay"] for row in _cards(payload.get("search_coverage")) if isinstance(row.get("stay"), Mapping)]
    return sorted(stays or _cards(payload.get("stays")), key=lambda stay: (
        str(stay.get("checkin", "")), str(stay.get("checkout", "")), str(stay.get("guests", ""))))


def _stay_label(stay: Mapping[str, Any], *, style: str) -> str:
    label = _month(stay)
    try:
        start, end = (date.fromisoformat(str(stay[key])) for key in ("checkin", "checkout"))
    except (KeyError, TypeError, ValueError):
        if style == "card":
            return f"{label} ({_text(stay.get('checkin'), 40)}–{_text(stay.get('checkout'), 40)})"
        return label
    if style == "scheduled":
        return f"{_short_date(start)} — {_short_date(end)}"
    if style == "legacy_scheduled":
        return f"{label} · {start:%d.%m.%Y}–{end:%d.%m.%Y}"
    if style == "manual" and not (
            start.day == end.day == 1 and (end.year * 12 + end.month) - (start.year * 12 + start.month) == 1):
        return f"{label} ({start.isoformat()}–{end.isoformat()})"
    return label


def _search_month(stay: Mapping[str, Any], index: int, *, style: str = "card") -> str:
    marker = ("🟢 " if index == 1 and style == "card" else "") + f"{index}\ufe0f\u20e3"
    return f"{marker} {_stay_label(stay, style=style)}"


def _airbnb_card_lines(items):
    places = {place for item in items if isinstance(place := item.get("airbnb_location_label"), str) and place}
    choices = [v for item in items if isinstance(v := item.get("airbnb_card_amenities"), list)]
    amenities = [label for name, label in AIRBNB_CARD_AMENITIES.items() if any(name in values for values in choices)]
    lines = [f"📍 {_text(places.pop(), 80)}"] if len(places) == 1 else []
    if amenities:
        lines.append("✨ " + " · ".join(amenities))
    return lines


def _group_card(items: list[tuple[str, Mapping[str, Any]]], stays: list[Mapping[str, Any]], *,
                events_only: bool = False, require_url: bool = False, include_airbnb_extras: bool = True) -> str:
    item = items[0][1]
    source = _text(item.get("source") or "Airbnb", 40)
    title = _text(item.get("title") or ("Объявление Airbnb" if source.lower() == "airbnb" else "Объявление"), None)
    known_types = {_type(value) for _, value in items if value.get("property_type") in {"entire_home_apt", "room", "other"}}
    property_type = next(iter(known_types)) if len(known_types) == 1 else None
    districts = {_text(value.get("district"), 80) for _, value in items if value.get("district")}
    district = next(iter(districts)) if len(districts) == 1 else None
    lines = ["", title]
    kinds = {value.get("delta_kind") for _, value in items}
    if "new" in kinds:
        lines[-1] = "🆕 " + title
    elif "price_decreased" in kinds:
        lines[-1] = "📉 " + title
    offers = {}
    for status, offer in items:
        stay = offer.get("stay")
        if not isinstance(stay, Mapping):
            continue
        key = (stay.get("checkin"), stay.get("checkout"), stay.get("guests"),
               offer.get("quote_kind"), offer.get("quote_currency"))
        offers[key] = (status, offer)
    prices, extras = [], []
    for index, stay in enumerate(stays, 1):
        key_prefix = (stay.get("checkin"), stay.get("checkout"), stay.get("guests"))
        month_offers = [(status, value) for key, (status, value) in offers.items() if key[:3] == key_prefix]
        if not month_offers:
            if not events_only:
                prices.append(f"{_search_month(stay, index)} —")
            continue
        for status, value in month_offers:
            confirmed = (status == "qualified" and value.get("quote_kind") == "full_period"
                         and value.get("stay_total_usd") is not None and value.get("extra_fees_known")
                         and value.get("total_complete"))
            amount = value["stay_total_usd"] if confirmed else value.get(
                "preliminary_monthly_usd", value.get("monthly_total_amount", value.get("quote_amount")))
            currency = "USD" if confirmed else value.get("monthly_total_currency") or value.get("quote_currency") or "?"
            price = f"{currency} {_text(amount, 40).replace('.', ',')}" if amount is not None else "—"
            if value.get("delta_kind") == "price_decreased" and value.get("quote_currency") == "USD":
                try:
                    decrease = Decimal(str(value["previous_quote_amount"])) - Decimal(str(value["quote_amount"]))
                    if decrease.is_finite() and decrease > 0:
                        reduction = f"{decrease:f}"
                        if "." in reduction:
                            reduction = reduction.rstrip("0").rstrip(".")
                        price += f" ↓USD {reduction}"
                except (KeyError, InvalidOperation, TypeError, ValueError):
                    pass
            prices.append(f"{_search_month(stay, index)} {'' if confirmed else '≈ '}{price}")
            extras.extend(f"{_month(stay)} · {line}" for line in _price_extras(value, amount, currency))
    if prices:
        lines.append("💰 " + "\n".join(prices))
    details = [value for value in (district, property_type) if value]
    if details:
        lines.append("🏠 " + " · ".join(details))
    observations = [value for _, value in items]
    lines.extend(_detail_lines(observations))
    if include_airbnb_extras:
        lines.extend(_airbnb_card_lines(observations))
    lines.extend(extras)
    reasons = {value.get("details_reason") for _, value in items} - {None}
    explanations = {"timeout": "таймаут", "budget": "лимит запросов",
                    "failed": "ошибка источника", "not_selected": "не выполнялась",
                    "session_stopped": "сессия остановлена; объект не проверен"}
    reasons = [explanations[reason] for reason in sorted(reasons) if reason in explanations]
    if reasons:
        lines.append("Детализация: " + "; ".join(reasons) + ".")
    try:
        url = _url(item.get("url"))
    except (TypeError, ValueError):
        url = None
    if require_url and (not url or any(char.isspace() for char in url)):
        raise ValueError("rental object requires a valid source URL")
    if url:
        lines.append(url)
    return "\n".join(lines)


def group_offers(payload: Mapping[str, Any], *, price_order: str | None = None, all_periods: bool = False) -> list:
    stays = _search_horizon(payload)
    groups: dict[tuple[str, str], list[tuple[str, Mapping[str, Any]]]] = {}
    for status, field in (("qualified", "qualified"), ("preliminary", "preliminary_under_budget"),
                          ("needs_clarification", "needs_clarification"), ("over_budget", "over_budget"),
                          ("excluded_property", "excluded_property")):
        for item in _cards(payload.get(field)):
            groups.setdefault((str(item.get("source", "")), str(item.get("listing_id", ""))), []).append((status, item))
    def sort_key(entry):
        (source, listing_id), offers = entry
        if price_order is not None:
            prices = []
            for status, item in offers:
                if item.get("stay") not in stays:
                    continue
                amount = item.get("stay_total_usd", item.get("monthly_total_usd")) if status == "qualified" else item.get("preliminary_monthly_usd")
                if all_periods and amount is None and (item.get("monthly_total_currency") or item.get("quote_currency")) == "USD":
                    amount = item.get("monthly_total_amount", item.get("quote_amount"))
                try:
                    value = Decimal(str(amount))
                    if value.is_finite():
                        prices.append(value)
                except (InvalidOperation, TypeError, ValueError):
                    pass
            if prices:
                descending = price_order == "desc"
                price = min(prices)
                if all_periods:
                    price = max(prices).copy_negate() if descending else price
                else:
                    price *= -1 if descending else 1
                return (0, price, source, listing_id)
            return (1, Decimal(0), source, listing_id)
        month = min((stays.index(item.get("stay")) for _, item in offers if item.get("stay") in stays), default=len(stays))
        offers = [(status, item) for status, item in offers if month == len(stays) or item.get("stay") == stays[month]]
        confirmed = any(status == "qualified" and item.get("quote_kind") == "full_period"
                        and item.get("stay_total_usd") is not None and item.get("extra_fees_known")
                        and item.get("total_complete")
                        for status, item in offers)
        amounts = [item.get("stay_total_usd") for status, item in offers
                   if confirmed and status == "qualified" and item.get("quote_kind") == "full_period"
                   and item.get("stay_total_usd") is not None and item.get("extra_fees_known") and item.get("total_complete")]
        if not confirmed:
            amounts = [item.get("preliminary_monthly_usd", item.get("monthly_total_usd"))
                       for status, item in offers if status == "preliminary"
                       and (item.get("monthly_total_currency") or item.get("quote_currency")) == "USD"]
        prices = []
        for amount in amounts:
            try:
                price = Decimal(str(amount))
                if price.is_finite():
                    prices.append(price)
            except (InvalidOperation, TypeError, ValueError):
                pass
        return (month, 0 if confirmed else 1 if prices else 2, min(prices, default=Decimal("Infinity")), source, listing_id)
    return sorted(groups.items(), key=sort_key)


def render_object_delivery(payload: Mapping[str, Any], *, linked_source: bool = True) -> tuple[str, list[dict]]:
    ordered = group_offers(payload)
    if len(ordered) != 1:
        raise ValueError("one object required")
    (source, _), offers = ordered[0]
    stays = _search_horizon(payload)
    for include_airbnb_extras in (True, False):
        card = _group_card(offers, stays, events_only=True, require_url=True,
                           include_airbnb_extras=include_airbnb_extras).strip()
        if _units(card) > 3500:
            error = "rental object and source URL exceed Telegram chunk limit"
            continue
        text, entities = _linked_object_card(card, source, offers, linked_source=linked_source)
        if _units(text) <= 3500:
            return text, entities
        error = "rental object with linked source exceeds Telegram chunk limit"
    raise ValueError(error)


def _linked_object_card(card, source, offers, *, linked_source):
    if not (linked_source and source == "airbnb" and any(offer.get("delta_kind") == "new" for _, offer in offers)):
        return card, []
    days = set()
    for _, offer in offers:
        observed_on = offer.get("observed_on")
        try:
            if date.fromisoformat(observed_on).isoformat() == observed_on:
                days.add(observed_on)
        except (TypeError, ValueError):
            continue
    if not days:
        return card, []
    body, url = card.rsplit("\n", 1)
    entities = [{"type":"text_link", "offset":_units(body + "\n"), "length":len(source), "url":url}]
    return f"{body}\n{source} · наблюдения: {', '.join(sorted(days))}", entities


def rich_object_hide(text: str, entities: list[dict], button: dict) -> dict | None:
    body, _, footer = text.rpartition("\n")
    if (len(entities) != 1 or not footer.startswith("airbnb · наблюдения: ")
            or _units(f"{text} · {button['text']}") > 3500):
        return None
    return {"blocks":[{"type":"paragraph","text":[body + "\n",
        {"type":"url","text":"airbnb","url":entities[0]["url"]},
        " · ",{"type":"button","button":button | {"style":"link"}},footer[len("airbnb"):]
    ]}], "skip_entity_detection":True}


def _render_group_digest(payload: Mapping[str, Any]) -> list[str]:
    if payload.get("delivery_unit") == "object":
        return [render_object_delivery(payload, linked_source=False)[0]]
    stays = _search_horizon(payload)
    ordered = group_offers(payload)
    groups = dict(ordered)
    if payload.get("delivery_unit") == "header" and "message_text" in payload:
        return [payload["message_text"]]
    manual = payload.get("trigger") == "manual"
    compact = not manual and payload.get("header_format") != "legacy"
    period = "вечер" if payload.get("digest_type") == "evening" else "утро"
    if manual:
        period = "ручная проверка"
    slot = ""
    if payload.get("slot_at_utc"):
        try:
            local = datetime.fromisoformat(str(payload["slot_at_utc"]).replace("Z", "+00:00")).astimezone(ZoneInfo("America/Montevideo"))
            slot = _short_date(local.date()) if compact else local.strftime("%d.%m.%Y")
        except (TypeError, ValueError):
            pass
    period_text = f"{slot} · {period}" if slot else period
    if payload.get("notification_events") and not groups:
        return []
    new_count = sum(any(item.get("delta_kind") == "new" for _, item in offers) for offers in groups.values())
    decreased_count = sum(any(item.get("delta_kind") == "price_decreased" for _, item in offers) for offers in groups.values())
    coverage = _cards(payload.get("search_coverage"))
    counts = [(stay, next((row.get("unique_count") for row in coverage if row.get("stay") == stay), None))
              for stay in stays]
    guests = payload.get("guests", 2)
    budget = _text(payload.get("budget_usd", "1000"), 24)
    header = [f"🏙️ Монтевидео · {period_text}"]
    if not compact:
        if manual:
            stays_text = " · ".join(_stay_label(stay, style="manual") for stay in stays)
        else:
            stays_text = "\n".join(_search_month(stay, index, style="legacy_scheduled")
                                   for index, stay in enumerate(stays, 1))
        header.extend([
            f"👥 Гостей: {guests} · 💵 Бюджет: < USD {budget}",
            f"📅 {stays_text}",
            "🔎 ID в поиске Airbnb: " + " · ".join(
                f"{_month(stay, short=True)} {count if count is not None else '—'}" for stay, count in counts),
            f"🆕 новых {new_count} · 📉 подешевели {decreased_count} · Показано: {len(groups)}",
        ])
        if counts and all(count is not None for _, count in counts):
            maximum = max(count for _, count in counts)
            leaders = [stay for stay, count in counts if count == maximum]
            if maximum > 0 and len(leaders) == 1:
                header.append(f"Больше ID в этом поиске: {_month(leaders[0], short=True)} ({maximum}).")
    else:
        whole, _, fraction = budget.partition(".")
        if whole.isascii() and whole.isdecimal() and (not fraction or fraction.isdecimal()):
            budget = f"{int(whole):,}".replace(",", "\u202f")
            if fraction := fraction.rstrip("0"):
                budget += f",{fraction}"
        header.extend([f"👥 {guests} · < US${budget}/мес", "", "🔎 Airbnb · уникальных ID по периодам"])
        header.extend(f"{_search_month(stay, index, style='scheduled')} · {count if count is not None else '—'}"
                      for index, (stay, count) in enumerate(counts, 1))
        delta = []
        if new_count:
            delta.append("🆕 1 новый вариант" if new_count == 1 else f"🆕 Новые: {new_count}")
        if decreased_count:
            delta.append(f"📉 Подешевели: {decreased_count}")
        if (new_count and decreased_count) or len(groups) != new_count + decreased_count:
            delta.append(f"Показано: {len(groups)}")
        if delta:
            header.extend(["", " · ".join(delta)])
    if not groups:
        header.append("Подходящего по бюджету жилья пока нет.")
    if payload.get("run_status") != "complete" or any(row.get("status") != "complete" for row in coverage):
        header.append("Поиск не завершён для всех дат.")
    if not compact:
        header.extend(["Цены из Airbnb.", "≈ Предварительная месячная цена; полная стоимость и сборы неизвестны."])
    else:
        header.append("≈ Ориентир за месяц. Итог и сборы неизвестны.")
    if payload.get("delivery_unit") == "header":
        return ["\n".join(header)]
    context = "🏙️ Аренда · продолжение"
    # At most one header chunk plus one chunk per card; reserve the largest part label.
    part_units = _units(f"Часть {len(ordered) + 1}/{len(ordered) + 1}\n")
    cards = [_group_card(offers, stays, events_only=bool(payload.get("notification_events")))
             for _, offers in ordered]
    chunks = []
    current = "\n".join(header)
    for card in cards:
        if _units(context + "\n" + card) + part_units > 3500:
            raise ValueError("rental card and source URL cannot fit within Telegram chunk limit")
        if _units(current + "\n" + card) + part_units <= 3500:
            current += "\n" + card
        else:
            chunks.append(current)
            current = context + "\n" + card
    chunks.append(current)
    total = len(chunks)
    rendered = [f"Часть {index}/{total}\n{text}" for index, text in enumerate(chunks, 1)]
    if any(_units(text) > 3500 for text in rendered):
        raise ValueError("one complete rental card exceeds Telegram chunk limit")
    return rendered


def render_digest(payload: Mapping[str, Any]) -> list[str]:
    if payload.get("kind") == "airbnb_comparison":
        lines = ["📊 Airbnb до $1 500 · сравнение выдачи"]
        if payload.get("unique_count"):
            lines.append(f"Тип жилья не определён у {payload['unknown_type_count']} из {payload['unique_count']} уникальных объявлений")
        for row in _cards(payload.get("rows")):
            month = _month(row["stay"], short=True)
            line = month
            if not row.get("complete"):
                line += " · сравнение неполное"
                reason = {"Timeout": "таймаут", "TimeoutError": "таймаут", "http_400": "HTTP 400",
                          "http_403": "HTTP 403", "http_429": "HTTP 429", "page_limit": "лимит запросов",
                          "time_limit": "лимит времени", "parse_error": "ошибка разбора"}.get(row.get("reason"))
                if reason:
                    line += f" ({reason})"
            if "c" in row:
                statuses = row.get("variant_status", {})
                variants = []
                for variant in "CDE":
                    status = {"timeout": "таймаут", "http_400": "HTTP 400",
                              "http_403": "HTTP 403", "http_429": "HTTP 429",
                              "partial": "частично", "not_started": "не запущен"}.get(statuses.get(variant))
                    variants.append(f"{variant} {row[variant.lower()]}" + (f" ({status})" if status else ""))
                line += " · " + " / ".join(variants) + f" · D/E добавили {row['additional']} · HTTP {row['requests']}"
            if "qualified" in row:
                line += f" · в бюджете {row['qualified']} подтвержд., {row['preliminary']} предварит."
                if row.get("details_pending"):
                    line += " · уточнения ещё идут"
            lines.append(line)
        return ["\n".join(lines)]
    if payload.get("digest_group"):
        return _render_group_digest(payload)
    stay = payload.get("stay") if isinstance(payload.get("stay"), Mapping) else {}
    confirmed = _cards(payload.get("qualified"))
    preliminary = _cards(payload.get("preliminary_under_budget"))
    unclear = _cards(payload.get("needs_clarification"))
    over_budget = _cards(payload.get("over_budget"))
    excluded = _cards(payload.get("excluded_property"))
    window = f"{_text(stay.get('checkin'))} — {_text(stay.get('checkout'))}" if stay.get("checkin") and stay.get("checkout") else "Месячная аренда"
    evening = payload.get("digest_type") == "evening"
    if evening:
        changes = confirmed + preliminary + unclear + over_budget + excluded
        counts = {kind: sum(item.get("delta_kind") == kind for item in changes)
                  for kind in ("new", "price_changed", "status_changed")}
        lines = [f"Вечерние изменения на {window}",
                 f"Новые: {counts['new']} · изменилась цена: {counts['price_changed']} · обновился статус: {counts['status_changed']}"]
    else:
        lines = [f"Жильё на {window}",
             f"Цены подтверждены: {len(confirmed)} · предварительно в бюджете: {len(preliminary)} · требуют уточнения: {len(unclear)}"]
    if stay.get("guests") is not None:
        lines.append(f"Гостей: {_text(stay['guests'], 12)}")
    search_status = payload.get("search_status", payload.get("run_status"))
    if search_status == "failed":
        lines.append("Поиск недоступен; результат не означает отсутствие жилья.")
    elif search_status != "complete":
        lines.append("Поиск не завершён.")
    if not confirmed and not preliminary and not unclear and not over_budget and not excluded:
        lines.append("Подходящего по бюджету жилья пока нет.")
    for heading, items, is_preliminary in (("Подтверждённая цена", confirmed, False),
                                           ("Предварительная цена, нужна проверка", preliminary, True),
                                           ("Цена или характеристики требуют уточнения", unclear, False)):
        if items:
            lines.append(heading)
            for item in items:
                _append_card(lines, item, stay, preliminary=is_preliminary)
    if evening:
        for heading, items in (("Вышли за бюджет", over_budget), ("Больше не подходят по типу", excluded)):
            if items:
                lines.append(heading)
                for item in items:
                    _append_card(lines, item, stay, preliminary=False)
    chunks: list[str] = []
    chunk = ""
    for line in lines:
        # Each field is bounded before it reaches this line builder; keep complete URLs intact.
        if len(line.encode("utf-16-le")) // 2 > 3500:
            line = line[:1700] + "…"
        candidate = f"{chunk}\n{line}" if chunk else line
        if len(candidate.encode("utf-16-le")) // 2 > 3500:
            chunks.append(chunk)
            chunk = line
        else:
            chunk = candidate
    if chunk:
        chunks.append(chunk)
    return chunks


def render_incident(payload: Mapping[str, Any]) -> str:
    label = {"degraded": "Проблема источника", "reminder": "Проблема сохраняется", "recovered": "Доступ к источнику восстановлен"}[payload["event"]]
    action = "Проверьте статус и настройки источника; секреты вводятся локально." if payload["event"] != "recovered" else "Дополнительных действий не требуется."
    return (f"{label}: {_text(payload['source'])}\nПричина: {_text(payload['reason'])}\n"
            f"Последний успех: {_text(payload.get('last_success_at_utc') or 'не зарегистрирован')}\n{action}")
