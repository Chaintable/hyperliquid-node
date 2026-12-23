"""Per-stream event extraction and user filtering into event-level Kafka payloads."""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass


@dataclass(frozen=True)
class MatchedEvent:
    """Single event ready to publish to Kafka, partitioned by lowercase user address."""

    user: str
    payload: bytes


def _norm_if_matched(raw: object, watched_users: frozenset[str] | None) -> str | None:
    if not isinstance(raw, str):
        return None
    addr = raw.strip().lower()
    if not addr:
        return None
    if watched_users is not None and addr not in watched_users:
        return None
    return addr


def _serialize_event_envelope(
    block_obj: dict[str, object],
    user: str,
    event_body: object,
) -> bytes:
    envelope = {
        "block_number": block_obj.get("block_number"),
        "block_time": block_obj.get("block_time"),
        "local_time": block_obj.get("local_time"),
        "user": user,
        "event": event_body,
    }
    return json.dumps(envelope, separators=(",", ":")).encode("utf-8")


def _extract_fills(
    block_obj: dict[str, object],
    events: list[object],
    watched_users: frozenset[str] | None,
) -> list[MatchedEvent]:
    """Extract per-user fill events from node_fills_by_block ([user_address, fill_obj]).

    HyperCore emits separate fill entries for maker and taker (including liquidatedUser),
    so matching event[0] guarantees each user receives only their own fill side/PnL.
    """
    matched: list[MatchedEvent] = []
    for event in events:
        if isinstance(event, list) and len(event) >= 2:
            user = _norm_if_matched(event[0], watched_users)
            if user is not None:
                matched.append(
                    MatchedEvent(
                        user=user,
                        payload=_serialize_event_envelope(block_obj, user, event[1]),
                    )
                )
        elif isinstance(event, dict):
            user = _norm_if_matched(event.get("user"), watched_users)
            if user is not None:
                matched.append(
                    MatchedEvent(
                        user=user,
                        payload=_serialize_event_envelope(block_obj, user, event),
                    )
                )
    return matched


def _extract_order_statuses(
    block_obj: dict[str, object],
    events: list[object],
    watched_users: frozenset[str] | None,
) -> list[MatchedEvent]:
    """Extract per-user order status events from node_order_statuses_by_block."""
    matched: list[MatchedEvent] = []
    for event in events:
        if not isinstance(event, dict):
            continue
        user = _norm_if_matched(event.get("user"), watched_users)
        if user is not None:
            matched.append(
                MatchedEvent(
                    user=user,
                    payload=_serialize_event_envelope(block_obj, user, event),
                )
            )
    return matched


def _dedup_ordered(addrs: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for addr in addrs:
        if addr not in seen:
            seen.add(addr)
            out.append(addr)
    return out


def _extract_misc_event_for_users(
    block_obj: dict[str, object],
    event: object,
    watched_users: frozenset[str] | None,
) -> list[MatchedEvent]:
    """Extract 0..N per-user MatchedEvents from a single misc_events entry.

    Multi-party events (e.g., LedgerUpdate internalTransfer involving two watched users)
    produce one Kafka message per matched user so each user's partition receives it.
    Hourly Funding events are split per matched user with only that user's deltas.
    """
    if not isinstance(event, dict):
        return []

    inner = event.get("inner")
    if not isinstance(inner, dict):
        user = _norm_if_matched(event.get("user"), watched_users)
        if user is None:
            return []
        return [
            MatchedEvent(
                user=user,
                payload=_serialize_event_envelope(block_obj, user, event),
            )
        ]

    # LedgerUpdate: {users: [...], delta: {type, user, destination, liquidatedUser, ...}}
    ledger = inner.get("LedgerUpdate")
    if isinstance(ledger, dict):
        matched_users: list[str] = []
        users = ledger.get("users")
        if isinstance(users, list):
            for u in users:
                addr = _norm_if_matched(u, watched_users)
                if addr is not None:
                    matched_users.append(addr)
        delta = ledger.get("delta")
        if isinstance(delta, dict):
            for field in ("user", "destination", "liquidatedUser", "vault"):
                addr = _norm_if_matched(delta.get(field), watched_users)
                if addr is not None:
                    matched_users.append(addr)
        return [
            MatchedEvent(
                user=addr,
                payload=_serialize_event_envelope(block_obj, addr, event),
            )
            for addr in _dedup_ordered(matched_users)
        ]

    # Funding: {deltas: [{user, coin, funding_amount, ...}, ...]}
    # Emit one event per matched user containing only that user's funding deltas.
    funding = inner.get("Funding")
    if isinstance(funding, dict):
        deltas = funding.get("deltas")
        if not isinstance(deltas, list):
            return []
        by_user: dict[str, list[dict[str, object]]] = defaultdict(list)
        for d in deltas:
            if not isinstance(d, dict):
                continue
            addr = _norm_if_matched(d.get("user"), watched_users)
            if addr is not None:
                by_user[addr].append(d)
        results: list[MatchedEvent] = []
        for addr, user_deltas in by_user.items():
            trimmed_event = {
                **event,
                "inner": {
                    **inner,
                    "Funding": {**funding, "deltas": user_deltas},
                },
            }
            results.append(
                MatchedEvent(
                    user=addr,
                    payload=_serialize_event_envelope(block_obj, addr, trimmed_event),
                )
            )
        return results

    # CDeposit, CWithdrawal, Delegation: {user: "0x...", ...}
    for variant in ("CDeposit", "CWithdrawal", "Delegation"):
        body = inner.get(variant)
        if isinstance(body, dict):
            addr = _norm_if_matched(body.get("user"), watched_users)
            if addr is None:
                return []
            return [
                MatchedEvent(
                    user=addr,
                    payload=_serialize_event_envelope(block_obj, addr, event),
                )
            ]

    # ValidatorRewards: {validator_to_reward: [[addr, reward], ...] or {addr: reward}}
    rewards = inner.get("ValidatorRewards")
    if isinstance(rewards, dict):
        vtr = rewards.get("validator_to_reward")
        matched_users = []
        if isinstance(vtr, dict):
            for k in vtr.keys():
                addr = _norm_if_matched(k, watched_users)
                if addr is not None:
                    matched_users.append(addr)
        elif isinstance(vtr, list):
            for entry in vtr:
                if isinstance(entry, list) and entry:
                    addr = _norm_if_matched(entry[0], watched_users)
                    if addr is not None:
                        matched_users.append(addr)
        return [
            MatchedEvent(
                user=addr,
                payload=_serialize_event_envelope(block_obj, addr, event),
            )
            for addr in _dedup_ordered(matched_users)
        ]

    # Forward-compatible fallback for any future MiscEventInner variant.
    matched_users = []
    for body in inner.values():
        if not isinstance(body, dict):
            continue
        addr = _norm_if_matched(body.get("user"), watched_users)
        if addr is not None:
            matched_users.append(addr)
        users = body.get("users")
        if isinstance(users, list):
            for u in users:
                addr = _norm_if_matched(u, watched_users)
                if addr is not None:
                    matched_users.append(addr)
    return [
        MatchedEvent(
            user=addr,
            payload=_serialize_event_envelope(block_obj, addr, event),
        )
        for addr in _dedup_ordered(matched_users)
    ]


def _extract_misc_events(
    block_obj: dict[str, object],
    events: list[object],
    watched_users: frozenset[str] | None,
) -> list[MatchedEvent]:
    matched: list[MatchedEvent] = []
    for event in events:
        matched.extend(_extract_misc_event_for_users(block_obj, event, watched_users))
    return matched


def extract_matched_events(
    stream_name: str,
    block_obj: dict[str, object],
    watched_users: frozenset[str] | None,
) -> list[MatchedEvent]:
    """Unpack a --batch-by-block JSON object into individual per-user MatchedEvents.

    When watched_users is a frozenset, only events for those addresses are returned.
    When watched_users is None (filtering disabled), all events with a user address are returned.
    """
    events = block_obj.get("events")
    if not isinstance(events, list) or not events:
        return []
    if watched_users is not None and not watched_users:
        return []

    if stream_name == "fills":
        return _extract_fills(block_obj, events, watched_users)
    if stream_name == "order_statuses":
        return _extract_order_statuses(block_obj, events, watched_users)
    if stream_name == "misc_events":
        return _extract_misc_events(block_obj, events, watched_users)

    return _extract_order_statuses(block_obj, events, watched_users)
