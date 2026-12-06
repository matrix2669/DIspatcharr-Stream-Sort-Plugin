from __future__ import annotations

import json
import os
import tempfile
import time
from collections import deque
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import math
from typing import Any, Callable, Mapping

try:
    import fcntl
except ImportError:  # pragma: no cover - Dispatcharr runs on Linux
    fcntl = None


RELIABILITY_PATH = "/data/dispatcharr_stream_sort_reliability.json"
MAX_RECENT_EVENTS = 200
SCHEMA_VERSION = 2
EVIDENCE_HALF_LIFE_DAYS = 14.0
STARTUP_WINDOW_SECONDS = 60.0
PLAYBACK_THROUGHPUT_MIN_SECONDS = 300.0
PLAYBACK_THROUGHPUT_HISTORY_DAYS = 90
PLAYBACK_THROUGHPUT_HISTORY_MAX_ROWS = 1000
SWITCH_FAILOVER_WINDOW_SECONDS = 15.0
SWITCH_RECONNECT_SUPPRESSION_SECONDS = 2.0
TRACKED_EVENTS = {
    "channel_start",
    "channel_stop",
    "channel_buffering",
    "channel_reconnect",
    "channel_error",
    "channel_failover",
    "stream_switch",
}
LOCK_TIMEOUT_SECONDS = 0.25
LOCK_RETRY_SECONDS = 0.005
MAX_QUEUED_OPERATIONS = 256


class ReliabilityLockBusy(RuntimeError):
    """The cache could not be acquired within the contention budget."""


class ReliabilityQueueFull(RuntimeError):
    """A reentrant callback exceeded the transaction queue limit."""


_registry_guard = threading.Lock()
_path_locks: dict[str, threading.Lock] = {}
_transactions = threading.local()
_open_lock_handles: set[Any] = set()


def _after_fork_child() -> None:
    # Close inherited references, but never LOCK_UN: flock ownership is shared
    # with the parent's open file description after fork.
    global _registry_guard, _path_locks, _transactions, _open_lock_handles
    for handle in _open_lock_handles:
        try:
            handle.close()
        except OSError:
            pass
    _registry_guard = threading.Lock()
    _path_locks = {}
    _transactions = threading.local()
    _open_lock_handles = set()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=lambda: _registry_guard.acquire(),
        after_in_parent=lambda: _registry_guard.release(),
        after_in_child=_after_fork_child,
    )


def _normalized_path(path: str) -> str:
    return os.path.realpath(os.path.abspath(os.fspath(path)))


def _active_transactions() -> dict[str, dict[str, Any]]:
    if not hasattr(_transactions, "paths"):
        _transactions.paths = {}
    return _transactions.paths



def _now_utc(now: datetime | None = None) -> datetime:
    value = now or datetime.now(timezone.utc)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _parse_datetime(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _as_int(value: Any) -> int | None:
    try:
        if value in (None, ""):
            return None
        return int(value)
    except (TypeError, ValueError):
        return None


def _as_float(value: Any) -> float | None:
    try:
        if value in (None, ""):
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _empty_cache() -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "updated_at": None,
        "scoring_enabled": True,
        "channels": {},
        "streams": {},
    }


def load_reliability_cache(path: str = RELIABILITY_PATH) -> dict[str, Any]:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            loaded = json.load(handle)
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return _empty_cache()
    if not isinstance(loaded, dict):
        return _empty_cache()
    data = _empty_cache()
    data.update(loaded)
    if not isinstance(data.get("channels"), dict):
        data["channels"] = {}
    if not isinstance(data.get("streams"), dict):
        data["streams"] = {}
    # Schema-1 counters are preserved but excluded from scoring because older
    # channel_error events could be attributed to stale channel state.
    data["schema_version"] = SCHEMA_VERSION
    data["scoring_enabled"] = True
    return data


def _save_reliability_cache(data: Mapping[str, Any], path: str) -> None:
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".stream-sort-reliability-", suffix=".json", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(dict(data), handle, indent=2, sort_keys=True)
            handle.write("\n")
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


@contextmanager
def _locked_cache(path: str):
    """Acquire thread and process locks against one monotonic deadline.

    This budget does not bound a lock owner's resolver or filesystem work.
    """
    owner_pid = os.getpid()
    deadline = time.monotonic() + LOCK_TIMEOUT_SECONDS
    with _registry_guard:
        local_lock = _path_locks.setdefault(path, threading.Lock())
    if not local_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise ReliabilityLockBusy("reliability cache lock timed out")
    handle = None
    locked = False
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        if fcntl is not None:
            with _registry_guard:
                handle = open(f"{path}.lock", "a+", encoding="utf-8")
                _open_lock_handles.add(handle)
            while True:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    locked = True
                    break
                except BlockingIOError:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise ReliabilityLockBusy("reliability cache lock timed out")
                    time.sleep(min(LOCK_RETRY_SECONDS, remaining))
        yield
    finally:
        if os.getpid() == owner_pid:
            try:
                if handle is not None:
                    try:
                        if locked:
                            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                    finally:
                        with _registry_guard:
                            _open_lock_handles.discard(handle)
                            handle.close()
            finally:
                local_lock.release()


def _run_transaction(path: str, operation: Callable[[dict[str, Any]], Any]) -> tuple[bool, Any]:
    normalized = _normalized_path(path)
    active = _active_transactions()
    transaction = active.get(normalized)
    if transaction is not None:
        if transaction["queued_count"] >= MAX_QUEUED_OPERATIONS:
            transaction["failed"] = True
            raise ReliabilityQueueFull("reliability transaction queue is full")
        transaction["queue"].append(operation)
        transaction["queued_count"] += 1
        return False, None
    owner_pid = os.getpid()
    with _locked_cache(normalized):
        transaction = {"queue": deque(), "failed": False, "queued_count": 0}
        active[normalized] = transaction
        try:
            data = load_reliability_cache(normalized)
            result = operation(data)
            if os.getpid() != owner_pid:
                raise RuntimeError("inherited reliability transaction cannot commit after fork")
            changed = not (isinstance(result, dict) and result.get("_cache_unchanged"))
            while transaction["queue"]:
                queued_result = transaction["queue"].popleft()(data)
                if os.getpid() != owner_pid:
                    raise RuntimeError("inherited reliability transaction cannot commit after fork")
                changed |= not (isinstance(queued_result, dict) and queued_result.get("_cache_unchanged"))
            if transaction["failed"]:
                raise ReliabilityQueueFull("reliability transaction queue overflowed")
            if changed:
                _save_reliability_cache(data, normalized)
            return True, result
        finally:
            if os.getpid() == owner_pid:
                del active[normalized]


def _default_stream_resolver(stream_id: int | None, payload: Mapping[str, Any]) -> dict[str, Any] | None:
    try:
        from apps.channels.models import Stream
    except Exception:
        return None

    queryset = Stream.objects.select_related("m3u_account")
    stream = queryset.filter(id=stream_id).first() if stream_id is not None else None
    if stream is None:
        for key in ("stream_url", "channel_url", "new_url", "url"):
            url = str(payload.get(key) or "").strip()
            if not url:
                continue
            stream = queryset.filter(url=url).order_by("id").first()
            if stream is not None:
                break
    if stream is None:
        name = str(payload.get("stream_name") or "").strip()
        if name:
            stream = queryset.filter(name=name).order_by("id").first()
    if stream is None:
        return None

    account = getattr(stream, "m3u_account", None)
    return {
        "stream_id": int(stream.id),
        "stream_name": str(getattr(stream, "name", "") or ""),
        "m3u_account_id": getattr(stream, "m3u_account_id", None),
        "m3u_account_name": str(getattr(account, "name", "") or "") if account else "",
    }


def _resolve_stream(
    stream_id: int | None,
    payload: Mapping[str, Any],
    resolver: Callable[[int | None, Mapping[str, Any]], dict[str, Any] | None],
) -> dict[str, Any] | None:
    try:
        resolved = resolver(stream_id, payload)
    except (ReliabilityLockBusy, ReliabilityQueueFull):
        raise
    except Exception:
        resolved = None
    if isinstance(resolved, Mapping) and _as_int(resolved.get("stream_id")) is not None:
        return dict(resolved)
    if stream_id is None:
        return None
    return {
        "stream_id": stream_id,
        "stream_name": str(payload.get("stream_name") or ""),
        "m3u_account_id": None,
        "m3u_account_name": str(payload.get("provider_name") or ""),
    }


def _channel_key(data: dict[str, Any], payload: Mapping[str, Any]) -> str | None:
    channels = data["channels"]
    channel_id = str(payload.get("channel_id") or "").strip()
    channel_name = str(payload.get("channel_name") or "").strip()
    name_key = f"name:{channel_name}" if channel_name else None
    if channel_id:
        id_key = f"id:{channel_id}"
        if id_key not in channels and name_key and name_key in channels:
            channels[id_key] = channels.pop(name_key)
        return id_key
    return name_key


def _new_stream_entry(stream_id: int) -> dict[str, Any]:
    return {
        "stream_id": stream_id,
        "stream_name": "",
        "m3u_account_id": None,
        "m3u_account_name": "",
        "playback_starts": 0,
        "playback_stops": 0,
        "playback_seconds": 0.0,
        "switches_to": 0,
        "switches_away": 0,
        "buffering_events": 0,
        "buffering_failovers": 0,
        "buffering_failover_seconds": 0.0,
        "failovers": 0,
        "reconnects": 0,
        "reconnects_suppressed": 0,
        "errors": 0,
        "last_event_at": None,
        "last_failure_at": None,
        "last_failure_reason": None,
        "recent_events": [],
        "playback_throughput_history": [],
        "reliability_evidence": _new_evidence(),
    }


def _append_playback_throughput(entry: dict[str, Any], row: Mapping[str, Any], now: datetime) -> None:
    history = list(entry.get("playback_throughput_history") or [])
    history.append(dict(row))
    cutoff = now - timedelta(days=PLAYBACK_THROUGHPUT_HISTORY_DAYS)
    history = [
        candidate for candidate in history
        if (_parse_datetime(candidate.get("observed_at")) or now) >= cutoff
    ]
    entry["playback_throughput_history"] = history[-PLAYBACK_THROUGHPUT_HISTORY_MAX_ROWS:]


def _provider_id(entry: Mapping[str, Any]) -> int | None:
    return _as_int(entry.get("m3u_account_id"))


def _new_evidence() -> dict[str, Any]:
    return {
        "updated_at": None,
        "playback_seconds": 0.0,
        "starts": 0.0,
        "clean_stops": 0.0,
        "startup_failures": 0.0,
        "playback_failures": 0.0,
        "reconnects": 0.0,
        "buffering_events": 0.0,
        "failovers": 0.0,
    }


def _evidence(entry: dict[str, Any], now: datetime) -> dict[str, Any]:
    evidence = entry.setdefault("reliability_evidence", _new_evidence())
    previous = _parse_datetime(evidence.get("updated_at"))
    if previous is not None:
        age_days = max(0.0, (now - previous).total_seconds()) / 86400.0
        factor = math.pow(0.5, age_days / EVIDENCE_HALF_LIFE_DAYS)
        for key in _new_evidence():
            if key != "updated_at":
                evidence[key] = round(float(evidence.get(key) or 0.0) * factor, 6)
    evidence["updated_at"] = now.isoformat()
    return evidence


def _add_evidence(entry: dict[str, Any], now: datetime, **values: float) -> None:
    evidence = _evidence(entry, now)
    for key, value in values.items():
        evidence[key] = round(float(evidence.get(key) or 0.0) + float(value), 6)


def _ensure_stream(data: dict[str, Any], info: Mapping[str, Any] | None, stream_id: int | None) -> dict[str, Any] | None:
    sid = _as_int((info or {}).get("stream_id")) or stream_id
    if sid is None:
        return None
    streams = data["streams"]
    entry = streams.setdefault(str(sid), _new_stream_entry(sid))
    entry.setdefault("reliability_evidence", _new_evidence())
    if info:
        for key in ("stream_name", "m3u_account_id", "m3u_account_name"):
            value = info.get(key)
            if value not in (None, ""):
                entry[key] = value
    return entry


def _append_recent(
    entry: dict[str, Any],
    *,
    event: str,
    at: str,
    payload: Mapping[str, Any],
    role: str | None = None,
    classification: str | None = None,
    counted: bool | None = None,
) -> None:
    item: dict[str, Any] = {"event": event, "timestamp": at}
    if role:
        item["role"] = role
    if classification:
        item["classification"] = classification
    if counted is not None:
        item["counted"] = bool(counted)
    for key in ("channel_name", "reason", "error_type", "error_message", "attempts", "duration", "speed"):
        value = payload.get(key)
        if value not in (None, ""):
            item[key] = value
    recent = entry.setdefault("recent_events", [])
    recent.append(item)
    if len(recent) > MAX_RECENT_EVENTS:
        del recent[:-MAX_RECENT_EVENTS]
    entry["last_event_at"] = at


def _add_playback_seconds(data: dict[str, Any], channel_state: Mapping[str, Any], stream_id: int | None, now: datetime) -> None:
    if stream_id is None:
        return
    started = _parse_datetime(channel_state.get("active_since"))
    if started is None:
        return
    seconds = max(0.0, (now - started).total_seconds())
    entry = _ensure_stream(data, None, stream_id)
    if entry is not None:
        entry["playback_seconds"] = round(float(entry.get("playback_seconds") or 0.0) + seconds, 3)
        _add_evidence(entry, now, playback_seconds=seconds)


def _touch_failure(entry: dict[str, Any], at: str, reason: str) -> None:
    entry["last_failure_at"] = at
    entry["last_failure_reason"] = reason or "unknown"


def _switch_context(channel_state: Mapping[str, Any], now: datetime) -> tuple[int | None, int | None, float | None]:
    switch_at = _parse_datetime(channel_state.get("last_switch_at"))
    if switch_at is None:
        return None, None, None
    age = (now - switch_at).total_seconds()
    return (
        _as_int(channel_state.get("last_switch_previous_stream_id")),
        _as_int(channel_state.get("last_switch_stream_id")),
        age,
    )


def reset_reliability_cache(path: str = RELIABILITY_PATH) -> bool:
    """Clear history; return False if queued in a reentrant transaction."""
    def clear(data: dict[str, Any]) -> None:
        data.clear()
        data.update(_empty_cache())

    committed, _ = _run_transaction(path, clear)
    return committed


def record_runtime_event(
    event_name: str | None,
    payload: Mapping[str, Any] | None,
    *,
    logger=None,
    path: str = RELIABILITY_PATH,
    resolver: Callable[[int | None, Mapping[str, Any]], dict[str, Any] | None] = _default_stream_resolver,
    now: datetime | None = None,
    settings: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    event = str(event_name or "").strip()
    if event not in TRACKED_EVENTS:
        return {
            "status": "ok",
            "message": "Runtime reliability collector is event-driven; no supported event was supplied.",
            "recorded": False,
            "counted": False,
            "classification": None,
            "scoring_applied": False,
            "path": path,
        }

    payload_dict = dict(payload or {})
    from .storage import selected_store
    store = selected_store(settings or {})
    if store:
        store.check_schema()

    def apply_event(data: dict[str, Any]) -> dict[str, Any]:
        # Live processing time belongs to serialized state, not callback arrival.
        # Explicit historical timestamps retain the freshness guard used by tests/imports.
        now_dt = _now_utc(now)
        now_iso = now_dt.isoformat()
        recorded_stream_id: int | None = None
        event_counted = True
        event_classification: str | None = None
        key = _channel_key(data, payload_dict)
        if key is None:
            return {
                "status": "ok",
                "message": f"Ignored {event}: event payload did not identify a channel.",
                "_cache_unchanged": True,
                "recorded": False,
                "counted": False,
                "classification": None,
                "scoring_applied": False,
                "path": path,
            }

        channel_state = data["channels"].setdefault(
            key,
            {
                "channel_name": str(payload_dict.get("channel_name") or ""),
                "active_stream_id": None,
                "active_since": None,
                "last_switch_previous_stream_id": None,
                "last_switch_stream_id": None,
                "last_switch_at": None,
                "session_failure_at": None,
                "session_switched": False,
            },
        )
        if payload_dict.get("channel_name"):
            channel_state["channel_name"] = str(payload_dict["channel_name"])

        direct_stream_id = _as_int(payload_dict.get("stream_id"))
        current_stream_id = _as_int(channel_state.get("active_stream_id"))
        direct_info = _resolve_stream(direct_stream_id, payload_dict, resolver)
        resolved_stream_id = _as_int((direct_info or {}).get("stream_id"))

        if event == "channel_start":
            sid = resolved_stream_id or direct_stream_id or current_stream_id
            info = direct_info or _resolve_stream(sid, payload_dict, resolver)
            if current_stream_id is not None and current_stream_id != sid:
                _add_playback_seconds(data, channel_state, current_stream_id, now_dt)
            entry = _ensure_stream(data, info, sid)
            if entry is not None:
                entry["playback_starts"] = int(entry.get("playback_starts") or 0) + 1
                _add_evidence(entry, now_dt, starts=1)
                _append_recent(entry, event=event, at=now_iso, payload=payload_dict)
                sid = int(entry["stream_id"])
                channel_state["active_stream_id"] = sid
                channel_state["active_since"] = now_iso
                channel_state["session_failure_at"] = None
                channel_state["session_switched"] = False
                recorded_stream_id = sid

        elif event == "stream_switch":
            new_sid = resolved_stream_id or direct_stream_id
            previous_sid = _as_int(payload_dict.get("previous_stream_id")) or current_stream_id
            if previous_sid is not None and previous_sid != new_sid:
                _add_playback_seconds(data, channel_state, previous_sid, now_dt)
                previous_info = _resolve_stream(previous_sid, payload_dict, resolver)
                previous_entry = _ensure_stream(data, previous_info, previous_sid)
                if previous_entry is not None:
                    previous_entry["switches_away"] = int(previous_entry.get("switches_away") or 0) + 1
                    _append_recent(previous_entry, event=event, at=now_iso, payload=payload_dict, role="away")
            new_info = direct_info or _resolve_stream(new_sid, payload_dict, resolver)
            new_entry = _ensure_stream(data, new_info, new_sid)
            if new_entry is not None:
                new_sid = int(new_entry["stream_id"])
                new_entry["switches_to"] = int(new_entry.get("switches_to") or 0) + 1
                _append_recent(new_entry, event=event, at=now_iso, payload=payload_dict, role="to")
                channel_state["active_stream_id"] = new_sid
                channel_state["active_since"] = now_iso
                channel_state["session_failure_at"] = None
                recorded_stream_id = new_sid
            channel_state["last_switch_previous_stream_id"] = previous_sid
            channel_state["last_switch_stream_id"] = new_sid
            channel_state["last_switch_at"] = now_iso
            channel_state["session_switched"] = True

        elif event == "channel_failover":
            previous_sid = _as_int(payload_dict.get("previous_stream_id"))
            recent_previous = None
            switch_at = _parse_datetime(channel_state.get("last_switch_at"))
            if switch_at is not None and (now_dt - switch_at).total_seconds() <= SWITCH_FAILOVER_WINDOW_SECONDS:
                recent_previous = _as_int(channel_state.get("last_switch_previous_stream_id"))
            failing_sid = previous_sid or recent_previous or direct_stream_id or current_stream_id
            info = _resolve_stream(failing_sid, payload_dict, resolver)
            entry = _ensure_stream(data, info, failing_sid)
            if entry is not None:
                reason = str(payload_dict.get("reason") or "failover")
                entry["failovers"] = int(entry.get("failovers") or 0) + 1
                _add_evidence(entry, now_dt, failovers=1)
                if reason == "buffering_timeout":
                    entry["buffering_failovers"] = int(entry.get("buffering_failovers") or 0) + 1
                    duration = _as_float(payload_dict.get("duration"))
                    if duration is not None:
                        entry["buffering_failover_seconds"] = round(
                            float(entry.get("buffering_failover_seconds") or 0.0) + max(0.0, duration), 3
                        )
                    _append_playback_throughput(entry, {
                        "observed_at": now_iso,
                        "kind": "delivery_failure",
                        "status": "insufficient",
                        "reason": reason,
                        "speed": payload_dict.get("speed"),
                        "m3u_account_id": _provider_id(entry),
                        "eligible_for_throughput": True,
                    }, now_dt)
                _touch_failure(entry, now_iso, reason)
                channel_state["session_failure_at"] = now_iso
                _append_recent(entry, event=event, at=now_iso, payload=payload_dict)
                recorded_stream_id = int(entry["stream_id"])
            channel_state["last_switch_previous_stream_id"] = None
            channel_state["last_switch_stream_id"] = None
            channel_state["last_switch_at"] = None

        elif event == "channel_reconnect":
            previous_sid, switch_sid, switch_age = _switch_context(channel_state, now_dt)
            reported_sid = resolved_stream_id or direct_stream_id
            switch_internal = (
                switch_age is not None
                and 0.0 <= switch_age <= SWITCH_RECONNECT_SUPPRESSION_SECONDS
                and previous_sid is not None
                and switch_sid is not None
                and current_stream_id == switch_sid
                and reported_sid == previous_sid
            )
            if switch_internal:
                info = direct_info or _resolve_stream(previous_sid, payload_dict, resolver)
                entry = _ensure_stream(data, info, previous_sid)
                if entry is not None:
                    entry["reconnects_suppressed"] = int(entry.get("reconnects_suppressed") or 0) + 1
                    _append_recent(
                        entry,
                        event=event,
                        at=now_iso,
                        payload=payload_dict,
                        classification="switch_internal",
                        counted=False,
                    )
                    recorded_stream_id = int(entry["stream_id"])
                event_counted = False
                event_classification = "switch_internal"
            else:
                # Once Stream Sort has observed a switch, its active stream state is
                # more current than a reconnect payload that may have been resolved
                # from stale Redis metadata.
                sid = current_stream_id or resolved_stream_id or direct_stream_id
                info = direct_info if sid == resolved_stream_id else _resolve_stream(sid, payload_dict, resolver)
                entry = _ensure_stream(data, info, sid)
                if entry is not None:
                    entry["reconnects"] = int(entry.get("reconnects") or 0) + 1
                    _add_evidence(entry, now_dt, reconnects=1)
                    _append_recent(entry, event=event, at=now_iso, payload=payload_dict)
                    recorded_stream_id = int(entry["stream_id"])

        elif event in {"channel_buffering", "channel_error"}:
            # channel_error omits stream_id in current Dispatcharr releases but
            # includes the failing URL. Prefer URL resolution over cached state.
            sid = resolved_stream_id or direct_stream_id or current_stream_id
            info = direct_info or _resolve_stream(sid, payload_dict, resolver)
            entry = _ensure_stream(data, info, sid)
            if entry is not None:
                if event == "channel_buffering":
                    entry["buffering_events"] = int(entry.get("buffering_events") or 0) + 1
                    _add_evidence(entry, now_dt, buffering_events=1)
                else:
                    entry["errors"] = int(entry.get("errors") or 0) + 1
                    reason = str(payload_dict.get("reason") or payload_dict.get("error_type") or "channel_error")
                    _touch_failure(entry, now_iso, reason)
                    channel_state["session_failure_at"] = now_iso
                    started = _parse_datetime(channel_state.get("active_since"))
                    age = (now_dt - started).total_seconds() if started is not None and sid == current_stream_id else None
                    classification = "startup_failure" if age is None or age < STARTUP_WINDOW_SECONDS else "playback_failure"
                    _add_evidence(entry, now_dt, **{f"{classification}s": 1})
                    event_classification = classification
                _append_recent(entry, event=event, at=now_iso, payload=payload_dict, classification=event_classification)
                recorded_stream_id = int(entry["stream_id"])

        elif event == "channel_stop":
            sid = current_stream_id or direct_stream_id or resolved_stream_id
            if sid is not None:
                _add_playback_seconds(data, channel_state, sid, now_dt)
            info = direct_info if sid == resolved_stream_id else _resolve_stream(sid, payload_dict, resolver)
            entry = _ensure_stream(data, info, sid)
            if entry is not None:
                entry["playback_stops"] = int(entry.get("playback_stops") or 0) + 1
                started = _parse_datetime(channel_state.get("active_since"))
                session_failure = _parse_datetime(channel_state.get("session_failure_at"))
                clean_seconds = (now_dt - started).total_seconds() if started is not None else 0.0
                clean_session = (
                    started is not None
                    and clean_seconds >= STARTUP_WINDOW_SECONDS
                    and (session_failure is None or session_failure < started)
                    and not bool(channel_state.get("session_switched"))
                )
                if clean_session:
                    _add_evidence(entry, now_dt, clean_stops=1)
                    entry["last_clean_playback_at"] = now_iso
                    entry["last_clean_playback_seconds"] = round(clean_seconds, 3)
                    entry["last_clean_playback_m3u_account_id"] = _provider_id(entry)
                    try:
                        runtime = float(payload_dict.get("runtime") or clean_seconds)
                        total_bytes = int(payload_dict.get("total_bytes"))
                    except (TypeError, ValueError):
                        runtime = 0.0
                        total_bytes = 0
                    if runtime > 0 and total_bytes > 0:
                        measured_mbps = total_bytes * 8.0 / runtime / 1_000_000.0
                        _append_playback_throughput(entry, {
                            "observed_at": now_iso,
                            "kind": "clean_playback",
                            "status": "observed",
                            "runtime_seconds": round(runtime, 3),
                            "total_bytes": total_bytes,
                            "measured_mbps": round(measured_mbps, 4),
                            "m3u_account_id": _provider_id(entry),
                            "eligible_for_content": runtime >= STARTUP_WINDOW_SECONDS,
                            "eligible_for_throughput": runtime >= PLAYBACK_THROUGHPUT_MIN_SECONDS,
                        }, now_dt)
                _append_recent(entry, event=event, at=now_iso, payload=payload_dict)
                recorded_stream_id = int(entry["stream_id"])
            channel_state["active_stream_id"] = None
            channel_state["active_since"] = None
            channel_state["last_switch_previous_stream_id"] = None
            channel_state["last_switch_stream_id"] = None
            channel_state["last_switch_at"] = None
            channel_state["session_failure_at"] = None
            channel_state["session_switched"] = False

        channel_state["updated_at"] = now_iso
        data["updated_at"] = now_iso
        data["scoring_enabled"] = True
        if recorded_stream_id is None:
            event_counted = False
        return {"stream_id": recorded_stream_id, "counted": event_counted,
                "classification": event_classification}

    try:
        if store:
            with store.playback_event(payload_dict, resolver) as data:
                result = apply_event(data)
            committed = True
        else:
            committed, result = _run_transaction(path, apply_event)
    except ReliabilityLockBusy:
        return {"status": "busy", "message": "Runtime reliability cache is busy; event was not recorded.",
                "event": event, "recorded": False, "counted": False,
                "classification": None, "scoring_applied": False, "path": path}
    if not committed:
        return {"status": "queued", "message": "Runtime reliability event queued; not yet persisted.",
                "event": event, "recorded": False, "counted": False,
                "classification": None, "scoring_applied": False, "path": path}
    if "stream_id" not in result:
        result.pop("_cache_unchanged", None)
        return result
    recorded_stream_id = result["stream_id"]
    event_counted = result["counted"]
    event_classification = result["classification"]
    if recorded_stream_id is None:
        event_counted = False
    if logger is not None:
        logger.info(
            "[Reliability] event=%s stream=%s channel=%s recorded=%s counted=%s classification=%s scoring=enabled",
            event,
            recorded_stream_id or "unknown",
            payload_dict.get("channel_name") or payload_dict.get("channel_id") or "unknown",
            recorded_stream_id is not None,
            event_counted,
            event_classification or "normal",
        )
    return {
        "status": "ok",
        "message": f"Runtime reliability event recorded: {event}",
        "event": event,
        "stream_id": recorded_stream_id,
        "recorded": recorded_stream_id is not None,
        "counted": event_counted,
        "classification": event_classification,
        "scoring_applied": True,
        "path": path,
    }
