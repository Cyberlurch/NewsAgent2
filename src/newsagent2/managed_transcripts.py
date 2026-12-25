from __future__ import annotations

import os
import re
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from statistics import median
from typing import Any

import requests

from .store_io import read_store, atomic_store
from .run_context import path_for

_ALLOWED = {"none", "transcriptapi", "supadata", "generic"}


ATTEMPTS_PATH = Path("state/youtube_transcript_attempts.json")

def _utc_now() -> datetime:
    return datetime.now(timezone.utc)

def _attempts_valid(value):
    return isinstance(value, dict) and isinstance(value.get("attempts"), dict)


def _load_attempts() -> dict[str, Any]:
    return read_store(path_for("YOUTUBE_TRANSCRIPT_ATTEMPTS_PATH", ATTEMPTS_PATH), {"attempts": {}},
                      kind="youtube_transcript_attempts", validate=_attempts_valid)


def _save_attempts(data: dict[str, Any]) -> None:
    atomic_store(path_for("YOUTUBE_TRANSCRIPT_ATTEMPTS_PATH", ATTEMPTS_PATH), data,
                 kind="youtube_transcript_attempts", validate=_attempts_valid)


def transient_failure(kind: str) -> bool:
    return bool(re.fullmatch(r"request_failed|http_408|http_5[0-9]{2}", kind or ""))


def _status_retry_after(status: str, kind: str, retry_after: str = "") -> str:
    if status in {"auth_error", "success"}:
        return ""
    now = _utc_now()
    delay = timedelta(days={"empty": 14, "rate_limited": 1}.get(status, 3))
    if transient_failure(kind):
        delay = timedelta(hours=6)
    due = now + delay
    if isinstance(retry_after, str) and retry_after.strip():
        try:
            value = retry_after.strip()
            requested = now + timedelta(seconds=int(value)) if value.isdecimal() else parsedate_to_datetime(value)
            if requested.tzinfo is not None:
                due = max(due, requested.astimezone(timezone.utc))
        except (ValueError, TypeError, OverflowError):
            pass
    return due.isoformat()


def due_transcript_retries(ids: set[str]) -> set[str]:
    """Only unsent candidates with a real, retryable provider failure qualify."""
    provider = (os.getenv("YOUTUBE_TRANSCRIPT_PROVIDER") or "none").strip().lower()
    if not ids or provider == "none" or provider not in _ALLOWED:
        return set()
    attempts = _load_attempts()["attempts"]
    due = set()
    for iid in ids:
        previous = attempts.get(f"{provider}:{iid}")
        if (isinstance(previous, dict) and previous.get("video_id") == iid
                and previous.get("provider") == provider and previous.get("status") == "error"
                and transient_failure(str(previous.get("error_kind") or ""))
                and _can_retry(previous, provider, None)):
            due.add(iid)
    return due

def _can_retry(entry: dict[str, Any], provider: str, diagnostics: dict[str, Any] | None) -> bool:
    if not entry or str(entry.get("provider") or "") != provider:
        return True
    status = str(entry.get("status") or "")
    retry_after = str(entry.get("retry_after_utc") or "")
    if status == "success":
        _inc(diagnostics, "managed_transcript_skipped_previous_success_total")
        return False
    if status == "auth_error":
        _inc(diagnostics, "managed_transcript_skipped_retry_cooldown_total")
        return False
    if not retry_after:
        _inc(diagnostics, "managed_transcript_retry_due_total")
        return True
    try:
        due = datetime.fromisoformat(retry_after.replace("Z", "+00:00"))
        if due.tzinfo is None:
            due = due.replace(tzinfo=timezone.utc)
    except Exception:
        _inc(diagnostics, "managed_transcript_retry_due_total")
        return True
    if _utc_now() >= due:
        _inc(diagnostics, "managed_transcript_retry_due_total")
        return True
    _inc(diagnostics, "managed_transcript_skipped_retry_cooldown_total")
    return False

def _record_attempt(video_id: str, provider: str, status: str, error_kind: str, retry_after: str = "") -> str:
    data = _load_attempts()
    now = _utc_now().replace(microsecond=0).isoformat()
    norm = "error"
    if status == "success": norm = "success"
    elif status == "empty": norm = "empty"
    elif error_kind == "rate_limited": norm = "rate_limited"
    elif error_kind == "auth_error" or status == "misconfigured": norm = "auth_error"
    rec = {"video_id": video_id, "provider": provider, "last_attempt_utc": now, "status": norm,
           "error_kind": error_kind, "retry_after_utc": _status_retry_after(norm, error_kind, retry_after)}
    data.setdefault("attempts", {})[f"{provider}:{video_id}"] = rec
    _save_attempts(data)
    return rec["retry_after_utc"]


def _inc(d: dict[str, Any] | None, key: str, n: int = 1) -> None:
    if d is None:
        return
    d[key] = int(d.get(key, 0)) + n


def _parse_langs() -> list[str]:
    raw = (os.getenv("MANAGED_TRANSCRIPT_LANGS") or "de,en,sv").strip()
    langs = [x.strip() for x in raw.split(",") if x.strip()]
    return langs or ["de", "en", "sv"]


def _norm_text(text: str) -> str:
    return " ".join((text or "").split()).strip()


def _extract_text(body: Any) -> str:
    if isinstance(body, dict):
        for key in ("text", "content", "transcript"):
            val = body.get(key)
            if isinstance(val, str):
                return _norm_text(val)
            if isinstance(val, list):
                return _norm_text(" ".join(str(x.get("text") or "") for x in val if isinstance(x, dict)))
        seg = body.get("segments")
        if isinstance(seg, list):
            return _norm_text(" ".join(str(x.get("text") or "") for x in seg if isinstance(x, dict)))
    elif isinstance(body, list):
        return _norm_text(" ".join(str(x.get("text") or "") for x in body if isinstance(x, dict)))
    return ""


def _base_result(provider: str, status: str = "empty", *, error_kind: str = "", text: str = "") -> dict[str, Any]:
    return {"status": status, "text": text, "source": "managed_transcript", "provider": provider, "error_kind": error_kind, "chars": len(text)}


def fetch_managed_transcript(video_id: str, *, diagnostics: dict | None = None) -> dict:
    provider = (os.getenv("YOUTUBE_TRANSCRIPT_PROVIDER") or "none").strip().lower()
    if provider not in _ALLOWED:
        provider = "none"
    key = (os.getenv("YOUTUBE_TRANSCRIPT_API_KEY") or "").strip()
    base_url = (os.getenv("YOUTUBE_TRANSCRIPT_API_BASE_URL") or "").strip()
    min_chars = max(1, int((os.getenv("MANAGED_TRANSCRIPT_MIN_CHARS") or "300").strip()))
    max_videos = max(0, int((os.getenv("MANAGED_TRANSCRIPT_MAX_VIDEOS_PER_RUN") or "25").strip()))
    langs = _parse_langs()

    if diagnostics is not None:
        diagnostics["youtube_transcript_provider"] = provider
        diagnostics["managed_transcript_configured"] = provider in {"transcriptapi", "supadata", "generic"} and bool(key)
        diagnostics["managed_transcript_api_key_present"] = bool(key)
        diagnostics["managed_transcript_base_url_present"] = bool(base_url)

    if provider == "none":
        return _base_result(provider, "disabled")

    if diagnostics is not None:
        diagnostics["managed_transcript_budget_total"] = max_videos
        diagnostics["managed_transcript_budget_remaining"] = max(0, max_videos - int(diagnostics.get("managed_transcript_attempted_total", 0)))
        # A provider-wide quota or credential failure also affects the other
        # videos in this run. Other configured sources remain available.
        if diagnostics.get("managed_transcript_rate_limited_total") or diagnostics.get("managed_transcript_auth_error_total"):
            return _base_result(provider, "cooldown", error_kind="provider_paused")

    attempts = _load_attempts().get("attempts", {})
    previous = attempts.get(f"{provider}:{video_id}") if isinstance(attempts, dict) else None
    ignore_retry_state = (os.getenv("MANAGED_TRANSCRIPT_IGNORE_RETRY_STATE") or "0").strip() == "1"
    if not ignore_retry_state and isinstance(previous, dict) and not _can_retry(previous, provider, diagnostics):
        return _base_result(provider, "cooldown", error_kind=str(previous.get("status") or ""))

    if int((diagnostics or {}).get("managed_transcript_attempted_total", 0)) >= max_videos:
        _inc(diagnostics, "managed_transcript_skipped_budget_total")
        return _base_result(provider, "budget_exhausted")

    _inc(diagnostics, "managed_transcript_attempted_total")
    if diagnostics is not None:
        diagnostics["managed_transcript_budget_remaining"] = max(0, max_videos - int(diagnostics.get("managed_transcript_attempted_total", 0)))

    if not key:
        _inc(diagnostics, "managed_transcript_misconfigured_total")
        _record_attempt(video_id, provider, "misconfigured", "auth_error")
        return _base_result(provider, "misconfigured", error_kind="missing_api_key")

    try:
        if provider == "transcriptapi":
            url = (base_url or "https://transcriptapi.com/api/v2").rstrip("/") + "/youtube/transcript"
            resp = requests.get(url, headers={"Authorization": f"Bearer {key}"}, params={"video_url": video_id, "format": "json"}, timeout=20)
        elif provider == "supadata":
            root = (base_url or "https://api.supadata.ai/v1").rstrip("/")
            params = {"videoId": video_id, "text": "true", "lang": langs[0]}
            headers = {"x-api-key": key}
            resp = requests.get(root + "/youtube/transcript", headers=headers, params=params, timeout=20)
            if resp.status_code == 404:
                resp = requests.get(root + "/transcript", headers=headers, params=params, timeout=20)
        else:
            if not base_url:
                _inc(diagnostics, "managed_transcript_misconfigured_total")
                return _base_result(provider, "misconfigured", error_kind="missing_base_url")
            resp = requests.post(base_url, headers={"Authorization": f"Bearer {key}"}, json={"video_id": video_id, "languages": langs, "text": True}, timeout=20)

        if resp.status_code in {401, 403}:
            _inc(diagnostics, "managed_transcript_auth_error_total")
            _inc(diagnostics, "managed_transcript_error_total")
            _record_attempt(video_id, provider, "error", "auth_error")
            return _base_result(provider, "error", error_kind="auth_error")
        retry_after = getattr(resp, "headers", {}).get("Retry-After", "")
        if resp.status_code == 429:
            _inc(diagnostics, "managed_transcript_rate_limited_total")
            _inc(diagnostics, "managed_transcript_error_total")
            _record_attempt(video_id, provider, "error", "rate_limited", retry_after)
            return _base_result(provider, "error", error_kind="rate_limited")
        if resp.status_code >= 400:
            _inc(diagnostics, "managed_transcript_error_total")
            kind = f"http_{resp.status_code}"
            due = _record_attempt(video_id, provider, "error", kind, retry_after)
            return {**_base_result(provider, "error", error_kind=kind), "retry_after_utc": due}

        body = resp.json() if resp.content else {}
        if isinstance(body, dict) and any(body.get(k) and body[k] != video_id for k in ("video_id", "videoId")):
            _inc(diagnostics, "managed_transcript_error_total")
            _record_attempt(video_id, provider, "error", "video_mismatch")
            return _base_result(provider, "error", error_kind="video_mismatch")
        text = _extract_text(body)
        if len(text) >= min_chars:
            _inc(diagnostics, "managed_transcript_success_total")
            hist = diagnostics.setdefault("managed_transcript_chars_values", []) if diagnostics is not None else []
            if diagnostics is not None and isinstance(hist, list):
                hist.append(len(text))
                diagnostics["managed_transcript_chars_min"] = min(hist)
                diagnostics["managed_transcript_chars_median"] = int(median(hist))
                diagnostics["managed_transcript_chars_max"] = max(hist)
            _record_attempt(video_id, provider, "success", "")
            return _base_result(provider, "success", text=text)
        _inc(diagnostics, "managed_transcript_empty_total")
        _record_attempt(video_id, provider, "empty", "")
        return _base_result(provider, "empty")
    except (requests.RequestException, ValueError, TimeoutError, ConnectionError):
        _inc(diagnostics, "managed_transcript_error_total")
        due = _record_attempt(video_id, provider, "error", "request_failed")
        return {**_base_result(provider, "error", error_kind="request_failed"), "retry_after_utc": due}
