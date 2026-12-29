from __future__ import annotations

import json
from .paper_delivery import apply_publication_status, is_source_notice, normalize_doi
from .clinical_editorial import is_study_plan, favorite_eligible, finalize_favorite
from .clinical_priority import balanced_order, priority_key
from .foamed_sources import balanced_foamed, commentary_identity
from .store_io import read_store, atomic_store, generated_store, digest_store, StoreError
from collections import Counter
import copy
import os
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

from .cybermed_quality import (
    assert_no_generation_error_text,
    sanitize_cybermed_payload,
)


CYBERMED_WEEKLY_SCHEMA_VERSION = 1


class CybermedDigestStoreError(RuntimeError):
    """Raised when an existing aggregate store cannot be trusted."""


def load_cybermed_daily_digest_store(path: str) -> dict:
    data = read_store(path, {"schema_version": 1, "digests": []}, kind="cybermed_daily", validate=digest_store)
    data.setdefault("schema_version", 1)
    # Keep legacy metadata and all records; sanitation is a non-writing view.
    safe, _ = sanitize_cybermed_payload(data)
    return safe


def latest_cybermed_daily_digest_generated_at(store: dict) -> str:
    """Return the newest valid Cybermed Daily generation timestamp.

    The digest store is report-specific and is therefore the safe migration
    fallback for Daily lookback calculation.  The legacy global marker can be
    overwritten by another newsletter that ran in the same workflow.
    """

    latest: tuple[datetime, str] | None = None
    for digest in store.get("digests", []):
        if not isinstance(digest, dict):
            continue
        if str(digest.get("report_key") or "cybermed").strip().lower() != "cybermed":
            continue
        if str(digest.get("cadence") or "daily").strip().lower() != "daily":
            continue
        raw = str(digest.get("generated_at_utc") or "").strip()
        if not raw:
            continue
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=ZoneInfo("UTC"))
            normalized = parsed.astimezone(ZoneInfo("UTC"))
        except Exception:
            continue
        if latest is None or normalized > latest[0]:
            latest = (normalized, raw)
    return latest[1] if latest else ""


def cybermed_weekly_reporting_period(today: date, timezone: str = "Europe/Stockholm") -> tuple[date, date]:
    tz = ZoneInfo(timezone)
    now = datetime.combine(today, datetime.min.time(), tz)
    week_start = (now - timedelta(days=now.weekday())).date()
    week_end = now.date()

    override_start = (os.getenv("CYBERMED_WEEKLY_PERIOD_START") or "").strip()
    override_end = (os.getenv("CYBERMED_WEEKLY_PERIOD_END") or "").strip()
    if override_start or override_end:
        try:
            if override_start:
                week_start = datetime.strptime(override_start, "%Y-%m-%d").date()
            if override_end:
                week_end = datetime.strptime(override_end, "%Y-%m-%d").date()
        except Exception:
            pass

    return week_start, week_end


def select_cybermed_daily_digests_for_week(store: dict, today: date, timezone: str = "Europe/Stockholm") -> list[dict]:
    week_start, week_end = cybermed_weekly_reporting_period(today, timezone)
    coverage = os.getenv("CYBERMED_WEEKLY_COVERAGE_END")
    if coverage:
        coverage_end = date.fromisoformat(coverage)
        if not week_start <= coverage_end <= week_end:
            raise ValueError("weekly_coverage_outside_logical_period")
        week_end = coverage_end

    selected = []
    for d in store.get("digests", []):
        run_date = str(d.get("run_date") or "").strip()
        try:
            dd = datetime.strptime(run_date, "%Y-%m-%d").date()
        except Exception:
            continue
        if week_start <= dd <= week_end:
            selected.append(d)
    return sorted(selected, key=lambda x: str(x.get("run_date") or ""))


def select_cybermed_daily_digests_for_month(
    store: dict,
    month_key: str,
) -> list[dict]:
    selected: list[dict] = []
    for d in store.get("digests", []):
        run_date = str(d.get("run_date") or "").strip()
        if len(run_date) < 7:
            continue
        if run_date[:7] == month_key:
            selected.append(d)
    return sorted(selected, key=lambda x: str(x.get("run_date") or ""))


def load_cybermed_weekly_digest_store(path: str) -> dict:
    """Load the persisted Weekly store without mutating a corrupt file.

    Missing stores are a normal migration state. Existing malformed stores are
    fatal because treating them as empty could silently replace recoverable
    history during the next scheduled run.
    """

    default = {"schema_version": CYBERMED_WEEKLY_SCHEMA_VERSION, "digests": []}
    store_path = Path(path)
    try:
        data = read_store(store_path, default, kind="cybermed_weekly", validate=digest_store)
    except StoreError as exc:
        raise CybermedDigestStoreError(str(exc)) from None

    valid: list[dict] = []
    for digest in data["digests"]:
        if not isinstance(digest, dict):
            raise CybermedDigestStoreError(
                f"Cybermed Weekly store contains a non-object digest: {store_path}"
            )
        digest_id = str(digest.get("digest_id") or "").strip()
        period_start = str(digest.get("period_start") or "").strip()
        period_end = str(digest.get("period_end") or "").strip()
        if not digest_id or not _valid_date(period_start) or not _valid_date(period_end):
            raise CybermedDigestStoreError(
                f"Cybermed Weekly store contains an invalid digest record: {store_path}"
            )
        safe_digest, _ = sanitize_cybermed_payload(digest)
        valid.append(safe_digest)
    result = dict(data)
    result.setdefault("schema_version", CYBERMED_WEEKLY_SCHEMA_VERSION)
    result["digests"] = valid
    return result


def save_cybermed_weekly_digest_store(path: str, store: dict) -> None:
    target = Path(path)
    if target.exists():
        load_cybermed_weekly_digest_store(path)  # Never overwrite damaged history.
    payload = copy.deepcopy(store)
    payload.setdefault("schema_version", CYBERMED_WEEKLY_SCHEMA_VERSION)
    payload, _ = sanitize_cybermed_payload(payload)
    assert_no_generation_error_text(payload, boundary="weekly_digest_store")
    if not digest_store(payload):
        raise CybermedDigestStoreError("cybermed_weekly:invalid_output")
    for row in payload["digests"]:
        if not row.get("digest_id") or not _valid_date(str(row.get("period_start") or "")) or not _valid_date(str(row.get("period_end") or "")):
            raise CybermedDigestStoreError("cybermed_weekly:invalid_output")
    generated_store(path, payload, kind="cybermed_weekly", validate=digest_store)



def select_cybermed_weekly_digests_for_month(store: dict, month_key: str) -> list[dict]:
    """Select Weekly snapshots whose source dates overlap the requested month."""

    try:
        month_start = datetime.strptime(f"{month_key}-01", "%Y-%m-%d").date()
    except Exception:
        return []
    next_month = (month_start.replace(day=28) + timedelta(days=4)).replace(day=1)
    month_end = next_month - timedelta(days=1)

    selected: list[dict] = []
    for digest in store.get("digests", []):
        source_dates = [
            value
            for value in (digest.get("source_run_dates") or [])
            if _valid_date(str(value or ""))
        ]
        if source_dates:
            if any(month_start <= datetime.strptime(value, "%Y-%m-%d").date() <= month_end for value in source_dates):
                selected.append(digest)
            continue
        try:
            start = datetime.strptime(str(digest.get("period_start") or ""), "%Y-%m-%d").date()
            end = datetime.strptime(str(digest.get("period_end") or ""), "%Y-%m-%d").date()
        except Exception:
            continue
        if start <= month_end and end >= month_start:
            selected.append(digest)
    return sorted(selected, key=lambda row: str(row.get("period_start") or ""))


def prepare_cybermed_monthly_source_digests(store: dict, month_key: str) -> tuple[list[dict], dict]:
    """Return a calendar-month-safe view of persisted Weekly digests.

    Interior legacy weeks are safe as a unit.  Boundary weeks are copied and
    trimmed using explicit Daily provenance; publication dates are never used.
    """
    try:
        month_start = datetime.strptime(f"{month_key}-01", "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError("month_key must use YYYY-MM") from exc
    next_month = (month_start.replace(day=28) + timedelta(days=4)).replace(day=1)
    month_end = next_month - timedelta(days=1)
    first_monday = month_start - timedelta(days=month_start.weekday())
    if first_monday + timedelta(days=4) < month_start:
        first_monday += timedelta(days=7)
    expected = []
    cursor = first_monday
    while cursor <= month_end:
        expected.append((cursor, cursor + timedelta(days=4)))
        cursor += timedelta(days=7)
    from .edition_plan import required_daily_dates
    expected_keys: list[str] = []
    by_period = {
        (str(row.get("period_start") or ""), str(row.get("period_end") or "")): row
        for row in store.get("digests", []) if isinstance(row, dict)
    }
    found: list[str] = []
    missing: list[str] = []
    boundary: list[str] = []
    unsafe: list[dict] = []
    selected: list[dict] = []
    for start, end in expected:
        label = f"{start}..{end}"
        row = by_period.get((str(start), str(end)))
        crosses = start < month_start or end > month_end
        # A nominal Friday can be a holiday in the next month, e.g. 1 Jan
        # 2027. Do not require or reference a week that closed in December.
        # Keep explicitly documented editions sent on older calendars.
        if crosses and not required_daily_dates(max(start, month_start).isoformat(), min(end, month_end).isoformat()):
            if not any(str(day).startswith(month_key + "-") for day in (row or {}).get("source_run_dates", [])):
                continue
        expected_keys.append(label)
        if row is None:
            missing.append(label)
            continue
        found.append(label)
        if not crosses:
            selected.append(copy.deepcopy(row))
            continue
        boundary.append(label)
        cloned = copy.deepcopy(row)
        kept: list[dict] = []
        for kind in ("pubmed", "foamed"):
            output = []
            for item in ((cloned.get("items") or {}).get(kind) or []):
                dates = [str(value) for value in (item.get("source_daily_run_dates") or []) if _valid_date(str(value))]
                if not dates:
                    unsafe.append({"weekly_period": label, "item": dedupe_key(item)})
                elif any(value[:7] == month_key for value in dates):
                    item["source_daily_run_dates"] = [value for value in dates if value[:7] == month_key]
                    output.append(item)
                    kept.append(item)
            cloned.setdefault("items", {})[kind] = output

        def retained(record):
            keys = set(_match_keys(record))
            return any(_compatible_ids(row, record) and keys.intersection(_match_keys(row)) for row in kept)

        cloned["deep_dives"] = [d for d in (cloned.get("deep_dives") or []) if retained(d)]
        kept_ids = {str(i.get(k) or "").strip().lower() for i in kept for k in ("item_id", "id", "pmid", "url") if str(i.get(k) or "").strip()}
        cloned["top_picks"] = [p for p in (cloned.get("top_picks") or []) if (str(p).strip().lower() in kept_ids if not isinstance(p, dict) else retained(p))]
        selected.append(cloned)
    diagnostics = {
        "target_month": month_key,
        "expected_weekly_periods": expected_keys,
        "found_weekly_periods": found,
        "missing_weekly_periods": missing,
        "boundary_weekly_periods": boundary,
        "unsafe_boundary_items": unsafe,
        "coverage_complete": not missing and not unsafe,
    }
    return selected, diagnostics


def make_cybermed_weekly_digest(
    *,
    period_start: str,
    period_end: str,
    generated_at_utc: str,
    source_digests: List[Dict[str, Any]],
    pubmed_items: List[Dict[str, Any]],
    foamed_items: List[Dict[str, Any]],
    deep_dives: List[Dict[str, Any]],
    top_picks: List[Any],
    diagnostic_summary: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    if not _valid_date(period_start) or not _valid_date(period_end):
        raise ValueError("Cybermed Weekly period must use YYYY-MM-DD")
    if period_end < period_start:
        raise ValueError("Cybermed Weekly period_end precedes period_start")
    return {
        "digest_id": f"cybermed_weekly_{period_start}_{period_end}",
        "report_key": "cybermed",
        "cadence": "weekly",
        "period_start": period_start,
        "period_end": period_end,
        "generated_at_utc": generated_at_utc,
        "source_daily_digest_ids": [
            str(row.get("digest_id") or "").strip()
            for row in source_digests
            if str(row.get("digest_id") or "").strip()
        ],
        "source_run_dates": sorted({
            str(row.get("run_date") or "").strip()
            for row in source_digests
            if _valid_date(str(row.get("run_date") or "").strip())
        }),
        "items": {
            "pubmed": [_json_safe_record(row) for row in pubmed_items if isinstance(row, dict)],
            "foamed": [_json_safe_record(row) for row in foamed_items if isinstance(row, dict)],
        },
        "deep_dives": [_json_safe_record(row) for row in deep_dives if isinstance(row, dict)],
        "top_picks": [_json_safe(value) for value in top_picks],
        "diagnostic_summary": _json_safe_record(diagnostic_summary or {}),
    }


def upsert_cybermed_weekly_digest(
    store: dict,
    digest: Dict[str, Any],
    *,
    overwrite: bool = False,
) -> tuple[dict, str]:
    digest_id = str(digest.get("digest_id") or "").strip()
    if not digest_id:
        raise ValueError("Cybermed Weekly digest_id is required")
    rows = list(store.get("digests") or [])
    existing_index = next(
        (index for index, row in enumerate(rows) if str((row or {}).get("digest_id") or "") == digest_id),
        -1,
    )
    if existing_index >= 0 and not overwrite:
        return {
            "schema_version": CYBERMED_WEEKLY_SCHEMA_VERSION,
            "digests": rows,
        }, "digest_already_exists"
    if existing_index >= 0:
        rows[existing_index] = digest
        status = "replaced"
    else:
        rows.append(digest)
        status = "inserted"
    rows.sort(key=lambda row: (str(row.get("period_start") or ""), str(row.get("digest_id") or "")))
    return {
        "schema_version": CYBERMED_WEEKLY_SCHEMA_VERSION,
        "digests": rows,
    }, status


def summarize_cybermed_weekly_digest_inputs(digests: list[dict]) -> dict:
    pubmed = []
    foamed = []
    deep_dives = []
    top_picks = []
    for d in digests:
        items = d.get("items") or {}
        pubmed.extend(items.get("pubmed") or [])
        foamed.extend(items.get("foamed") or [])
        deep_dives.extend(d.get("deep_dives") or [])
        top_picks.extend(d.get("top_picks") or [])
    return {
        "daily_digests_found_total": len(digests),
        "daily_digests_with_items_total": len([d for d in digests if (d.get("items") or {}).get("pubmed") or (d.get("items") or {}).get("foamed")]),
        "pubmed_items_loaded_total": len(pubmed),
        "foamed_items_loaded_total": len(foamed),
        "deep_dives_loaded_total": len(deep_dives),
        "top_picks_loaded_total": len(top_picks),
    }


def normalized_title(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\s]", "", (text or "").lower())).strip()


def _commentary(item):
    return _source_type(item) in {"foamed", "commentary"} or item.get("source_role") == "commentary"


def _paper_ids(item):
    """Canonical publication identifiers, never the references in a commentary."""
    if _commentary(item):
        return "", ""
    meta = item.get("paper_delivery") or {}
    url = str(item.get("url") or "").strip().split("?", 1)[0].split("#", 1)[0]
    pmid = str(item.get("pmid") or meta.get("pmid") or "").strip()
    if not pmid:
        match = re.fullmatch(r"https?://(?:www\.)?(?:pubmed\.ncbi\.nlm\.nih\.gov|"
                             r"ncbi\.nlm\.nih\.gov/pubmed)/([1-9]\d*)/?", url, re.I)
        if match:
            pmid = match[1]
    doi = normalize_doi(item.get("doi") or meta.get("doi")) or normalize_doi(url)
    return pmid, doi


def dedupe_key(item: Dict[str, Any]) -> Tuple[str, str]:
    if key := commentary_identity(item):
        return key
    pmid, doi = _paper_ids(item)
    if pmid or doi:
        return ("pmid", pmid) if pmid else ("doi", doi)
    for field in ("url", "item_id", "id"):
        value = str(item.get(field) or "").strip().lower().rstrip("/")
        if value:
            return ("item_id" if field == "id" else field), value
    return "title", normalized_title(str(item.get("title") or ""))


_EVIDENCE_ORDER = {"a": 5, "b": 4, "c": 3, "d": 2, "e": 1}
_CONF_ORDER = {"high": 3, "moderate": 2, "low": 1}
_FOAMED_QUALITY_ORDER = {"core": 3, "important": 2, "optional": 1}


def _as_int(v: Any) -> int:
    try:
        return int(v)
    except Exception:
        return 0


def _score_pubmed(it: Dict[str, Any]) -> tuple:
    return (
        1 if bool(it.get("top_pick")) else 0,
        1 if bool(it.get("deep_dive_candidate")) else 0,
        _EVIDENCE_ORDER.get(str(it.get("evidence_strength_label") or "").strip().lower(), 0),
        _as_int(it.get("practice_change_potential_1_5")),
        _as_int(it.get("clinical_relevance_1_5")),
        _CONF_ORDER.get(str(it.get("text_confidence_label") or "").strip().lower(), 0),
        str(it.get("published_at") or ""),
    )


def _weekly_pubmed_merit(it: Dict[str, Any]) -> tuple:
    """PubMed merit independent of the lower-cadence top-pick decision."""

    return _score_pubmed({**it, "top_pick": False})


def _score_foamed(it: Dict[str, Any]) -> tuple:
    return (
        1 if bool(it.get("top_pick")) else 0,
        _FOAMED_QUALITY_ORDER.get(str(it.get("source_quality_label") or "").strip().lower(), 0),
        _as_int(it.get("clinical_usefulness_1_5")),
        _as_int(it.get("practice_relevance_1_5")),
        _CONF_ORDER.get(str(it.get("text_confidence_label") or "").strip().lower(), 0),
        str(it.get("published_at") or ""),
    )


def _winner_score(it: Dict[str, Any]) -> tuple:
    source = str(it.get("source_type") or it.get("source") or "").strip().lower()
    if source == "pubmed":
        return _score_pubmed(it) + (1 if str(it.get("bottom_line") or "").strip() else 0,)
    if source == "foamed":
        return _score_foamed(it) + (1 if str(it.get("bottom_line") or "").strip() else 0,)
    return (0, 0, 0, 0, 0, 0, 0)


def dedupe_weekly_digest_items(items: List[Dict[str, Any]], *, winner_score=None) -> tuple[List[Dict[str, Any]], int, Dict[str, int]]:
    """Join DOI-only copies to an unambiguous PMID before applying publication alerts.

    Never join different PMIDs through a shared DOI. This includes parallel
    publications, notices and old records that share a publisher landing page.
    """
    score = winner_score or _winner_score
    by_doi: dict[str, set[str]] = {}
    prepared = []
    for item in items:
        pmid, doi = _paper_ids(item)
        if pmid and doi and not is_source_notice(item):
            by_doi.setdefault(doi, set()).add(pmid)
        prepared.append((item, pmid, doi))
    rows = []
    for item, pmid, doi in prepared:
        if not pmid and not is_source_notice(item) and len(by_doi.get(doi, ())) == 1:
            pmid = next(iter(by_doi[doi]))
        rows.append({**item, "pmid": pmid} if pmid and not item.get("pmid") else item)
    winners = {}
    suppressed = 0
    reasons: Dict[str, int] = {}
    for index, it in enumerate(apply_publication_status(rows)):
        identity = dedupe_key(it)
        if not identity[1]:
            identity = ("anonymous", index)
        scope = "commentary" if _commentary(it) else "paper"
        if is_source_notice(it):
            paper = it.get("paper_delivery") or {}
            scope = ("notice", it.get("paper_update"), paper.get("kind"),
                     tuple(sorted(it.get("publication_types") or [])),
                     json.dumps(paper.get("relations") or it.get("comments_corrections") or [], sort_keys=True))
        key = (scope, identity)
        prev = winners.get(key)
        if prev is None:
            winners[key] = dict(it)
            continue
        provenance = sorted({str(v) for row in (prev, it) for v in (row.get("source_daily_run_dates") or []) if _valid_date(str(v))})
        if score(it) > score(prev):
            winners[key] = dict(it)
            reasons["replaced_with_stronger_item"] = reasons.get("replaced_with_stronger_item", 0) + 1
        else:
            reasons["kept_existing_stronger_item"] = reasons.get("kept_existing_stronger_item", 0) + 1
        suppressed += 1
        if provenance:
            winners[key]["source_daily_run_dates"] = provenance
    return list(winners.values()), suppressed, reasons


CYBERMED_STORED_DEEP_DIVE_STRUCTURED_FIELDS = (
    "study_type",
    "population_setting",
    "intervention_or_exposure",
    "comparator",
    "primary_endpoint",
    "key_results",
    "primary_result_direction",
    "primary_result_significance",
    "key_secondary_results",
    "clinical_interpretation",
    "limitations",
)
CYBERMED_STORED_DEEP_DIVE_MARKDOWN_FIELDS = ("deep_dive_markdown", "stored_deep_dive_markdown")


def _cybermed_is_substantive_deep_dive_markdown(text: str) -> bool:
    compact = str(text or "").strip()
    if not compact:
        return False
    body = re.sub(r"(?im)^\s*(?:[-*]\s*)?(?:\*\*)?BOTTOM LINE(?:\*\*)?:.*$", "", compact).strip()
    if not body:
        return False
    substantive_headings = (
        "study type",
        "population/setting",
        "population",
        "intervention/exposure",
        "primary endpoint",
        "primary endpoints",
        "key results",
        "limitations",
    )
    body_lower = body.lower()
    if any(heading in body_lower for heading in substantive_headings):
        return True
    return len(body.split()) >= 20


def _cybermed_stored_deep_dive_structured_field_count(record: Dict[str, Any]) -> int:
    count = 0
    for field in CYBERMED_STORED_DEEP_DIVE_STRUCTURED_FIELDS:
        value = (record or {}).get(field)
        if isinstance(value, list):
            has_value = any(str(v).strip() for v in value)
        elif isinstance(value, dict):
            has_value = any(str(v).strip() for v in value.values())
        else:
            has_value = bool(str(value or "").strip())
        if has_value:
            count += 1
    return count


def _cybermed_stored_deep_dive_has_structured_content(record: Dict[str, Any]) -> bool:
    for field in CYBERMED_STORED_DEEP_DIVE_MARKDOWN_FIELDS:
        if _cybermed_is_substantive_deep_dive_markdown(str((record or {}).get(field) or "")):
            return True
    return _cybermed_stored_deep_dive_structured_field_count(record or {}) >= 2


def _cybermed_build_deep_dive_lookup(records: List[Dict[str, Any]]) -> Tuple[Dict[Tuple[str, str], Dict[str, Any]], Counter[str]]:
    lookup: Dict[Tuple[str, str], Dict[str, Any]] = {}
    key_counts: Counter[str] = Counter()
    for record in records:
        if not isinstance(record, dict):
            continue
        for key in _match_keys(record):
            if key not in lookup:
                key_counts[key[0]] += 1
            if key not in lookup or deep_dive_quality(record) > deep_dive_quality(lookup[key]):
                lookup[key] = record
    return lookup, key_counts


def _cybermed_lookup_stored_deep_dive(item: Dict[str, Any], lookup: Dict[Tuple[str, str], Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], str]:
    best = None, ""
    for key in _match_keys(item):
        record = lookup.get(key)
        if record is not None and _compatible_ids(item, record) and deep_dive_quality(record) > deep_dive_quality(best[0]):
            best = record, key[0]
            if deep_dive_quality(record) == 2:
                break
    return best


def deep_dive_quality(record: dict | None) -> int:
    """Prefer a usable saved detail, then a thin record, then a candidate flag alone."""
    if record is None:
        return 0
    return 2 if _cybermed_stored_deep_dive_has_structured_content(record) else 1


def aggregate_cybermed_digest_inputs(
    digests: List[Dict[str, Any]],
    *,
    pubmed_cap: int,
    foamed_cap: int,
    deep_dive_cap: int,
    top_pick_cap: int = 5,
) -> Dict[str, Any]:
    """Apply the production Weekly selection policy to persisted digest inputs.

    This function is deliberately pure: aggregate runs must not collect content
    or manufacture summaries.  In particular, ``top_pick`` on an input is a
    Daily decision and is not copied to the Weekly result.
    """

    pubmed: list[dict] = []
    foamed: list[dict] = []
    deep_dives: list[dict] = []
    for digest in digests:
        run_date = str(digest.get("run_date") or "")
        items = digest.get("items") or {}
        for target, rows in ((pubmed, items.get("pubmed") or []), (foamed, items.get("foamed") or [])):
            for row in rows:
                if not isinstance(row, dict):
                    continue
                annotated = dict(row)
                annotated.setdefault("stored_top_pick", {"cadence": "daily", "selected": bool(row.get("top_pick")), "source_run_date": run_date})
                if _valid_date(run_date):
                    annotated["source_daily_run_dates"] = sorted(set(annotated.get("source_daily_run_dates") or []) | {run_date})
                target.append(annotated)
        deep_dives.extend(row for row in (digest.get("deep_dives") or []) if isinstance(row, dict))

    deduped, suppressed, reasons = dedupe_weekly_digest_items(pubmed + foamed)
    notices = [row for row in deduped if is_source_notice(row)]
    ranked_pubmed = balanced_order(sorted(
        [row for row in deduped if _source_type(row) == "pubmed"
         and not is_source_notice(row) and not is_study_plan(row)],
        key=lambda row: (priority_key(row), _score_pubmed(row), dedupe_key(row)),
        reverse=True,
    ))[: max(0, int(pubmed_cap))]
    ranked_foamed = sorted(
        [row for row in deduped if _source_type(row) == "foamed"],
        key=lambda row: (_score_foamed(row), dedupe_key(row)),
        reverse=True,
    )
    ranked_foamed = balanced_foamed(ranked_foamed, int(foamed_cap))
    ranked_pubmed.extend(notices)
    selected = ranked_pubmed + ranked_foamed
    selected_keys = {key for row in selected for key in _match_keys(row)}

    deep_lookup, _ = _cybermed_build_deep_dive_lookup(deep_dives)
    matched = {dedupe_key(row): _cybermed_lookup_stored_deep_dive(row, deep_lookup)[0]
               for row in ranked_pubmed}
    ranked_deep_candidates = [row for _, row in sorted(
        [
            (index, row)
            for index, row in enumerate(deduped)
            if _source_type(row) == "pubmed" and row in ranked_pubmed and not is_source_notice(row)
            if bool(row.get("deep_dive_candidate"))
            or matched[dedupe_key(row)] is not None
        ],
        # This is the production display ordering.  Python's stable sort and
        # reverse=True intentionally make later Daily records win date ties.
        key=lambda pair: (
            deep_dive_quality(matched[dedupe_key(pair[1])]),
            priority_key(pair[1]),
            str(pair[1].get("published_at") or ""),
            _weekly_pubmed_merit(pair[1]),
            pair[0],
        ),
        reverse=True,
    )[: max(0, int(deep_dive_cap))]]
    selected_deep: list[dict] = []
    for item in ranked_deep_candidates:
        record = matched[dedupe_key(item)]
        if record is not None:
            selected_deep.append(record)

    selected_deep_keys = {dedupe_key(row) for row in ranked_deep_candidates}
    top_picks = [
        row for row in ranked_pubmed
        if not is_source_notice(row)
        and (favorite_eligible(row)[0] or "clinical_context" not in row)
        and (dedupe_key(row) in selected_deep_keys or matched[dedupe_key(row)] is None)
    ][: max(0, int(top_pick_cap))]
    top_pick_keys = {dedupe_key(row) for row in top_picks}
    ranked_pubmed = [
        {**row, "top_pick": dedupe_key(row) in top_pick_keys and not is_source_notice(row)}
        for row in ranked_pubmed
    ]
    ranked_foamed = [{**row, "top_pick": False} for row in ranked_foamed]
    for row in ranked_pubmed + ranked_foamed:
        finalize_favorite(row, cadence='weekly', legacy_period=True)

    return {
        "pubmed": ranked_pubmed,
        "foamed": ranked_foamed,
        "deep_dives": selected_deep,
        "top_picks": [
            str(row.get("item_id") or row.get("id") or row.get("pmid") or row.get("url") or "").strip()
            for row in top_picks
        ],
        "duplicates_suppressed_total": suppressed,
        "duplicates_suppressed_reason_counts": reasons,
        "selected_keys": selected_keys,
        "deep_dive_items": ranked_deep_candidates,
    }


def build_weekly_backfill_candidates(
    daily_digests: List[Dict[str, Any]],
    *,
    generated_at_utc: str,
    pubmed_cap: int = 20,
    foamed_cap: int = 15,
    deep_dive_cap: int = 5,
) -> List[Dict[str, Any]]:
    """Build Monday-Friday Weekly snapshots from persisted Daily digests."""

    from .history_coverage import POLICY, weekly_coverage
    grouped: dict[date, list[dict]] = {}
    for digest in daily_digests:
        run_date = str((digest or {}).get("run_date") or "").strip()
        if not _valid_date(run_date):
            continue
        day = datetime.strptime(run_date, "%Y-%m-%d").date()
        if day.weekday() > 4:
            continue
        week_start = day - timedelta(days=day.weekday())
        grouped.setdefault(week_start, []).append(digest)

    candidates: list[dict] = []
    for week_start, rows in sorted(grouped.items()):
        rows.sort(key=lambda row: str(row.get("run_date") or ""))
        period_end = week_start + timedelta(days=4)
        source_dates = {str(row.get("run_date") or "").strip() for row in rows}
        policies = {row.get('calendar_policy') for row in rows}
        policy = next(iter(policies)) if len(policies) == 1 else None
        closing = period_end
        if policy == POLICY:
            from .edition_plan import weekly_dates
            closing = weekly_dates(week_start)[2]
        if closing.isoformat() not in source_dates:
            # Never persist a partial current week: it would share the same
            # deterministic ID as Friday's completed Weekly snapshot.
            continue
        aggregate = aggregate_cybermed_digest_inputs(
            rows,
            pubmed_cap=pubmed_cap,
            foamed_cap=foamed_cap,
            deep_dive_cap=deep_dive_cap,
        )
        unique_urls = {
            str(row.get("url") or "").strip()
            for row in aggregate["pubmed"] + aggregate["foamed"]
            if str(row.get("url") or "").strip()
        }
        candidates.append(
            make_cybermed_weekly_digest(
                period_start=week_start.isoformat(),
                period_end=period_end.isoformat(),
                generated_at_utc=generated_at_utc,
                source_digests=rows,
                pubmed_items=aggregate["pubmed"],
                foamed_items=aggregate["foamed"],
                deep_dives=aggregate["deep_dives"],
                top_picks=aggregate["top_picks"],
                diagnostic_summary={
                    "backfilled_from_daily": True,
                    "source_daily_digests_total": len(rows),
                    "pubmed_selected_total": len(aggregate["pubmed"]),
                    "foamed_selected_total": len(aggregate["foamed"]),
                    "unique_article_urls_total": len(unique_urls),
                    "deep_dives_selected_total": len(aggregate["deep_dives"]),
                    "top_picks_selected_total": len(aggregate["top_picks"]),
                    "duplicates_suppressed_total": aggregate["duplicates_suppressed_total"],
                    "duplicates_suppressed_reason_counts": aggregate["duplicates_suppressed_reason_counts"],
                },
            )
        )
        candidate = candidates[-1]
        if policy:
            candidate['calendar_policy'] = policy
        candidate['coverage_end'] = closing.isoformat()
        candidate['history_coverage'] = weekly_coverage(candidate, rows)
        candidate['coverage_status'] = candidate['history_coverage']['status']
    return candidates


def _source_type(item: Dict[str, Any]) -> str:
    return str(item.get("source_type") or item.get("source") or "").strip().lower()


def _compatible_ids(left: dict, right: dict) -> bool:
    if _commentary(left) != _commentary(right):
        return False
    left_pmid, left_doi = _paper_ids(left)
    right_pmid, right_doi = _paper_ids(right)
    if left_pmid and right_pmid:
        return left_pmid == right_pmid
    return not (left_doi and right_doi and left_doi != right_doi)


def _match_keys(item: Dict[str, Any]) -> list[tuple[str, str]]:
    if key := commentary_identity(item):
        return [key]
    keys: list[tuple[str, str]] = []
    pmid, doi = _paper_ids(item)
    for field, raw in (("item_id", item.get("item_id") or item.get("id")), ("id", item.get("id")),
                       ("pmid", pmid), ("doi", doi), ("url", item.get("url"))):
        value = str(raw or "").strip().lower()
        if value:
            keys.append((field, value))
    title = normalized_title(str(item.get("title") or ""))
    if title and not keys:
        keys.append(("title", title))
    return keys


def _valid_date(value: str) -> bool:
    try:
        return datetime.strptime(str(value or ""), "%Y-%m-%d").strftime("%Y-%m-%d") == value
    except Exception:
        return False


def _json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=ZoneInfo("UTC"))
        return value.astimezone(ZoneInfo("UTC")).replace(microsecond=0).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return _json_safe_record(value)
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _json_safe_record(record: Dict[str, Any]) -> Dict[str, Any]:
    json_safe = {
        str(key): _json_safe(value)
        for key, value in record.items()
        if not str(key).startswith("_")
    }
    cleaned, _ = sanitize_cybermed_payload(json_safe)
    return cleaned
