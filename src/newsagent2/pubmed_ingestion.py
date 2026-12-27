"""Bounded Cybermed ingestion; this store contains no delivery claims."""
from __future__ import annotations

import copy
import hashlib
import json
import os
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from . import collectors_pubmed as collector
from .run_context import current, path_for, email_mode
from .store_io import StoreError, atomic_store, read_store

KIND = "cybermed_pubmed_ingestion"
EMPTY = {"schema_version": 1, "queries": {}, "rotation": 0}
RECOVERY = "cybermed_pubmed_ingestion.json"
# One overlap day and up to three outstanding closed days in one ESearch.
MAX_WINDOW_DAYS = 4
FETCH_DATA_ERRORS = {"invalid_xml", "invalid_xml_structure", "conflicting_article_ids", "missing_fetch_ids"}


def fingerprint(term):
    return hashlib.sha256(("crdt-v1\n" + term.strip()).encode()).hexdigest()


def _day(value):
    return isinstance(value, str) and date.fromisoformat(value).isoformat() == value


def valid(value):
    try:
        if (not isinstance(value, dict) or value.get("schema_version") != 1
                or not isinstance(value.get("queries"), dict)
                or type(value.get("rotation")) is not int or value["rotation"] < 0
                or not isinstance(value.get("recovered", []), list)
                or any(not isinstance(i, str) or len(i) != 64 or any(c not in "0123456789abcdef" for c in i)
                       for i in value.get("recovered", []))):
            return False
        for key, row in value["queries"].items():
            if (not isinstance(row, dict) or key != fingerprint(row["term"])
                    or not isinstance(row["name"], str) or not row["term"].strip()
                    or not _day(row["initial_start"]) or not _day(row["next_date"])
                    or row["next_date"] < row["initial_start"]
                    or not isinstance(row["recent_done"], dict)):
                return False
            for day, ids in row["recent_done"].items():
                if not _day(day) or not _ids(ids):
                    return False
            if "recovery" in row:
                recovery = row["recovery"]
                if (not isinstance(recovery, dict) or not _day(recovery["observed_on"])
                        or type(recovery["stalled_runs"]) is not int or not 0 <= recovery["stalled_runs"] <= 31
                        or type(recovery["lag_days"]) is not int
                        or recovery["lag_days"] != _lag(row, date.fromisoformat(recovery["observed_on"]))):
                    return False
            active = row["active"]
            if active is not None:
                if (not isinstance(active, dict) or not _day(active["day"])
                        or not row["initial_start"] <= active["day"] <= row["next_date"]
                        or not _ids(active["ids"]) or not _ids(active["done"])
                        or not _ids(active.get("parked", []))
                        or not set(active.get("parked", [])) <= set(active["ids"])
                        or set(active.get("parked", [])) & set(active["done"])
                        or not set(active["done"]) <= set(active["ids"])
                        or type(active["search_count"]) is not int or not 0 <= active["search_count"] <= 10000
                        or type(active.get("retry_start", 0)) is not int or not 0 <= active.get("retry_start", 0) < 10000
                        or type(active.get("retry_size", 1)) is not int or not 1 <= active.get("retry_size", 1) <= 10000
                        or type(active["closed_day_snapshot"]) is not bool
                        or not isinstance(active["snapshot_reference"], str)
                        or not isinstance(active["records"], dict)
                        or not set(active["records"]) <= set(active["ids"]) - set(active["done"]) - set(active.get("parked", []))):
                    return False
                observed = datetime.fromisoformat(active["snapshot_reference"])
                if observed.tzinfo is None or observed.astimezone(timezone.utc).date() < date.fromisoformat(active["day"]):
                    return False
                last = active.get("window_end", active["day"])
                if (not _day(last) or not 0 <= (date.fromisoformat(last) - date.fromisoformat(active["day"])).days < MAX_WINDOW_DAYS
                        or (last != active["day"] and not active["closed_day_snapshot"])):
                    return False
                if active["closed_day_snapshot"] and observed.astimezone(timezone.utc).date() <= date.fromisoformat(last):
                    return False
                for pmid, record in active["records"].items():
                    if (not isinstance(record, dict) or record.get("id") != pmid
                            or not isinstance(record.get("text"), str)
                            or not isinstance(record.get("title"), str)):
                        return False
                    if record.get("published_at") is not None:
                        datetime.fromisoformat(record["published_at"])
            if not isinstance(row.get("review", {}), dict):
                return False
            for review_key, review in row.get("review", {}).items():
                if (not isinstance(review, dict) or not _day(review["day"])
                        or review.get("status") != "review_required" or not isinstance(review.get("record"), dict)
                        or not str(review["record"].get("id") or "").isdigit()
                        or not isinstance(review.get("category"), str) or not re.fullmatch(r"[a-z0-9_]+", review["category"])
                        or not isinstance(review.get("edition_ids"), list)
                        or any(not isinstance(i, str) or not re.fullmatch(r"(?:cybermed|cyberlurch):daily:\d{4}-\d{2}-\d{2}:\d{4}-\d{2}-\d{2}:production", i) for i in review["edition_ids"])
                        or not isinstance(review["record"].get("text"), str) or not isinstance(review["record"].get("title"), str)
                        or review_key != str(review["record"]["id"]) + ":" + review["source_version"]):
                    return False
                from .paper_delivery import paper_metadata, metadata_valid
                metadata = paper_metadata(review["record"])
                if not metadata_valid(metadata) or metadata["source_version"] != review["source_version"]:
                    return False
                if review["record"].get("published_at") is not None:
                    datetime.fromisoformat(review["record"]["published_at"])
            for day, receipts in row.get("processing_receipts", {}).items():
                if not _day(day) or not isinstance(receipts, list):
                    return False
                handled = set(row["recent_done"].get(day, []))
                if active and active.get("window_end", active["day"]) == day:
                    handled.update(active["done"])
                for receipt in receipts:
                    if (not isinstance(receipt, dict) or not _ids(receipt["generated"])
                            or not _ids(receipt["screened_out"])
                            or not _ids(receipt.get("deduplicated", []))
                            or not (set(receipt["generated"]) | set(receipt["screened_out"]) | set(receipt.get("deduplicated", []))) <= handled
                            or receipt.get("delivery_claim") is not False
                            or not isinstance(receipt.get("edition_id"), (str, type(None)))):
                        return False
                    version = receipt.get("content_version")
                    if version is not None and (not isinstance(version, str) or len(version) != 64
                            or any(c not in "0123456789abcdef" for c in version)):
                        return False
        json.dumps(value, allow_nan=False)
        return True
    except (KeyError, TypeError, ValueError, AttributeError):
        return False


def _ids(ids):
    return (isinstance(ids, list) and len(ids) <= 10000 and len(ids) == len(set(ids))
            and all(isinstance(i, str) and i.isdigit() for i in ids))


def _lag(row, today):
    """Unclosed UTC dates. Review holds are tracked separately."""
    return max(0, (today - date.fromisoformat(row["next_date"])).days)


def load():
    return read_store(path_for("CYBERMED_PUBMED_INGESTION_PATH"), EMPTY, kind=KIND, validate=valid)


def _hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.exists() else None


def _seal(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def restore(directory: Path):
    """Strict preimage restoration only, never an SMTP authorization."""
    artifact = directory / RECOVERY
    if not artifact.exists():
        return
    if os.getenv("REPORT_KEY") != "cybermed" or email_mode() != "real" or (current() and not current().production):
        raise StoreError(KIND, "recovery_mutation_policy")
    envelope = read_store(artifact, {}, kind=KIND)
    data = envelope.get("data")
    if (envelope.get("kind") != KIND or envelope.get("mode") != "real"
            or not valid(data) or envelope.get("sha256") != _seal(data)):
        raise StoreError(KIND, "invalid_recovery")
    target = path_for("CYBERMED_PUBMED_INGESTION_PATH")
    existing = load()
    recovery_id = hashlib.sha256((str(envelope.get("base_sha256")) + envelope["sha256"]).encode()).hexdigest()
    if recovery_id in existing.get("recovered", []):
        return
    if existing != data and _hash(target) != envelope.get("base_sha256"):
        raise StoreError(KIND, "recovery_preimage_conflict")
    data["recovered"] = list(dict.fromkeys(data.get("recovered", []) + [recovery_id]))
    atomic_store(target, data, kind=KIND, validate=valid)


def _limit(name, default, low, high):
    try:
        value = int(os.getenv(name) or default)
    except ValueError:
        raise collector.PubMedError("invalid_budget_configuration") from None
    if not low <= value <= high:
        raise collector.PubMedError("invalid_budget_configuration")
    return value


class IngestionSession:
    def __init__(self, reference, *, budget=None):
        if not isinstance(reference, datetime) or reference.tzinfo is None:
            raise collector.PubMedError("invalid_reference_time")
        self.reference = reference.astimezone(timezone.utc)
        self.today = self.reference.date()
        self.path = path_for("CYBERMED_PUBMED_INGESTION_PATH")
        self.data = load()
        self.base_hash = _hash(self.path)
        self.budget = budget or collector.RetrievalBudget(
            seconds=_limit("CYBERMED_PUBMED_RETRIEVAL_SECONDS", 120, 1, 120),
            max_requests=_limit("CYBERMED_PUBMED_REQUESTS_MAX", 60, 1, 60),
            max_records=_limit("CYBERMED_PUBMED_RECORDS_MAX", 650, 1, 650))
        self.page_size = _limit("CYBERMED_PUBMED_PAGE_SIZE", 500, 1, 10000)
        self.initial_days = _limit("CYBERMED_PUBMED_INITIAL_DAYS", 3, 1, 7)
        self.metadata = {}
        self.failed = False
        self.consumed = set()
        self.terminal = set()
        self.deduplicated = set()
        self.paper_decisions = {}
        self.paper_ledger = None
        self.offered = set()
        self.used_queries = set()
        self._remaining_queries = set()
        self._baseline = {}
        self._audit_reserved = False
        self._audit_used = False

    def reserve_audit(self):
        """Split the configured active retrieval time and counters before collection."""
        budget = self.budget
        if (self._audit_reserved or self.used_queries or budget.seconds <= 10
                or budget.max_requests < 3 or budget.max_records < 4):
            return
        budget.seconds -= 10
        budget.deadline -= 10
        budget.max_requests -= 1
        budget.max_records -= 3
        self._audit_reserved = True

    def release_audit(self):
        """Start the one-shot audit clock after unrelated source collection."""
        if self._audit_reserved and not self._audit_used:
            self._audit_used = True
            return collector.RetrievalBudget(seconds=10, max_requests=1, max_records=3)
        return None

    def order(self, channels):
        """Guarantee one rotating first slot, then prioritize lag and repeated stalls."""
        slots = [i for i, ch in enumerate(channels) if ch.get("source") == "pubmed"]
        if not slots:
            return channels
        ordered = list(channels)
        queries = [channels[i] for i in slots]
        shift = self.data["rotation"] % len(queries)
        rotated = queries[shift:] + queries[:shift]
        self._remaining_queries = {fingerprint(ch["query"]) for ch in queries if ch.get("query")}

        def priority(ch):
            row = self.data["queries"].get(fingerprint(ch.get("query") or ""))
            if not row:
                return self.initial_days
            return _lag(row, self.today) + min(7, row.get("recovery", {}).get("stalled_runs", 0))

        # A rotating first slot remains guaranteed. Reserve the next two turns
        # for cross-journal searches, within the same global retrieval budget.
        sentinel_names = {"PubMed: Clinical guidance across journals",
                          "PubMed: Major trials and evidence reviews"}
        def ordering(ch):
            return (ch.get("name") in sentinel_names, priority(ch))
        for i, ch in zip(slots, rotated[:1] + sorted(rotated[1:], key=ordering, reverse=True)):
            ordered[i] = ch
        self.data["rotation"] += 1
        self.save()
        return ordered

    def _observe(self, key, row):
        # Compare successive edition days. Repeat runs and intermediate saves
        # must not inflate a stall or credit a provisional ESearch as progress.
        prior, starting_lag = self._baseline[key]
        lag = _lag(row, self.today)
        stalls = prior.get("stalled_runs", 0)
        if not lag or lag < prior.get("lag_days", starting_lag):
            stalls = 0
        elif prior.get("observed_on") != self.today.isoformat():
            stalls = min(31, stalls + 1)
        row["recovery"] = {"observed_on": self.today.isoformat(), "lag_days": lag, "stalled_runs": stalls}

    def save(self):
        if not valid(self.data):
            raise StoreError(KIND, "invalid_output")
        ctx = current()
        if ctx is None:
            raise StoreError(KIND, "execution_context_required")
        production = bool(ctx and ctx.production and self.path.resolve() in ctx.production_paths)
        # Separate, validated ingestion store. No processed/health/delivery state.
        if production:
            envelope = {"kind": KIND, "mode": "real", "base_sha256": self.base_hash,
                        "data": self.data, "sha256": _seal(self.data)}
            artifact = Path(os.getenv("REPORT_DIR") or "reports") / "recovery" / RECOVERY
            atomic_store(artifact, envelope, kind=KIND)
        atomic_store(self.path, self.data, kind=KIND, validate=valid)

    def collect(self, name, term, limit):
        key = fingerprint(term)
        self.used_queries.add(key)
        self._remaining_queries.discard(key)
        start = self.today - timedelta(days=self.initial_days)
        row = self.data["queries"].setdefault(key, {
            "name": name, "term": term.strip(), "initial_start": start.isoformat(),
            "next_date": start.isoformat(), "recent_done": {}, "active": None})
        baseline = self._baseline.setdefault(key, (row.get("recovery", {}), _lag(row, self.today)))
        catch_up = baseline[1] >= 7 or baseline[0].get("stalled_runs", 0) >= 2
        meta = {"query_version": key, "date_basis": "crdt", "status": "incomplete",
                "category": "open_window", "retmax": limit, "esearch_count_total": 0,
                "idlist_count": 0, "fetched_xml_count": 0, "parsed_article_count": 0,
                "pages": 0, "possibly_truncated": True, "requests": 0, "fetched_this_run": 0}
        requests_before = self.budget.requests
        # The overlap used to consume an entire ESearch before any new work.
        # Batch it with closed days, retaining a single atomic ID snapshot.
        day = max(date.fromisoformat(row["initial_start"]), date.fromisoformat(row["next_date"]) - timedelta(days=1))
        records = []
        try:
            with collector.retrieval_budget(self.budget):
                for step in range(5 if catch_up else 3):
                    active = row["active"]
                    if active:
                        day = date.fromisoformat(active["day"])
                    if day > self.today:
                        break
                    # Keep room for another search and fetch per remaining query
                    # before spending spare requests on consecutive empty windows.
                    if (step and self._remaining_queries and self.budget.max_requests - self.budget.requests
                            < 2 * (1 + len(self._remaining_queries))):
                        meta["category"] = "fair_share"
                        break
                    if active is None or (not active["closed_day_snapshot"] and
                            (day < self.today or active["snapshot_reference"] != self.reference.isoformat())):
                        last = day
                        if active is None and day < self.today and row["next_date"] > row["initial_start"]:
                            last = min(self.today - timedelta(days=1), day + timedelta(days=MAX_WINDOW_DAYS - 1))
                        try:
                            ids, search_meta = collector.discover_pubmed_ids(term, day, last, page_size=self.page_size)
                        except collector.PubMedError as exc:
                            if exc.category != "api_result_limit" or last == day:
                                raise
                            # Fall back to the original single-day snapshot, never a partial ID list.
                            last = day
                            ids, search_meta = collector.discover_pubmed_ids(term, day, last, page_size=self.page_size)
                        meta.update(search_meta)
                        done = set(row["recent_done"].get(day.isoformat(), []))
                        if last != day:
                            # Previous grouped receipts may cover several days. Only
                            # carry forward IDs actually returned in this overlap.
                            done.intersection_update(ids)
                        if active:
                            done.update(active["done"])
                        saved = active["records"] if active else {}
                        parked = set(active.get("parked", [])) if active else set()
                        parked.update(review["record"]["id"] for review in row.get("review", {}).values()
                                      if review["record"]["id"] in ids)
                        # A refresh cannot silently drop even an unfetched ID.
                        prior_ids = active["ids"] if active else []
                        ids = list(dict.fromkeys(ids + prior_ids + sorted(done) + sorted(parked)))
                        if len(ids) > 10000:
                            raise collector.PubMedError("api_result_limit")
                        retry = {k: active[k] for k in ("retry_start", "retry_size") if active and k in active}
                        active = row["active"] = {"day": day.isoformat(), "ids": ids, **retry,
                            "done": sorted(done), "parked": sorted(parked), "records": saved,
                            "closed_day_snapshot": day < self.today,
                            "snapshot_reference": self.reference.isoformat(), "search_count": search_meta["esearch_count_total"]}
                        if last != day:
                            active["window_end"] = last.isoformat()
                        self.save()
                    end = active.get("window_end", active["day"])
                    records = [copy.deepcopy(active["records"][i]) for i in active["ids"]
                               if i in active["records"]][:limit]
                    missing = [i for i in active["ids"] if i not in active["done"] and i not in active.get("parked", []) and i not in active["records"]]
                    capacity = min(max(0, limit - len(active["records"])), self.budget.max_records - self.budget.records)
                    if missing and capacity > 0:
                        offset = active.get("retry_start", 0) % len(missing)
                        size = min(capacity, active.get("retry_size", capacity))
                        batch = (missing[offset:] + missing[:offset])[:size]
                        try:
                            fetched = collector.fetch_pubmed_records(batch)
                        except collector.PubMedError as exc:
                            if exc.category in FETCH_DATA_ERRORS:
                                # Rotate and halve only the next fetch. The durable
                                # snapshot, its order and every pending ID survive.
                                active["retry_size"] = max(1, len(batch) // 2)
                                active["retry_start"] = (offset + active["retry_size"]) % len(missing)
                            raise
                        active.pop("retry_start", None)
                        active.pop("retry_size", None)
                        self.budget.records += len(fetched)
                        meta["fetched_this_run"] += len(fetched)
                        for record in fetched:
                            encoded = copy.deepcopy(record)
                            if isinstance(encoded.get("published_at"), datetime):
                                encoded["published_at"] = encoded["published_at"].isoformat()
                            encoded["query_provenance"] = [key]
                            encoded["ingestion_window"] = (f"{day.isoformat()}/{end}" if end != active["day"] else end)
                            encoded["newly_ingested"] = True
                            encoded["older_publication"] = bool(encoded.get("published_at") and
                                datetime.fromisoformat(encoded["published_at"]).date() < start)
                            active["records"][record["id"]] = encoded
                        self.save()
                    records = [copy.deepcopy(active["records"][i]) for i in active["ids"]
                               if i in active["records"]][:limit]
                    meta.update(window_start=day.isoformat(), window_end=end,
                        esearch_count_total=active["search_count"], idlist_count=len(active["ids"]),
                        fetched_xml_count=len(active["records"]) + len(active["done"]),
                        parsed_article_count=len(active["records"]) + len(active["done"]))
                    if records or set(active["ids"]) != set(active["done"]) | set(active.get("parked", [])):
                        meta["category"] = "pending_processing" if records else "record_budget"
                        break
                    if day == self.today:
                        # Today's crdt range is provisional. It must be searched
                        # again after the day ends before certifying its coverage.
                        meta["category"] = "provisional_current_day"
                        break
                    self._close(row)
                    day = date.fromisoformat(end) + timedelta(days=1)
                else:
                    meta["category"] = "day_budget"
        except collector.PubMedError as exc:
            meta["category"] = exc.category
            if exc.category not in {"time_budget", "request_budget"}:
                meta["status"] = "failed"
                self.failed = True
        self._observe(key, row)
        self.save()
        meta.update(catch_up=catch_up, starting_lag_days=baseline[1], **row["recovery"])
        meta["requests"] = self.budget.requests - requests_before
        meta["open_candidates"] = len(row["active"]["ids"]) - len(row["active"]["done"]) if row["active"] else 0
        meta["retrieved_through"] = ((date.fromisoformat(row["next_date"]) - timedelta(days=1)).isoformat()
                                     if row["next_date"] > row["initial_start"] else None)
        meta["processed_through"] = self.processed_through(row)
        meta["review_required"] = len(row.get("review", {}))
        meta["reference_utc"] = self.reference.isoformat()
        meta["date_granularity"] = "day"
        meta["initial_start"] = row["initial_start"]
        if (meta["status"] != "failed" and date.fromisoformat(row["next_date"]) >= self.today
                and row["active"] and row["active"]["day"] == self.today.isoformat()
                and not records and not meta["open_candidates"] and not row.get("review")):
            meta.update(status="complete", category="closed_days_complete", possibly_truncated=False)
        self.metadata[name] = meta
        for record in records:
            if record.get("published_at"):
                record["published_at"] = datetime.fromisoformat(record["published_at"])
        self.offered.update(record["id"] for record in records)
        return records, meta

    def processed_through(self, row):
        boundary = date.fromisoformat(row["next_date"])
        if row.get("review"):
            boundary = min(boundary, min(date.fromisoformat(r["day"]) for r in row["review"].values()))
        return (boundary - timedelta(days=1)).isoformat() if boundary > date.fromisoformat(row["initial_start"]) else None

    def refresh_pending(self, pmid, record):
        """Requeue a changed original in every active query without consuming it."""
        if record.get("id") != pmid or not isinstance(record.get("text"), str) or not isinstance(record.get("title"), str):
            raise StoreError(KIND, "invalid_refreshed_record")
        changed = 0
        for key in self.used_queries:
            active = self.data["queries"][key]["active"]
            if not active or pmid not in active["records"]:
                continue
            original = active["records"][pmid]
            updated = copy.deepcopy(record)
            if isinstance(updated.get("published_at"), datetime):
                updated["published_at"] = updated["published_at"].isoformat()
            for field in ("query_provenance", "ingestion_window", "newly_ingested", "older_publication"):
                if field in original:
                    updated[field] = original[field]
            active["records"][pmid] = updated
            changed += 1
        if changed:
            self.offered.discard(pmid)
            self.save()
        return changed

    def quarantine(self, pmid, record, decision):
        from .paper_delivery import paper_metadata
        metadata = paper_metadata(record)
        if metadata is None:
            raise StoreError(KIND, "paper_identity_invalid")
        for key in self.used_queries:
            row = self.data["queries"][key]
            active = row["active"]
            if not active or pmid not in active["records"]:
                continue
            review_key = pmid + ":" + metadata["source_version"]
            row.setdefault("review", {}).setdefault(review_key, {
                "status": "review_required", "day": active["day"], "source_version": metadata["source_version"],
                "record": copy.deepcopy(active["records"][pmid]), "category": decision.category,
                "edition_ids": list(decision.edition_ids)})
            del active["records"][pmid]
            active["parked"] = sorted(set(active.get("parked", [])) | {pmid})
        self.save()

    def refresh_reviews(self, ledger):
        """Only an authoritative duplicate resolution consumes held work.

        Failed/unknown/source-change work has no automatic send release. Explicit
        delivery recovery must first establish full SMTP acceptance.
        """
        for row in self.data["queries"].values():
            for key, review in list(row.get("review", {}).items()):
                from .paper_delivery import paper_metadata
                decision = ledger.decide(paper_metadata(review["record"]))
                if decision.action != "duplicate":
                    review["category"] = decision.category
                    review["edition_ids"] = list(decision.edition_ids)
                    continue
                pmid, day = review["record"]["id"], review["day"]
                active = row["active"]
                if active and pmid in active.get("parked", []):
                    active["parked"] = [i for i in active.get("parked", []) if i != pmid]
                    active["done"] = sorted(set(active["done"]) | {pmid})
                else:
                    row["recent_done"][day] = sorted(set(row["recent_done"].get(day, [])) | {pmid})
                del row["review"][key]
        self.save()

    def _close(self, row):
        active = row["active"]
        end = active.get("window_end", active["day"])
        day = date.fromisoformat(end)
        row["recent_done"][end] = active["done"]
        frontier = max(date.fromisoformat(row["next_date"]), day + timedelta(days=1))
        row["next_date"] = frontier.isoformat()
        row["recent_done"] = {k: v for k, v in row["recent_done"].items()
                              if date.fromisoformat(k) >= frontier - timedelta(days=2)}
        row["processing_receipts"] = {k: v for k, v in row.get("processing_receipts", {}).items()
                                      if k in row["recent_done"]}
        row["active"] = None
        self._observe(fingerprint(row["term"]), row)
        self.save()

    def acknowledge_generation(self):
        """Called only after approved generation and generated-store persistence.

        This consumes generated or explicitly rejected candidates, not sent
        candidates. Editorial capacity omissions remain open across restarts.
        """
        ctx = current()
        if (ctx is None or not getattr(ctx, "delivery_approved", False) or ctx.coordinator is None
                or ctx.coordinator.result is None or not ctx.coordinator.result.generation_validated):
            raise StoreError(KIND, "generation_approval_required")
        handled = (self.consumed | self.terminal | self.deduplicated) & self.offered
        for key in self.used_queries:
            row = self.data["queries"][key]
            active = row["active"]
            if not active:
                continue
            selected = set(active["records"]) & handled
            active["done"] = sorted(set(active["done"]) | selected)
            if selected:
                coordinator = current().coordinator
                result = coordinator.result if coordinator else None
                receipt = {"generated": sorted(selected & self.consumed),
                           "screened_out": sorted(selected - self.consumed - self.deduplicated),
                           "deduplicated": sorted(selected & self.deduplicated), "delivery_claim": False,
                           "edition_id": coordinator.edition_id if coordinator else None,
                           "content_version": result.content_version if result else None}
                end = active.get("window_end", active["day"])
                if end != active["day"]:
                    receipt["window_start"] = active["day"]
                row.setdefault("processing_receipts", {}).setdefault(end, []).append(receipt)
            for pmid in selected:
                del active["records"][pmid]
            if set(active["ids"]) == set(active["done"]) | set(active.get("parked", [])) and active["closed_day_snapshot"]:
                self._close(row)
        self.save()
        diagnostics = {}
        for name, metadata in self.metadata.items():
            row = self.data["queries"][metadata["query_version"]]
            active = row["active"]
            diagnostics[name] = dict(metadata,
                open_candidates=len(active["ids"]) - len(active["done"]) if active else 0,
                processed_through=self.processed_through(row), review_required=len(row.get("review", {})),
                retrieved_through=((date.fromisoformat(row["next_date"]) - timedelta(days=1)).isoformat()
                                   if row["next_date"] > row["initial_start"] else None),
                **row["recovery"])
        atomic_store(Path(os.getenv("REPORT_DIR") or "reports") / "cybermed_daily_ingestion_diagnostics.json",
                     {"queries": diagnostics, "requests": self.budget.requests, "records_fetched": self.budget.records,
                      "progress_is_delivery": False, "paper_decisions": self.paper_decisions}, kind=KIND)

    def reader_note(self):
        # Backlog alone is internal; an actual outage must not look like no news.
        if not self.failed:
            return ""
        language = os.getenv("REPORT_LANGUAGE", "en").lower()
        if language.startswith("de"):
            return "Einige PubMed-Quellen waren vorübergehend nicht verfügbar. Diese Ausgabe enthält nur die verfügbaren Inhalte."
        if language.startswith("sv"):
            return "Vissa PubMed-källor var tillfälligt otillgängliga. Detta utskick innehåller endast tillgängligt material."
        return "Some PubMed sources were temporarily unavailable. This edition includes only the available material."
