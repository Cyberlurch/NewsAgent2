"""Simulate multi-edition recovery without network, model or delivery calls."""
from datetime import timedelta
import json
import os
from pathlib import Path

import pytest

from newsagent2 import collectors_pubmed as c, pubmed_ingestion as ingestion
from newsagent2.store_io import StoreError
from test_pubmed_ingestion import REFERENCE, http, mock_source, production, response, xml


def seed(session, term, lag_days):
    day = session.today - timedelta(days=lag_days)
    row = {"name": term, "term": term, "initial_start": (day - timedelta(days=1)).isoformat(),
           "next_date": day.isoformat(), "recent_done": {}, "active": None}
    session.data["queries"][ingestion.fingerprint(term)] = row
    return row


def test_order_rewards_lag_and_stalls_preserving_other_slots_and_rotation(monkeypatch):
    queries = [{"source": "pubmed", "query": term} for term in ("A", "B", "C", "D")]
    other = {"source": "rss"}
    channels = [queries[0], other, *queries[1:]]
    with production(monkeypatch):
        run = ingestion.IngestionSession(REFERENCE)
        for q, lag in zip(queries, (1, 3, 10, 2)):
            row = seed(run, q["query"], lag)
        row["recovery"] = {"observed_on": run.today.isoformat(), "stalled_runs": 3, "lag_days": 2}
        assert run.order(channels) == [queries[0], other, queries[2], queries[3], queries[1]]
        for query in queries[1:]:
            ordered = ingestion.IngestionSession(REFERENCE).order(channels)
            assert ordered[0] == query and ordered[1] == other


def test_spare_requests_extend_closed_ranges_without_skipping_days(monkeypatch):
    windows, _ = mock_source(monkeypatch, [])
    with production(monkeypatch):
        run = ingestion.IngestionSession(REFERENCE)
        row = seed(run, "ICU", 23)
        _, meta = run.collect("ICU", "ICU", 25)
        assert meta["catch_up"] and meta["lag_days"] == 4 and meta["stalled_runs"] == 0
        assert run.reader_note() == "" and row["active"] is None
        assert len(windows) == 5
        assert windows[0][1] == run.today - timedelta(days=24)
        for previous, current in zip(windows, windows[1:]):
            assert previous[2] + timedelta(days=1) == current[1]
        assert row["next_date"] == (windows[-1][2] + timedelta(days=1)).isoformat()


def test_extra_windows_yield_to_other_queries_with_tight_request_budget(monkeypatch):
    monkeypatch.setenv("PUBMED_MIN_INTERVAL_S", "0")
    calls = http(monkeypatch, [
        response(data={"esearchresult": {"count": "0", "idlist": []}}),
        response(data={"esearchresult": {"count": "1", "idlist": ["2"]}}),
        response(text=xml(["2"])),
    ])
    with production(monkeypatch):
        run = ingestion.IngestionSession(REFERENCE, budget=c.RetrievalBudget(max_requests=3))
        seed(run, "A", 18)
        run.order([{"query": term, "source": "pubmed"} for term in ("A", "B")])
        _, meta = run.collect("A", "A", 25)
        assert meta["category"] == "fair_share" and meta["lag_days"] == 15
        records, _ = run.collect("B", "B", 25)
        assert records[0]["id"] == "2" and len(calls) == run.budget.requests == 3
        assert run.reader_note() == ""


def test_held_work_counts_once_per_edition_and_approval_updates_diagnostics(monkeypatch):
    windows, fetched = mock_source(monkeypatch, ["1"])
    with production(monkeypatch):
        for elapsed, stalls in ((0, 1), (0, 1), (1, 2), (2, 3)):
            run = ingestion.IngestionSession(REFERENCE + timedelta(days=elapsed))
            if not windows:
                seed(run, "A", 3)
            _, meta = run.collect("A", "A", 25)
            assert meta["stalled_runs"] == stalls
            assert meta["catch_up"] == (elapsed == 2)
            assert run.reader_note() == ""
        assert len(windows) == 1 and fetched == ["1"]
        assert run.data["queries"][ingestion.fingerprint("A")]["active"]["done"] == []
        run.terminal.add("1")
        run.acknowledge_generation()
        row = ingestion.load()["queries"][ingestion.fingerprint("A")]
        assert row["recovery"]["stalled_runs"] == 0 and row["recovery"]["lag_days"] == 2
        diagnostics = json.loads((Path(os.environ["REPORT_DIR"]) / "cybermed_daily_ingestion_diagnostics.json").read_text())
        meta = diagnostics["queries"]["A"]
        assert meta["lag_days"] == 2 and meta["stalled_runs"] == 0
        assert meta["retrieved_through"] == meta["processed_through"] == (REFERENCE.date() - timedelta(days=1)).isoformat()
        assert diagnostics["progress_is_delivery"] is False


def test_bad_fetch_reduces_and_rotates_next_batch_without_discarding_ids(monkeypatch):
    windows, _ = mock_source(monkeypatch, ["1", "2", "3", "4"])
    batches = []

    def damaged(batch):
        batches.append(batch)
        if "1" in batch:
            raise c.PubMedError("missing_fetch_ids")
        return c._parse_pubmed_xml(xml(batch), len(batch))

    monkeypatch.setattr(c, "fetch_pubmed_records", damaged)
    with production(monkeypatch):
        run = ingestion.IngestionSession(REFERENCE)
        assert run.collect("A", "A", 4)[1]["status"] == "failed"
        assert batches == [["1", "2", "3", "4"]]
        resumed = ingestion.IngestionSession(REFERENCE)
        records, _ = resumed.collect("A", "A", 4)
        assert batches[-1] == ["3", "4"]
        assert {r["id"] for r in records} == {"3", "4"}
        resumed.terminal.update(("3", "4"))
        resumed.acknowledge_generation()
        row = ingestion.load()["queries"][ingestion.fingerprint("A")]
        assert row["active"]["ids"] == ["1", "2", "3", "4"] and row["active"]["done"] == ["3", "4"]
        assert row["next_date"] == row["initial_start"] and len(windows) == 1
        mock_source(monkeypatch, [])
        repaired = ingestion.IngestionSession(REFERENCE)
        records, _ = repaired.collect("A", "A", 4)
        assert [r["id"] for r in records] == ["1", "2"]
        repaired.terminal.update(("1", "2"))
        repaired.acknowledge_generation()
        assert ingestion.load()["queries"][ingestion.fingerprint("A")]["active"] is None


def test_rate_limit_does_not_trigger_extra_calls_or_split(monkeypatch):
    mock_source(monkeypatch, ["1", "2"])
    calls = []

    def limited(batch):
        calls.append(batch)
        raise c.PubMedError("rate_limited")

    monkeypatch.setattr(c, "fetch_pubmed_records", limited)
    with production(monkeypatch):
        run = ingestion.IngestionSession(REFERENCE)
        run.collect("A", "A", 2)
        assert calls == [["1", "2"]]
        active = ingestion.load()["queries"][ingestion.fingerprint("A")]["active"]
        assert "retry_size" not in active and "retry_start" not in active


def test_refreshed_original_survives_accidental_ack_and_reappears_with_provenance(monkeypatch):
    mock_source(monkeypatch, ["1"])
    with production(monkeypatch):
        run = ingestion.IngestionSession(REFERENCE)
        for term in ("A", "B"):
            records, _ = run.collect(term, term, 25)
        record = dict(records[0], text="Corrected source")
        before = run.path.read_bytes()
        with pytest.raises(StoreError, match="invalid_refreshed_record"):
            run.refresh_pending("1", dict(record, id="2"))
        assert run.path.read_bytes() == before
        assert run.refresh_pending("1", record) == 2
        run.terminal.add("1")
        run.acknowledge_generation()
        resumed = ingestion.IngestionSession(REFERENCE)
        for term in ("A", "B"):
            rows, _ = resumed.collect(term, term, 25)
            assert rows[0]["text"] == "Corrected source"
            assert rows[0]["query_provenance"] == [ingestion.fingerprint(term)]
            assert rows[0]["ingestion_window"] == records[0]["ingestion_window"]


def test_audit_shares_existing_limits_and_cannot_be_reused(monkeypatch):
    with production(monkeypatch):
        run = ingestion.IngestionSession(REFERENCE)
        before = run.budget.deadline
        run.reserve_audit()
        run.reserve_audit()
        audit = run.release_audit()
        assert audit.seconds == 10 and run.budget.deadline == before - 10
        assert audit.max_requests == 1 and audit.max_records == 3
        assert run.budget.max_requests + audit.max_requests == 60
        assert run.budget.max_records + audit.max_records == 650
        assert run.budget.seconds + audit.seconds == 120
        assert run.release_audit() is None
        tiny = ingestion.IngestionSession(REFERENCE, budget=c.RetrievalBudget(max_requests=2))
        tiny.reserve_audit()
        assert tiny.release_audit() is None and tiny.budget.max_requests == 2


@pytest.mark.parametrize("key,bad", [("observed_on", "?"), ("lag_days", -1), ("stalled_runs", 32)])
def test_corrupt_recovery_data_rejected(monkeypatch, key, bad):
    mock_source(monkeypatch, ["1"])
    with production(monkeypatch):
        run = ingestion.IngestionSession(REFERENCE)
        run.collect("A", "A", 4)
        row = run.data["queries"][ingestion.fingerprint("A")]
        row["recovery"][key] = bad
        assert not ingestion.valid(run.data)
