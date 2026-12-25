"""Synthetic articles only. Exercise the real pending store in pytest's sandbox."""
from datetime import datetime, timezone

import pytest

from newsagent2 import collectors_pubmed as collector
from newsagent2.clinical_audit import refresh_sample
from newsagent2.clinical_reader import reader_summary_issues, supported_quantities
from newsagent2.paper_delivery import Decision, is_source_notice, paper_metadata
from newsagent2.pubmed_facts import build_pubmed_facts
from newsagent2.pubmed_ingestion import IngestionSession, fingerprint
from newsagent2.pubmed_presentation import reader_bottom_line, reader_deep_dive
from newsagent2.run_context import execution_context

NOW = datetime(2026, 10, 14, tzinfo=timezone.utc)
QUOTE = "No significant reduction in mortality was observed at 28 days."
LEAD = "The randomized trial compared treatment with routine care in adults with shock. "
SUMMARY = LEAD + "The authors reported no significant reduction in mortality at 28 days."


def article(pmid="101", **extra):
    abstract = ("Design: Randomized trial. Population: Adults with shock. Methods: Follow-up lasted 90 days. "
                "Interventions: Treatment versus routine care. Primary outcome: Mortality. Results: " + QUOTE)
    return dict({"id": pmid, "title": "Treatment versus routine care in shock",
                 "text": abstract, "abstract": abstract, "doi": f"10.1234/trial.{pmid}"}, **extra)


def selected(raw):
    facts = build_pubmed_facts(raw)
    return {**raw, "source": "pubmed", "pmid": raw["id"], "paper_delivery": paper_metadata(raw),
            "pubmed_facts": facts.to_dict(), "facts_version": facts.version,
            "clinical_summary": {"version": 1, "text": SUMMARY, "language": "en",
                                 "result_quote": QUOTE, "facts_version": facts.version}}


@pytest.fixture
def session(monkeypatch):
    monkeypatch.setenv("EMAIL_MODE", "real")
    monkeypatch.setenv("REPORT_KEY", "cybermed")
    monkeypatch.setenv("REPORT_MODE", "daily")
    with execution_context():
        ingestion = IngestionSession(NOW)
        ingestion.reserve_audit()
        yield ingestion


def test_audit_has_one_bounded_batch_and_covers_top_and_deep(monkeypatch, session):
    overview = [selected(article(str(i))) for i in range(10, 35)]
    overview[2]["top_pick"] = True
    seen = []

    def fetch(ids):
        seen.append(ids)
        return [article(pmid) for pmid in reversed(ids)]

    monkeypatch.setattr(collector, "fetch_pubmed_records", fetch)
    audit = refresh_sample(overview, [overview[-1]], session)
    assert len(seen) == 1 and len(set(seen[0])) == 3 and {"12", "34"} <= set(seen[0])
    assert not refresh_sample(overview, [], session).sampled and len(seen) == 1
    audit.validate(overview * 2, language="en")
    assert audit.counts["summaries_retained"] == audit.counts["abstracts"] == 3
    assert all(type(count) is int for count in audit.counts.values())
    assert reader_bottom_line(overview[-1]) == SUMMARY


@pytest.mark.parametrize("changes", [
    {"abstract": "Results: A revised result."}, {"doi": "10.5678/other"},
    {"publication_types": ["Retracted Publication"]},
    {"comments_corrections": [{"ref_type": "ExpressionOfConcernIn", "pmid": "900"}]},
])
def test_changed_record_requeued_with_new_source_without_releasing_other_holds(monkeypatch, session, changes):
    monkeypatch.setattr(collector, "discover_pubmed_ids", lambda *a, **k: (
        ["101", "102"], {"esearch_count_total": 2, "pages": 1}))
    monkeypatch.setattr(collector, "fetch_pubmed_records", lambda ids: [article(p) for p in ids])
    pending, _ = session.collect("Topic", "Topic", 2)
    session.quarantine("102", pending[1], Decision("review", "partial_delivery"))
    candidate = selected(pending[0])
    overview, details = [candidate], [candidate.copy()]
    new = article(**changes)
    monkeypatch.setattr(collector, "fetch_pubmed_records", lambda ids: [new])
    audit = refresh_sample(overview, details, session)
    assert audit.withheld == {"101"} and not overview and not details
    assert "101" not in session.offered
    retry = IngestionSession(NOW)
    retry.reserve_audit()
    pending, _ = retry.collect("Topic", "Topic", 2)
    assert [r["id"] for r in pending] == ["101"] and all(pending[0][k] == v for k, v in changes.items())
    assert pending[0]["query_provenance"] == [fingerprint("Topic")]
    assert len(retry.data["queries"][fingerprint("Topic")]["review"]) == 1
    if "doi" in changes or "abstract" in changes:
        assert refresh_sample([selected(pending[0])], [], retry).withheld == set()
    else:
        assert is_source_notice(pending[0])


def test_transient_failure_falls_back_to_first_source_without_logging(monkeypatch, session, capsys):
    def unavailable(ids):
        raise collector.PubMedError("timeout")
    monkeypatch.setattr(collector, "fetch_pubmed_records", unavailable)
    row = selected(article())
    audit = refresh_sample([row], [], session)
    audit.validate([row], language="en")
    assert audit.counts["unavailable"] == audit.counts["source_fallbacks"] == 1
    assert not audit.fresh and not audit.withheld and "clinical_summary" not in row
    assert "mortality" in reader_bottom_line(row)
    assert not capsys.readouterr().out


@pytest.mark.parametrize("trusted", [True, False])
def test_fresh_abstract_and_only_verified_pmc_reconcile_all_views(monkeypatch, session, trusted):
    monkeypatch.setattr(collector, "fetch_pubmed_records", lambda ids: [article()])
    row = selected(article())
    deep = {**row, "full_text_excerpt": "Results: Treatment reduced mortality.",
            "fulltext_source": "pmc" if trusted else "unpaywall", "_deep_dive_pmc_downloaded": trusted}
    audit = refresh_sample([row], [deep], session)
    blocks = {"101": "stale", "pubmed:101": "stale"}
    audit.validate([row, deep], language="en", details=(blocks,))
    assert row["pubmed_facts"] == deep["pubmed_facts"]
    assert blocks["101"] == blocks["pubmed:101"] and "stale" not in blocks["101"]
    assert audit.counts["pmc_excerpts"] == int(trusted)
    if trusted:
        assert "clinical_summary" not in row and not row["pubmed_facts"]["primary_results"]
    else:
        assert reader_bottom_line(row) == SUMMARY
    assert "Treatment reduced mortality" not in reader_bottom_line(deep)


def test_wrong_stored_identity_cannot_supply_reader_text_or_details():
    row = selected(article())
    row["id"] = "999"
    assert "mortality" not in reader_bottom_line(row)
    assert "mortality" not in reader_deep_dive(row, "Mortality was lower.")


@pytest.mark.parametrize("text,issue", [
    (SUMMARY.replace("28 days", "90 days"), "unbound_finding_quantity"),
    (SUMMARY.replace("mortality", "delirium"), "reader_outcome_mismatch"),
    (SUMMARY + " Both approaches were equivalent.", "reader_null_overclaim"),
    (SUMMARY + " Treatment should replace routine care.", "reader_unsupported_advice"),
])
def test_methods_numbers_secondary_outcomes_and_excessive_claims_are_rejected(text, issue):
    row = selected(article())
    assert issue in reader_summary_issues(row, build_pubmed_facts(row), text, QUOTE)
    assert not supported_quantities("28 weeks", "28 days")


def test_mismatched_refresh_never_publishes_or_replaces_the_pending_record(monkeypatch, session):
    monkeypatch.setattr(collector, "fetch_pubmed_records", lambda ids: [article("999")])
    monkeypatch.setattr(session, "refresh_pending", lambda *_: pytest.fail("unrelated replacement"))
    overview = [selected(article())]
    audit = refresh_sample(overview, [], session)
    assert not overview and audit.withheld == {"101"} and not audit.fresh


def test_audit_drops_changed_unit_even_when_fact_quote_was_casefolded(monkeypatch, session):
    raw = article(abstract=article()["abstract"].replace("28 days", "28 mg"))
    row = selected(raw)
    row["clinical_summary"].update(text=SUMMARY.replace("28 days", "28 mg"),
                                   result_quote=QUOTE.replace("28 days", "28 MG"))
    monkeypatch.setattr(collector, "fetch_pubmed_records", lambda ids: [raw])
    audit = refresh_sample([row], [], session)
    audit.validate([row], language="en")
    assert "clinical_summary" not in row


@pytest.mark.parametrize("result,expected", [
    ("There was no evidence of improved survival.", "negative_or_null"),
    ("Survival was lower with treatment.", "harm"),
    ("Mortality was higher with treatment.", "harm"),
    ("Lower mortality and increased harm were reported.", "mixed_or_unclear"),
])
def test_negation_and_worsening_are_not_mistaken_for_benefit(result, expected):
    row = article(abstract="Results: " + result)
    assert build_pubmed_facts(row).direction == expected


def test_daily_audit_precedes_generation_and_excludes_stale_results_from_digests(monkeypatch, tmp_path):
    import json
    from conftest import accepted_sender_stub
    from newsagent2.pubmed_ingestion import load
    from newsagent2.run_context import path_for
    from test_pubmed_ingestion import configure_main, mock_source

    channels = [{"name": "Topic", "query": "Topic", "source": "pubmed"}]
    main = configure_main(monkeypatch, tmp_path, channels, mode="real")
    _, fetched = mock_source(monkeypatch, ["1", "2"])
    fetch = collector.fetch_pubmed_records

    def refetch(ids):
        second_read = bool(fetched)
        result = fetch(ids)
        if second_read:
            next(r for r in result if r["id"] == "1")["publication_types"] = ["Retracted Publication"]
        return result

    monkeypatch.setattr(collector, "fetch_pubmed_records", refetch)
    monkeypatch.setenv("SEND_EMAIL", "1")
    monkeypatch.setenv("REPORT_LANGUAGE", "en")
    monkeypatch.setenv("DELIVERY_RECIPIENT_HMAC_KEY", "x" * 32)
    monkeypatch.setenv("RECIPIENTS_JSON_CYBERMED", '["test@example.test"]')
    monkeypatch.setattr(main, "send_markdown", accepted_sender_stub)
    main.main()
    counts = json.loads((tmp_path / "out/cybermed_daily_diagnostics.json").read_text())["clinical_evidence_audit"]
    assert counts["sampled"] == 2 and counts["withheld"] == counts["source_fallbacks"] == 1
    digest = json.loads(path_for("CYBERMED_DAILY_DIGEST_STATE_PATH").read_text())["digests"][0]
    assert [r["pmid"] for r in digest["items"]["pubmed"]] == ["2"]
    report = next((tmp_path / "out").glob("cybermed_daily_summary*.md")).read_text()
    assert "Intensive care trial 1" not in report and "Intensive care trial 2" in report
    queue = load()["queries"][fingerprint("Topic")]["active"]
    assert queue["done"] == ["2"] and is_source_notice(queue["records"]["1"])
