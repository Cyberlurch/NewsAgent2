from datetime import datetime, timezone
from newsagent2.curated_sources import annotate_sources, independent_mentions, identifiers, verified_pmc
from newsagent2.pubmed_ingestion import IngestionSession


def test_identifiers_are_exact_and_publisher_votes_are_independent():
    rows = [{"pmid": "123", "doi": "10.1001/X(1)"}, {"pmid": "1234", "doi": "10.1001/x"}]

    def read(url, deadline):
        if "criticalcarereviews" in url:
            return '<a href="https://doi.org/10.1001/x%281%29">doi</a>' * 3
        if "esicm" in url:
            return '<a href="https://pubmed.ncbi.nlm.nih.gov/123/?x">ref</a>'
        if "ssai" in url:
            return '<a href="https://pubmed.ncbi.nlm.nih.gov.invalid/1234/">123</a>'
        raise TimeoutError()

    stats = annotate_sources(rows, read)
    assert [independent_mentions(row) for row in rows] == [2, 0]
    assert stats["SSAI"]["status"] == "no_identifiers"
    assert stats["EAST"]["status"] == "unavailable"
    assert identifiers('<a href="https://link.springer.com/article/10.1234/abc">') == {"10.1234/abc"}
    assert independent_mentions({"curated_by": ["CCR", "CCR", "unknown", {}]}) == 1


def test_unverified_pmc_is_not_a_free_link():
    assert not verified_pmc({"pmcid": "PMC1234"})
    assert not verified_pmc({"verified_pmc": "PMC1234/../../fake"})
    assert verified_pmc({"verified_pmc": "PMC1234"}) == "PMC1234"


def test_priority_queries_still_leave_the_first_rotating_slot(monkeypatch):
    from test_pubmed_ingestion import production
    with production(monkeypatch):
        session = IngestionSession(datetime(2026, 12, 27, tzinfo=timezone.utc))
        queries = [{"source": "pubmed", "name": label, "query": label} for label in (
            "Other A", "Other B", "PubMed: Clinical guidance across journals",
            "PubMed: Major trials and evidence reviews")]
        assert session.order(queries) == [queries[0], queries[2], queries[3], queries[1]]
        assert session.order(queries)[0] == queries[1]
        assert session.budget.max_requests <= 60


def test_top_picks_only_verified_current_versions_with_no_article_download():
    from newsagent2.curated_sources import complete_top_links
    items = [dict(pmid=str(i), source="pubmed", top_pick=i > 1) for i in range(1, 7)]
    items[1]["verified_pmc"] = "PMC502"
    lookups = []

    def convert(ids, timeout):
        assert ids == ["3", "4", "5"]
        return {"3": "PMC503.1", "4": "PMC504", "5": "PMC505.2", "6": "PMC506.1"}

    def metadata(value, timeout, expected_pmid):
        lookups.append((value, expected_pmid))
        if expected_pmid == "3":
            raise TimeoutError()
        return [dict(href="verified")]

    assert complete_top_links(items, convert, metadata) == 1
    assert lookups == [("PMC503.1", "3"), ("PMC505.2", "5")]
    assert [verified_pmc(r) for r in items] == ["", "PMC502", "", "", "PMC505", ""]


def test_daily_curation_reaches_eligible_items_and_diagnostics(monkeypatch, tmp_path):
    import json
    from conftest import accepted_sender_stub
    from test_pubmed_ingestion import configure_main, mock_source
    from newsagent2.run_context import path_for

    main = configure_main(monkeypatch, tmp_path, [
        {"name": "Topic", "query": "Topic", "source": "pubmed"}], mode="real")
    mock_source(monkeypatch, ["11"])
    monkeypatch.setenv("CYBERMED_CURATED_SOURCES", "true")
    monkeypatch.setenv("PUBMED_DEEPDIVE_USE_PMC_OA_FULLTEXT", "true")
    monkeypatch.setenv("SEND_EMAIL", "1")
    monkeypatch.setenv("REPORT_LANGUAGE", "en")
    monkeypatch.setenv("DELIVERY_RECIPIENT_HMAC_KEY", "x" * 32)
    monkeypatch.setenv("RECIPIENTS_JSON_CYBERMED", '["test@example.test"]')
    monkeypatch.setattr(main, "send_markdown", accepted_sender_stub)
    monkeypatch.setattr(main, "annotate_sources", lambda rows: annotate_sources(
        rows, lambda url, deadline: '<a href="https://pubmed.ncbi.nlm.nih.gov/11/">article</a>'))
    main.main()
    counts = json.loads((tmp_path / "out/cybermed_daily_diagnostics.json").read_text())
    assert counts["curated_sources"]["CCR"]["hits"] == 1
    digest = json.loads(path_for("CYBERMED_DAILY_DIGEST_STATE_PATH").read_text())["digests"][0]
    assert "CCR" in digest["items"]["pubmed"][0]["curated_by"]
