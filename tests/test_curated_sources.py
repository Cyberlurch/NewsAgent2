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
