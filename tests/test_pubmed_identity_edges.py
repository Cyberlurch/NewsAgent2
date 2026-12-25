"""Article-level identity checks and capacity boundaries on the overlap day."""
from datetime import datetime, timedelta, timezone

import pytest

from newsagent2 import collectors_pubmed as collector, pubmed_ingestion as ingestion
from newsagent2.run_context import execution_context


def article(*, extra_pmid="", ids="", locations=""):
    xml = f"""<PubmedArticleSet><PubmedArticle>
      <MedlineCitation><PMID>1</PMID>{extra_pmid}<Article>
        <ArticleTitle>Trial</ArticleTitle>{locations}
        <Abstract><AbstractText>Original evidence.</AbstractText></Abstract>
      </Article></MedlineCitation>
      <PubmedData><ArticleIdList><ArticleId IdType="pubmed">1</ArticleId>
        {ids}</ArticleIdList></PubmedData>
    </PubmedArticle></PubmedArticleSet>"""
    return collector._parse_pubmed_xml(xml, 1, preserve_unknown_dates=True)[0]


@pytest.mark.parametrize("extra", [
    {"extra_pmid": "<PMID>2</PMID>"},
    {"ids": '<ArticleId IdType="pubmed">2</ArticleId>'},
])
def test_second_conflicting_pmid_cannot_hide_behind_first_match(extra):
    with pytest.raises(collector.PubMedError, match="conflicting_article_ids"):
        article(**extra)


def test_conflicting_enrichment_ids_do_not_replace_the_original_evidence():
    row = article(ids="""<ArticleId IdType="pmc">PMC1</ArticleId><ArticleId IdType="pmcid">PMC2</ArticleId>
                       <ArticleId IdType="doi">10.1234/first</ArticleId><ArticleId IdType="doi">10.1234/other</ArticleId>
                       <ArticleId IdType="pii">a1</ArticleId>""",
                  locations="""<ELocationID EIdType="doi">10.1234/first</ELocationID>
                               <ELocationID EIdType="pii">b2</ELocationID>""")
    assert row["id"] == "1" and row["abstract"] == "Original evidence."
    assert row["doi"] == row["pmcid"] == row["pii"] == ""
    assert "10.1234" not in row["text"]


def test_repeated_consistent_identifiers_are_usable():
    row = article(extra_pmid="<PMID>1</PMID>",
                  ids="""<ArticleId IdType="pubmed">1</ArticleId>
                         <ArticleId IdType="doi">10.1234/PRIMARY</ArticleId>
                         <ArticleId IdType="pmc">PMC1</ArticleId><ArticleId IdType="pmcid">PMC1</ArticleId>""",
                  locations="""<ELocationID EIdType="doi">10.1234/primary</ELocationID>
                               <ELocationID EIdType="doi" ValidYN="N">10.1234/rejected</ELocationID>""")
    assert (row["doi"], row["pmcid"]) == ("10.1234/PRIMARY", "PMC1")


def test_full_overlap_preserves_receipts_and_retries_with_next_closed_window(monkeypatch):
    now = datetime(2026, 12, 24, 6, tzinfo=timezone.utc)
    key = ingestion.fingerprint("ICU")
    old_ids = [str(n) for n in range(1, 10001)]
    receipt = {"generated": ["1"], "screened_out": old_ids[1:], "delivery_claim": False,
               "window_start": "2026-12-20", "edition_id": None}
    windows = []

    def discover(term, first, last, **kwargs):
        windows.append((first.isoformat(), last.isoformat()))
        return ["1", "10001"], {"esearch_count_total": 2, "pages": 1}

    monkeypatch.setattr(collector, "discover_pubmed_ids", discover)
    monkeypatch.setattr(collector, "fetch_pubmed_records",
                        lambda ids: [dict(id=i, title="ICU study", text="Abstract text") for i in ids])
    with execution_context():
        session = ingestion.IngestionSession(now)
        session.data["queries"][key] = {
            "term": "ICU", "name": "ICU", "initial_start": "2026-12-01",
            "next_date": "2026-12-24", "recent_done": {"2026-12-23": old_ids}, "active": None,
            "processing_receipts": {"2026-12-23": [receipt]},
        }
        rows, meta = session.collect("ICU", "ICU", 25)
        assert not rows and meta["category"] == "api_result_limit"
        saved = ingestion.load()["queries"][key]
        assert saved["next_date"] == "2026-12-24" and saved["active"] is None
        assert saved["processing_receipts"]["2026-12-23"] == [receipt]
        rows, _ = ingestion.IngestionSession(now + timedelta(days=1)).collect("ICU", "ICU", 25)
        assert [row["id"] for row in rows] == ["10001"]
        assert windows == [("2026-12-23", "2026-12-23"), ("2026-12-23", "2026-12-24")]
        assert ingestion.load()["queries"][key]["processing_receipts"] == saved["processing_receipts"]
