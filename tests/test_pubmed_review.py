"""Offline source identity, backlog and editorial regressions."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from newsagent2 import collectors_pubmed as c, pmc_fulltext as pmc, pubmed_ingestion as ingestion
from newsagent2.pubmed_facts import build_pubmed_facts, result_direction
from newsagent2.run_context import execution_context
from newsagent2.selector_medical import (
    _attach_evidence_hint_labels, _contains_any_keyword, select_cybermed_foamed_items, select_cybermed_pubmed_items,
)


def test_reference_list_cannot_supply_identity_or_fulltext():
    raw = """<PubmedArticleSet><PubmedArticle>
      <MedlineCitation><PMID>1</PMID><Article><ArticleTitle>Trial</ArticleTitle>
        <ELocationID EIdType="doi">10.1234/own</ELocationID>
        <ELocationID EIdType="pii" ValidYN="N">invalid</ELocationID></Article>
        <CommentsCorrectionsList><CommentsCorrections RefType="ErratumIn"><PMID>123</PMID></CommentsCorrections></CommentsCorrectionsList>
      </MedlineCitation>
      <PubmedData><ArticleIdList><ArticleId IdType="pubmed">1</ArticleId></ArticleIdList>
      <ReferenceList><Reference><ArticleIdList>
        <ArticleId IdType="doi">10.1234/cited</ArticleId><ArticleId IdType="pmc">PMC999</ArticleId>
      </ArticleIdList></Reference></ReferenceList></PubmedData></PubmedArticle></PubmedArticleSet>"""
    row = c._parse_pubmed_xml(raw, 1, preserve_unknown_dates=True)[0]
    assert (row["id"], row["doi"], row["pmcid"], row["pii"]) == ("1", "10.1234/own", "", "")
    assert row["published_at"] is None and not build_pubmed_facts(row).evidence
    assert c._parse_pubmed_xml(raw.replace("<PMID>1</PMID>", ""), 1) == []
    with pytest.raises(c.PubMedError, match="conflicting_article_ids"):
        c._parse_pubmed_xml(raw.replace('IdType="pubmed">1', 'IdType="pubmed">2'), 1)


def _source(monkeypatch, groups):
    seen = []
    def discover(term, start, end, **kwargs):
        seen.append((start.isoformat(), end.isoformat()))
        ids = groups.pop(0)
        if isinstance(ids, Exception):
            raise ids
        return ids, {"esearch_count_total": len(ids), "pages": 1}
    monkeypatch.setattr(c, "discover_pubmed_ids", discover)
    monkeypatch.setattr(c, "fetch_pubmed_records",
                        lambda ids: [dict(id=i, title="ICU study", text="Abstract text") for i in ids])
    return seen


NOW = datetime(2026, 12, 23, 6, tzinfo=timezone.utc)
KEY = ingestion.fingerprint("ICU")


def _backlog():
    run = ingestion.IngestionSession(NOW)
    run.data["queries"][KEY] = {"name": "ICU", "term": "ICU", "initial_start": "2026-11-18",
                                "next_date": "2026-12-01", "recent_done": {"2026-11-30": ["1"]}, "active": None}
    return run


def _approve(ctx):
    ctx.delivery_approved = True
    ctx.coordinator = SimpleNamespace(edition_id="cybermed:daily:unit:production",
                                      result=SimpleNamespace(content_version="a"*64, generation_validated=True))


def test_closed_range_restarts_without_dropping_omissions_or_advancing_early(monkeypatch):
    seen = _source(monkeypatch, [["1", "2", "3", "4"], ["4", "5"]])
    with execution_context() as ctx:
        _approve(ctx)
        run = _backlog()
        rows, meta = run.collect("ICU", "ICU", 2)
        assert [x["id"] for x in rows] == ["2", "3"]
        assert rows[0]["ingestion_window"] == "2026-11-30/2026-12-03"
        assert meta["window_end"] == "2026-12-03" and meta["processed_through"] == "2026-11-30"
        run.consumed = {"2"}
        run.acknowledge_generation()
        restart = ingestion.IngestionSession(NOW + timedelta(days=1))
        rows, _ = restart.collect("ICU", "ICU", 2)
        assert [x["id"] for x in rows] == ["3", "4"]
        assert len(seen) == 1
        restart.terminal = {"3"}
        restart.consumed = {"4"}
        restart.acknowledge_generation()
        row = ingestion.load()["queries"][KEY]
        assert row["next_date"] == "2026-12-04"
        assert all(r["window_start"] == "2026-11-30" and not r["delivery_claim"]
                   for r in row["processing_receipts"]["2026-12-03"])
        rows, _ = ingestion.IngestionSession(NOW + timedelta(days=2)).collect("ICU", "ICU", 2)
        assert seen[-1] == ("2026-12-03", "2026-12-06") and [x["id"] for x in rows] == ["5"]


def test_closed_range_limit_and_malformed_window_fail_closed(monkeypatch):
    seen = _source(monkeypatch, [c.PubMedError("api_result_limit"), ["1"], c.PubMedError("invalid_xml")])
    with execution_context():
        run = _backlog()
        rows, meta = run.collect("ICU", "ICU", 25)
        assert not rows and meta["status"] == "failed"
        assert seen[1] == ("2026-11-30", "2026-11-30")
        assert ingestion.load()["queries"][KEY]["next_date"] == "2026-12-01"
        _source(monkeypatch, [["2"]])
        run.collect("ICU", "ICU", 1)
        active = run.data["queries"][KEY]["active"]
        active["window_end"] = "2026-12-23"
        assert not ingestion.valid(run.data)
        active["window_end"] = "2026-12-01"
        active["closed_day_snapshot"] = False
        assert not ingestion.valid(run.data)


def test_refresh_keeps_pending_ids_and_provisional_day_separate(monkeypatch):
    seen = _source(monkeypatch, [[], ["2", "3"], ["4"]])
    with execution_context():
        run = _backlog()
        run.data["queries"][KEY]["next_date"] = "2026-12-22"
        rows, _ = run.collect("ICU", "ICU", 1)
        assert seen == [("2026-12-21", "2026-12-22"), ("2026-12-23", "2026-12-23")]
        assert [r["id"] for r in rows] == ["2"]
        restart = ingestion.IngestionSession(NOW + timedelta(days=1))
        rows, _ = restart.collect("ICU", "ICU", 4)
        assert {r["id"] for r in rows} == {"2", "3", "4"}
        assert seen[-1] == ("2026-12-23", "2026-12-23")


def _response(data):
    return SimpleNamespace(status_code=200, json=lambda: data, raise_for_status=lambda: None)


def test_pmc_current_version_meta_and_xml_identity(monkeypatch):
    values = {"status": "ok", "records": [
        {"pmid": 12, "requested-id": "12", "pmcid": "PMC34", "versions": [
            {"current": False, "pmcid": "PMC34.1"}, {"current": True, "pmcid": "PMC34.2"}]}]}
    meta = {"pmid": 12, "pmcid": "PMC34", "version": 2, "is_retracted": False,
            "is_pmc_openaccess": True, "xml_url": "s3://pmc-oa-opendata/PMC34.2/PMC34.2.xml"}
    def fetch(url, **kwargs):
        if url == pmc._PMC_ID_CONVERTER_URL:
            assert kwargs["params"]["versions"] == "yes"
            return _response(values)
        assert url == f"{pmc._PMC_CLOUD}/PMC34.2/PMC34.2.json"
        return _response(meta)
    monkeypatch.setattr(pmc.requests, "get", fetch)
    assert pmc.get_pmcids_for_pmids(["12", "12"]) == {"12": "PMC34.2"}
    assert not pmc.get_oa_links("PMC34")
    assert not pmc.get_oa_links("PMC34.2", expected_pmid="812")
    links = pmc.get_oa_links("PMC34.2", expected_pmid="12")
    assert links[0]["href"] == f"{pmc._PMC_CLOUD}/PMC34.2/PMC34.2.xml"
    xml = b"""<article><front><article-meta>
        <article-id pub-id-type="pmid">12</article-id><article-id pub-id-type="pmcid-ver">PMC34.2</article-id>
        </article-meta></front><body><sec><title>Results</title><p>Measured finding.</p></sec></body>
        <back><p>Unrelated bibliographic text.</p></back></article>"""
    monkeypatch.setattr(pmc, "_bounded_get", lambda *a, **k: (xml, False))
    extract = lambda: pmc.fetch_and_extract_fulltext(links, timeout_s=1, max_bytes=1024, max_chars=500)
    assert extract() == ("Results\nMeasured finding.", False)
    xml = xml.replace(b"PMC34.2", b"PMC34.1")
    assert extract() == ("", False)
    meta["is_retracted"] = True
    assert not pmc.get_oa_links("PMC34.2")
    meta.update(is_retracted=False, is_pmc_openaccess=False)
    assert not pmc.get_oa_links("PMC34.2")
    values["records"][0]["versions"][0]["current"] = True
    assert not pmc.get_pmcids_for_pmids(["12"])


def test_clinical_domain_and_completed_studies_take_precedence():
    base = dict(journal="Chest", text="Randomised trial in a particular outpatient cohort. Results: Measured hazards.",
                publication_types=["Randomized Controlled Trial"])
    rows = [dict(base, id=str(n), title=t) for n, t in enumerate([
        "Outpatient oncology", "ICU patients on mechanical ventilation",
        "Cardiac arrest: A protocol for a randomised comparison",
        "Emergency airway management: Statistical analysis plan for an ICU trial",
        "Randomised evaluation of a care protocol in ICU patients",
    ])]
    result = select_cybermed_pubmed_items(rows, config_path="data/cybermed_selection.json")
    assert {r["id"] for r in result.overview_items} == {"1", "4"}
    assert set(result.stats["ingestion_terminal_ids"]) == {"0", "2", "3"}
    assert not _contains_any_keyword("particular hazards systems infarct", ["icu", "ards", "ems", "rct"])
    assert _contains_any_keyword("included in multiple ICUs", ["icu"])


def test_study_design_not_inherited_from_parent_or_background():
    item = dict(title="Secondary analysis of a randomized trial", text="Mortality in registry participants.",
                publication_types=["Randomized Controlled Trial"])
    _attach_evidence_hint_labels(item)
    assert item["evidence_strength_label_basis"] == "observational_clinical"
    item.update(title="Exploring predictors", text="Earlier randomized trials reported lower mortality.",
                publication_types=["Journal Article", "Observational Study"])
    _attach_evidence_hint_labels(item)
    assert item["evidence_strength_label_basis"] == "observational_clinical"
    assert build_pubmed_facts(item).observational


def test_negative_noninferiority_and_jama_conclusions_stay_distinct():
    for text in ["A was not noninferior to B.", "The criterion for noninferiority was not met.",
                 "A noninferiority margin of 10% was used."]:
        assert result_direction(text) == "unclear"
    facts = build_pubmed_facts({"abstract": "Results: No difference. Conclusions and Relevance: Further work is needed."})
    assert facts.primary_results == "No difference." and facts.conclusions == "Further work is needed."


def test_ccr_same_landing_url_distinct_editions_and_true_duplicate():
    row = dict(source="foamed", source_role="commentary", foamed_source="Critical Care Reviews",
               title="Critical Care Reviews", url="https://criticalcarereviews.com/",
               text="ICU clinical review of resuscitation and airway management. " * 18,
               priority_tier=1, final_content_source="article_full_text", article_text_length=950)
    items = [dict(row, id="foamed:ccr:" + c * 64) for c in "aba"]
    result = select_cybermed_foamed_items(items)
    assert len(result.overview_items) == 2 and result.stats["foamed_duplicates_suppressed_total"] == 1
    assert result.stats["foamed_duplicates_suppressed_reason_counts"] == {"duplicate_same_commentary_id": 1}


def test_unpaywall_doi_mismatch_and_unrelated_pages_cannot_supply_evidence(monkeypatch):
    from newsagent2 import unpaywall as u
    data = {"is_oa": True, "doi": "10.1234/own", "best_oa_location": {
        "license": "cc-by", "url_for_landing_page": "https://article.example/own",
        "url": "https://article.example/own.pdf", "url_for_pdf": "https://article.example/own.pdf"}}
    monkeypatch.setattr(u.requests, "get", lambda *a, **k: _response(data))
    assert u.lookup_unpaywall("10.1234/other", "x@example.org") is None
    choice = u.pick_best_oa_url(u.lookup_unpaywall("10.1234/OWN", "x@example.org"))
    assert choice["url"] != choice["url_for_pdf"]
    html = '<meta name="citation_doi" content="10.1234/own"><section class="article-body"><nav>Other material</nav>'
    html += '<h2>Results</h2><p>' + 'Measured study finding. ' * 30 + '</p><aside>Advertisements</aside></section>'
    def fetch(url, **kwargs):
        return (b"%PDF-sample" if url.endswith("pdf") else html.encode()), False
    monkeypatch.setattr(u, "_bounded_get", fetch)
    monkeypatch.setattr(u, "extract_text_from_pdf_bytes", lambda *a, **k: "doi:10.1234/own-wrong " * 25)
    text, kind, _ = u.fetch_best_oa_fulltext(choice, timeout=1, max_bytes=2000, max_chars=900)
    assert kind == "html" and "Measured study finding" in text
    assert "Other material" not in text and "Advertisements" not in text
    assert not u._extract_html_text(html.encode(), max_chars=900, doi="10.1234/other")
    assert not u._extract_html_text(html.replace("article-body", "navbar").encode(), max_chars=900, doi="10.1234/own")
