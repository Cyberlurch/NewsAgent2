"""Stored evidence must survive each aggregation without borrowing another paper's results."""
from copy import deepcopy

from newsagent2 import main
from newsagent2.cybermed_digest_store import (
    aggregate_cybermed_digest_inputs, dedupe_weekly_digest_items,
    prepare_cybermed_monthly_source_digests,
)


def paper(pmid, **fields):
    return {"source_type": "pubmed", "title": "ICU study", "pmid": pmid, **fields}


def test_aliases_keep_best_record_and_daily_provenance_without_mutating_sources():
    rows = [
        paper("", url="https://doi.org/10.1111/Paper", rank=3, source_daily_run_dates=["2026-09-11"]),
        paper("101", doi="doi:10.1111/paper", rank=1, source_daily_run_dates=["2026-09-09"]),
        paper("", url="https://pubmed.ncbi.nlm.nih.gov/101/?ref=a", rank=2),
        paper("", url="https://www.ncbi.nlm.nih.gov/pubmed/101/", rank=1),
    ]
    before = deepcopy(rows)
    for source in (rows, list(reversed(rows))):
        winners, count, reasons = dedupe_weekly_digest_items(source, winner_score=lambda x: x["rank"])
        assert count == sum(reasons.values()) == 3
        assert winners == [dict(rows[0], pmid="101", source_daily_run_dates=["2026-09-09", "2026-09-11"])]
    assert rows == before


def test_shared_title_or_doi_does_not_merge_conflicts_or_commentary():
    rows = [
        paper("101", doi="10.1111/work"), paper("102", doi="10.1111/work"),
        paper("", url="https://doi.org/10.1111/work"),
        paper("101", source_type="foamed", source_role="commentary", url="https://example.org/review"),
        {}, {},
    ]
    assert dedupe_weekly_digest_items(rows)[:2] == (rows, 0)


def test_corrected_publication_suppresses_its_aliases_and_keeps_distinct_alerts():
    related = lambda relation: [{"ref_type": relation, "pmid": "101"}]
    correction = paper("102", comments_corrections=related("ErratumFor"))
    withdrawal = paper("102", comments_corrections=related("RetractionOf"))
    rows = [paper("101", doi="10.1111/work"), paper("", url="https://doi.org/10.1111/WORK"),
            paper("", url="https://pubmed.ncbi.nlm.nih.gov/101/"), correction, withdrawal]
    assert dedupe_weekly_digest_items(rows)[0] == [correction, withdrawal]


def test_month_boundary_never_copies_same_title_detail_from_another_pmid():
    rows = [paper("101", source_daily_run_dates=["2026-08-31", "2026-09-01"]),
            paper("102", source_daily_run_dates=["2026-09-01"])]
    store = {"digests": [{"period_start": "2026-08-31", "period_end": "2026-09-04",
                          "items": {"pubmed": rows}, "deep_dives": [paper("101"), paper("102")]}]}
    selected, _ = prepare_cybermed_monthly_source_digests(store, "2026-08")
    assert selected[0]["deep_dives"] == [paper("101")]
    assert selected[0]["items"]["pubmed"][0]["source_daily_run_dates"] == ["2026-08-31"]
    assert rows[0]["source_daily_run_dates"] == ["2026-08-31", "2026-09-01"]


def test_weekly_deep_cap_prefers_real_details_and_does_not_copy_star_by_title():
    rows = [paper("101", deep_dive_candidate=True, published_at="2026-09-10"),
            paper("102", deep_dive_candidate=True, published_at="2026-09-09"),
            paper("103", deep_dive_candidate=True, published_at="2026-09-08")]
    detail = paper("103", study_type="Trial", primary_endpoint="Hospital mortality")
    weekly = aggregate_cybermed_digest_inputs(
        [{"items": {"pubmed": rows}, "deep_dives": [paper("102"), detail]}],
        pubmed_cap=3, foamed_cap=0, deep_dive_cap=1, top_pick_cap=1)
    assert weekly["deep_dives"] == [detail]
    assert len(weekly["top_picks"]) == sum(x["top_pick"] for x in weekly["pubmed"]) == 1


def test_monthly_selects_its_own_two_dives_instead_of_inheriting_weekly_flags(monkeypatch, tmp_path):
    from test_cybermed_weekly_fixture_safety import _run_weekly

    rows = [paper(str(n), item_id=f"p{n}", title=f"Trial {n}", bottom_line="Saved finding.",
                  published_at=f"2026-05-{n:02d}", cybermed_deep_dive=True, deep_dive_candidate=True)
            for n in range(10, 14)]
    details = [dict(row, study_type="Study", primary_endpoint="Length of stay") for row in rows[:3]]
    fixture = {"digests": [{"digest_id": "w1", "run_date": "2026-05-15",
                            "items": {"pubmed": rows}, "deep_dives": details}]}
    diag, _ = _run_weekly(monkeypatch, tmp_path, report_mode="monthly", fixture_payload=fixture)
    assert diag["cybermed_monthly_deep_dives_with_real_content_total"] == 2
    assert diag["cybermed_monthly_deep_dive_mapping_misses_total"] == 0


def test_monthly_retains_structured_evidence_for_yearly_only_from_safe_fields():
    detail = {"study_type": "Trial", "primary_endpoint": "Days alive", "key_results": "No difference",
              "limitations": ["Short follow-up"], "raw_text": "private source", "debug": "audit"}
    row = paper("101", published_at="2026-08-31", source_daily_run_dates=["2026-09-01"],
                cybermed_deep_dive=True, cybermed_stored_deep_dive=detail)
    saved = main._sanitize_cybermed_monthly_rollup_item(row)
    assert saved["source_daily_run_dates"] == ["2026-09-01"] and saved["published_at"] == "2026-08-31"
    assert saved["key_results"] == "No difference" and saved["primary_endpoint"] == "Days alive"
    assert saved["limitations"] == ["Short follow-up"]
    assert not ({"raw_text", "debug"} & saved["cybermed_stored_deep_dive"].keys())
