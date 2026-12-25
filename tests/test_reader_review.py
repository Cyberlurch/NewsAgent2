"""Cross-cadence checks with synthetic papers and saved video excerpts."""
from copy import deepcopy

import pytest
from bs4 import BeautifulSoup

from newsagent2 import emailer, main, reporter
from newsagent2.clinical_reader import supported_quantities
from newsagent2.cybermed_digest_store import aggregate_cybermed_digest_inputs
from newsagent2.paper_delivery import notice_markdown
from newsagent2.pubmed_facts import build_pubmed_facts
from newsagent2.pubmed_presentation import format_reader_detail, reader_bottom_line
from newsagent2.rollups import render_yearly_markdown


def paper(pmid, **more):
    return {"pmid": pmid, "item_id": pmid, "source_type": "pubmed",
            "url": f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/", "title": f"Paper {pmid}",
            "deep_dive_candidate": True, **more}


@pytest.mark.parametrize("relation,kind", [
    ("RetractionOf", "retraction_notice"), ("ErratumFor", "correction_notice"),
    ("ExpressionOfConcernFor", "expression_of_concern_notice"),
])
def test_late_notice_replaces_prior_favorite_without_displacing_valid_paper(relation, kind):
    original = paper("1001", top_pick=True, bottom_line="Obsolete conclusion")
    notice = paper("1002", paper_delivery={"kind": kind, "pmid": "1002",
                   "relations": [{"ref_type": relation, "pmid": "1001"}]}, top_pick=True)
    valid = paper("1003")
    daily = [{"run_date": "2026-11-02", "items": {"pubmed": [original, valid]},
              "deep_dives": [{"item_id": it["item_id"]} for it in (original, valid)]},
             {"run_date": "2026-11-03", "items": {"pubmed": [notice]}}]
    before = deepcopy(daily)
    report = aggregate_cybermed_digest_inputs(daily, pubmed_cap=1, foamed_cap=0, deep_dive_cap=1)
    assert daily == before
    assert [r["pmid"] for r in report["pubmed"]] == ["1003", "1002"]
    assert report["top_picks"] == ["1003"]
    assert [r["item_id"] for r in report["deep_dives"]] == ["1003"]
    yearly = render_yearly_markdown(report_title="Cybermed", report_language="en", year=2026,
        rollups=[{"month": "2026-11", "cybermed_items": [original, notice, valid]}])
    assert "Obsolete conclusion" not in yearly
    assert all(r["url"] in yearly for r in (original, notice, valid))


def test_same_pmid_status_and_reciprocal_correction_render_only_one_notice():
    original = paper("1011", top_pick=True)
    changed = paper("1011", comments_corrections=[{"ref_type": "ErratumIn", "pmid": "1012"}])
    notice = paper("1012", publication_types=["Published Erratum"],
                   comments_corrections=[{"ref_type": "ErratumFor", "pmid": "1011"}])
    report = aggregate_cybermed_digest_inputs([{"items": {"pubmed": [original, changed, notice]}}],
        pubmed_cap=1, foamed_cap=0, deep_dive_cap=1)
    assert not report["top_picks"] and not report["deep_dive_items"]
    md = notice_markdown(report["pubmed"])
    assert md.count(original["url"]) == 1 and md.count(notice["url"]) == 1
    assert md.count("- **") == 1 and "**Correction**" in md


@pytest.mark.parametrize("claim,source", [
    ("5 µg", "5 mg"), ("15%", "15 patients"), ("P=.05", "P=.01"),
    ("Change +3.5%", "Change −3.5%"), ("5 mg/kg", "5 mg"),
    ("1009 patients", "https://example.test/1009 patients"),
])
def test_do_not_infer_values_or_units(claim, source):
    assert not supported_quantities(claim, source)
    assert supported_quantities("5 μg/kg/min", "5 µg/kg/min was given.")


def test_other_endpoint_null_does_not_reverse_an_association_in_new_or_old_digest():
    item = paper("1091", abstract=("Design: Retrospective cohort. Primary outcome: Postoperative AKI within 7 days. "
        "Results: Exposure was associated with lower odds of AKI (95% CI 0.72-0.88). "
        "The difference in mortality was not statistically significant. "
        "Conclusions: Exposure was associated with a lower incidence of postoperative AKI."))
    facts = build_pubmed_facts(item)
    assert facts.direction == "positive"
    legacy = {**item, "pubmed_facts": {**facts.to_dict(), "primary_results": facts.reported_results,
                                      "direction": "negative_or_null"}}
    for record in (item, legacy):
        brief = reader_bottom_line(record)
        assert "associated with" in brief and "AKI" in brief and "mortality" not in brief
        assert "No clear association" not in brief
    assert legacy["pubmed_facts"]["direction"] == "negative_or_null"


def test_repeated_details_preserve_distinct_results_and_negation():
    md = format_reader_detail("- Interpretation: Benefit was not established.\n"
        "- Interpretation: Benefit was not established.\n- Study type: Not reported\n"
        "- Key results: P=.05 in group A.\n- Key results: P=.01 in group B.")
    assert md.count("Benefit was not established.") == 1 and "Not reported" not in md
    assert "P=.05" in md and "P=.01" in md


@pytest.mark.parametrize("profile", ["cybermed", "cyberlurch"])
def test_mixed_metadata_and_untrusted_html_preserve_text_and_real_links(profile):
    raw = ("## Run Metadata\n<!-- RUN_METADATA_ATTACHMENT_START -->internal-1"
           "<!-- RUN_METADATA_ATTACHMENT_END -->\nA finding with p < 0.05 and x > 2.\n\n"
           "<details><summary>Run Metadata</summary><pre>internal-2</pre></details>\n\n"
           '<script>internal-3</script><img src="https://example.test/tracker"/>'
           '<a href="javascript:void(0)" onclick="bad()">label</a>\n\n'
           "[Original](https://example.test/s)\n\n## Run Metadata\ninternal-4\n## Further reading\nEnd.")
    html = emailer._render_email_html(raw, report_key=profile, cadence="weekly")
    soup = BeautifulSoup(html, "html.parser")
    assert [a.get("href") for a in soup.find_all("a")] == ["https://example.test/s"]
    assert not soup.find(["img", "script"])
    assert "internal-" not in html and "onclick" not in html
    plain = emailer._plain_email(html)
    assert "p < 0.05 and x > 2" in plain and "https://example.test/s" in plain and "End." in plain


def test_weekly_balances_themes_channels_and_dates_with_a_bounded_selection():
    rows = [{"id": str(i), "channel": "A" if i < 5 else str(i),
             "topic_primary": "Topic 1" if i < 6 else "Topic 2",
             "published_at": f"2026-11-{20-min(2,max(i-4,0)):02d}T12:00:00Z"} for i in range(7)]
    selected = main._curate_cyberlurch_overview(rows, "weekly", 3)
    assert len({item["channel"] for item in selected}) == 3
    assert len({item["published_at"] for item in selected}) == 3
    assert len({item["topic_primary"] for item in selected}) == 2
    assert len(main._curate_cyberlurch_overview(rows[:4], "weekly", 3)) == 3


def test_unavailable_source_text_cannot_turn_into_a_summary():
    row = {"id": "v", "title": "Original title", "content_status": "metadata_only",
           "channel": "Source", "url": "https://example.test/watch", "text_source": "metadata_only",
           "transcript_full_summary": "A stale sentence incorrectly describes a different source."}
    body = reporter.to_markdown([row], "", {}, report_title="Cyberlurch Weekly", report_language="en",
                                report_mode="weekly", weekly_saved_only=True)
    assert "Watch directly" in body and row["url"] in body and "stale sentence" not in body


def test_saved_commentary_keeps_author_caution():
    from newsagent2.pubmed_presentation import commentary_brief
    text = "BOTTOM LINE: This educational review presents no new data and cautions that evidence is limited."
    assert commentary_brief(text) == "The review cautions that evidence is limited."
    assert commentary_brief("This paper presents no new data.") == "This paper presents no new data."


def test_exact_quote_for_another_endpoint_does_not_validate_a_summary():
    from newsagent2.clinical_reader import reader_summary_issues
    primary = "Exposure was associated with lower odds of AKI."
    unrelated = "Mortality was lower in the exposed group."
    row = paper("1083", title="Postoperative AKI after exposure to the medication", abstract="Design: Retrospective cohort. Primary outcome: Postoperative AKI within 7 days. "
                f"Results: {primary} {unrelated}")
    facts = build_pubmed_facts(row)
    summary = "The retrospective cohort evaluated postoperative AKI after exposure to the medication. " + primary
    assert "unbound_result_quote" in reader_summary_issues(row, facts, summary, unrelated)
    from dataclasses import replace
    stored = replace(facts, primary_results=facts.reported_results)
    assert "quote_outside_primary_endpoint" in reader_summary_issues(row, stored, summary, unrelated)
    assert reader_summary_issues(row, facts, summary, primary) == []


@pytest.mark.parametrize("endpoint", ["AKI", "Mortality", "Re-intubation", "Pain"])
@pytest.mark.parametrize("qualifier", [
    "This difference was not statistically significant.", "The difference was not significant (P=.28).",
    "The adjusted estimate remained uncertain.",
])
def test_primary_follow_up_qualifier_survives_another_endpoint(endpoint, qualifier):
    other = "AKI" if endpoint == "Mortality" else "Mortality"
    finding = f"{endpoint} incidence was lower with Drug A than Drug B."
    row = paper("1099", title="Randomized medication comparison", abstract=(
        f"Design: Randomized trial. Primary outcome: {endpoint}. Results: "
        f"{finding} {qualifier} {other} improved with Drug A."))
    facts = build_pubmed_facts(row)
    assert qualifier in facts.primary_results
    assert facts.direction in {"negative_or_null", "mixed_or_unclear"}
    assert "incidence was lower" not in reader_bottom_line(row)
    assert "incidence was lower" not in reader_bottom_line({**row, "pubmed_facts": facts.to_dict()})
    assert f"{other} improved" in facts.secondary_results
