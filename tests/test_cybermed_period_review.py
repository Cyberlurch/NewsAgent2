"""Synthetic source records only. Render the reader's HTML and text, not just Markdown."""
from copy import deepcopy

from bs4 import BeautifulSoup
import pytest

from newsagent2.clinical_priority import guidance, primary_trial, priority_key
from newsagent2.emailer import _render_email_html, _plain_email
from newsagent2.period_review import rank_review_papers, review_results, review_commentary
from newsagent2.rollups import render_yearly_markdown


def paper(i, **values):
    return {"title": f"ICU comparison {i}", "source_type": "pubmed", "pmid": str(i),
            "bottom_line": f"Result for comparison {i}.", **values}


def test_last_week_with_new_scoring_fields_cannot_swamp_earlier_trials():
    earlier = [paper(i, _review_period=i // 3, title=f"ICU randomized trial {i}") for i in range(12)]
    last = [paper(i, _review_period=4, clinical_priority=dict(version=1, domain="icu", kind="major_trial"),
                  evidence_strength_label="A", clinical_relevance_1_5=5, top_pick=True) for i in range(12, 26)]
    rows = earlier + last
    before = deepcopy(rows)
    ranked = rank_review_papers(rows, per_period=2)
    assert sum(r["_review_period"] == 4 for r in ranked[:8]) == 2
    assert len({r["_review_period"] for r in ranked[:8]}) >= 4
    assert ranked[:2] == last[:2] and rows == before
    assert rank_review_papers(last, per_period=2) == last


def test_balance_does_not_promote_unsupported_entries_or_mislabel_reanalyses():
    secondary = paper(25, title="ICU outcomes: a retrospective analysis of a multicentre, randomised controlled trial",
                      publication_types=["Randomized Controlled Trial"],
                      clinical_priority=dict(version=1, kind="major_trial", domain="icu"))
    discussion = paper(24, title="Navigating the gap between international guidelines and local policy",
                       abstract="Recommendations of the guideline panel.",
                       clinical_priority=dict(version=1, kind="guidance", domain="icu"))
    assert not primary_trial(secondary) and priority_key(secondary)[0] < 0
    assert not guidance(discussion) and priority_key(discussion)[0] == 0
    bad = paper(28, _review_period=1, bottom_line="", clinical_priority=dict(version=1, kind="major_trial"))
    rows = [paper(i, _review_period=2) for i in range(1, 6)]
    assert rank_review_papers([secondary, bad, *rows], per_period=2)[:5] == rows


def test_annual_is_a_quarterly_selection_from_monthly_sources_without_repeat_findings():
    entries = [{"month": f"2026-{i:02}", "top_items": [
        paper(i, title=f"ICU randomized trial {i}", key_results="Observed rates were similar.",
              limitations="The trial stopped early.")]} for i in range(1, 13)]
    # An unscored URL-only duplicate and a card with no defensible finding.
    entries[2]["top_items"].extend([
        {"title": "Alias", "url": "https://pubmed.ncbi.nlm.nih.gov/1/", "source": "pubmed"},
        paper(90, bottom_line="The primary clinical result is not reported in the available source."),
    ])
    stats = {}
    before = deepcopy(entries)
    md = render_yearly_markdown(report_title="Cybermed", report_language="en", year=2026,
                                rollups=entries, diagnostics=stats)
    html = _render_email_html(md, report_key="cybermed", cadence="yearly")
    text = _plain_email(html)
    assert entries == before and sum(stats["cybermed_yearly_featured_quarters"]) == 10
    assert all(stats["cybermed_yearly_featured_quarters"])
    assert stats["cybermed_yearly_duplicates_suppressed_total"] == 1
    assert text.count("BOTTOM LINE:") == 10 and "The trial stopped early." in text
    assert "Alias" not in text and "not reported" not in text and "Evidence A" not in text
    assert "ICU comparison 90" not in text.split("Further reading")[0]
    assert all(q in text for q in ["January–March", "April–June", "July–September", "October–December"])


@pytest.mark.parametrize("cadence", ["daily", "weekly", "monthly", "yearly"])
def test_operational_notes_hidden_but_real_uncertainty_remains(cadence):
    heading = "Top papers of the year" if cadence == "yearly" else "Papers"
    md = f"""> Partial review: based on the available editions.

# Cybermed

*Months included: January.*

## {heading}

**[Comparison](https://pubmed.ncbi.nlm.nih.gov/77/)**

⭐ Top pick · Evidence B · Relevance 4/5 · Practice impact 4/5

**BOTTOM LINE:** The study addressed “Comparison”. A clinically important difference remains possible.

- **Study type:** Journal Article
- **Primary endpoints:** Not provided.
- **Limitations:** Missing follow-up in the control group.

> Some PubMed sources were temporarily unavailable. This edition includes only the available material.
"""
    html = _render_email_html(md, report_key="cybermed", cadence=cadence)
    text = _plain_email(html)
    for view in (html, text):
        assert not any(term in view for term in ("Partial review", "Months included", "temporarily unavailable",
                                                "Not provided", "Journal Article"))
        assert "clinically important difference remains possible" in view
        assert "Missing follow-up in the control group." in view
    assert len(BeautifulSoup(html, "html.parser").select("table.rating")) == 1
    assert ("Clinical question of the month" in text) == (cadence == "monthly")
    assert ("Journal club of the week" in text) == (cadence == "weekly")
    if cadence in {"monthly", "yearly"}:
        assert "addressed “Comparison”" not in text


def test_recover_stored_comparison_with_uncertainty_only_for_matching_endpoint_and_publication():
    result = ("At hospital discharge, 12 of 60 patients in one arm had died, compared with 14 of 60 patients "
              "in the other arm (95% CI, 0.3 to 2.0).")
    detail = paper(75, primary_endpoint="Primary outcome was all-cause hospital mortality.", key_results="Other result.")
    facts = dict(pmid="75", secondary_results=result, evidence=result)
    assert review_results(detail, facts) == result + " Other result."
    for different in [dict(facts, pmid="76"), dict(facts, evidence=""),
                      dict(facts, secondary_results=result.replace("discharge", "day 30"))]:
        assert review_results(detail, different) == "Other result."
    assert review_results(dict(detail, primary_endpoint="Survival after 90 days."), facts) == "Other result."


def test_review_prioritises_commentary_directly_linked_to_the_selected_paper():
    def post(n, **kwargs):
        return dict(url=f"https://site{n}.example.org/a", title=f"Review {n}", bottom_line="Commentary.", **kwargs)
    original = paper(10)
    related = post(2, primary_references=[dict(kind="pmid", value="10")])
    low = post(3, text_confidence_label="low")
    assert review_commentary([post(1), related, low], [original], limit=1) == [related]
