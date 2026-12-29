"""Calendar and mail-reader checks, with no mailbox or transport."""
import json
from datetime import date

from bs4 import BeautifulSoup
import pytest

from newsagent2 import emailer


@pytest.mark.parametrize("cadence,start,end,close,expected", [
    ("daily", "2026-12-29", "2026-12-29", "", "Daily · 29 Dec 2026"),
    ("weekly", "2026-12-28", "2027-01-01", "2026-12-30", "Weekly · 28–30 Dec 2026"),
    ("weekly", "2026-11-30", "2026-12-04", "", "Weekly · 30 Nov–4 Dec 2026"),
    ("weekly", "2025-12-29", "2026-01-02", "", "Weekly · 29 Dec 2025–2 Jan 2026"),
    ("monthly", "2026-12-01", "2026-12-31", "", "Monthly · December 2026"),
    ("yearly", "2026-01-01", "2026-12-31", "", "Year in Review · 2026"),
])
def test_frozen_issue_subject_survives_late_delivery(monkeypatch, cadence, start, end, close, expected):
    monkeypatch.setenv("DELIVERY_PERIOD_START", start)
    monkeypatch.setenv("DELIVERY_PERIOD_END", end)
    monkeypatch.setenv("CYBERMED_WEEKLY_COVERAGE_END", close)
    actual = emailer.cybermed_subject("Cybermed Report", cadence, today=date(2027, 1, 7))
    assert actual == "Cybermed " + expected
    assert emailer.cybermed_subject("ICU reading group", cadence) == "ICU reading group"


def test_review_targets_override_the_calendar(monkeypatch):
    monkeypatch.setenv("ROLLUP_MONTH_OVERRIDE", "2025-10")
    assert emailer.cybermed_subject("The Cybermed Report", "monthly", today=date(2027, 1, 4)) == (
        "Cybermed Monthly · October 2025")
    assert emailer.cybermed_subject("Cybermed", "yearly", target_year=2024) == (
        "Cybermed Year in Review · 2024")


@pytest.mark.parametrize("cadence,title,subject", [
    ("daily", "Cybermed Report", "Cybermed Daily · 29 Dec 2026"),
    ("weekly", "Cybermed Weekly Report", "Cybermed Weekly · 28–30 Dec 2026"),
    ("weekly", "Cybermed Weekly Report", "Cybermed Weekly · 29 Dec 2025–2 Jan 2026"),
])
def test_inbox_opens_with_saved_issue_date_and_first_paper(cadence, title, subject):
    md = f"# {title}\n\n*2027-01-04 10:15*\n\n"
    if cadence == "weekly":
        md += ("Period: 2026-12-28 to 2026-12-30.\n"
               "This period: 1 paper, 0 FOAMed articles and 0 top picks (⭐).\n\n")
    md += "## Papers\n\n**[Trial](https://example.test/a)**\n\n**BOTTOM LINE:** Benefit remains uncertain."
    html = emailer._render_email_html(md, report_key="cybermed", cadence=cadence, subject=subject)
    plain = emailer._plain_email(html)
    assert plain.startswith(subject + "\n") and "Benefit remains uncertain." in plain
    for view in (html, plain):
        assert not any(term in view for term in ("Period:", "This period:", "2027-01-04", "10:15"))


def test_yearly_queue_matches_its_saved_issue(monkeypatch, tmp_path):
    from newsagent2 import main

    source = tmp_path / "year.json"
    source.write_text(json.dumps({"reports": {"cybermed": [
        {"month": "2024-12", "top_items": [{"title": "Trial", "pmid": "42", "bottom_line": "Uncertain."}]}
    ]}}))
    monkeypatch.setenv("GITHUB_EVENT_NAME", "workflow_dispatch")
    monkeypatch.setenv("YEAR_IN_REVIEW_YEAR", "2024")
    queued = []
    monkeypatch.setattr(main, "_queue_report", lambda subject, body, **kw: queued.append((subject, body)))
    main._run_yearly_report(rollups_state_path=str(source), report_key="cybermed", report_language="en",
                            base_report_title="Cybermed", base_report_subject="Cybermed Report",
                            report_dir=str(tmp_path / "out"))
    (subject, body), = queued
    html = emailer._render_email_html(body, report_key="cybermed", cadence="yearly")
    assert subject == "Cybermed Year in Review · 2024"
    assert emailer._plain_email(html).startswith(subject + "\n")


@pytest.mark.parametrize("cadence,original,expected,accent", [
    ("daily", "Cybermed Report", "Cybermed Daily", "#00776f"),
    ("weekly", "Cybermed Weekly Report", "Cybermed Weekly Report", "#115f79"),
    ("monthly", "Cybermed Monthly Report – 2026-12", "Cybermed Monthly · December 2026", "#89ded0"),
    ("yearly", "Cybermed Year in Review – 2026", "Cybermed Year in Review · 2026", "#efc477"),
])
def test_review_wordmarks_survive_plain_text_and_footer(cadence, original, expected, accent):
    md = f"# {original}\n\n[Trial](https://example.test/paper)\n\n**BOTTOM LINE:** Benefit remains uncertain."
    html = emailer._render_email_html(md, report_key="cybermed", cadence=cadence)
    text, html = emailer._subscription_footer(emailer._plain_email(html), html, emailer.subscriptions.STOP.rstrip("/"))
    soup = BeautifulSoup(html, "html.parser")
    assert soup.h1.get_text(" ", strip=True) == expected.replace(" · ", " ")
    if " · " in expected:
        stamp = soup.h1.select_one(".issue-date")
        assert stamp.get_text(strip=True) == expected.split(" · ")[1]
        assert "display:block" in stamp["style"]
    assert accent in soup.h1.find_parent("table")["style"]
    assert text.startswith(expected + "\n") and text.count(expected) == 1
    assert text.index("https://example.test/paper") < text.index("Benefit remains uncertain.") < text.index("Avprenumerera")
    assert not soup.find(["img", "style", "script"])


def test_four_distinct_edition_headers_share_both_evidence_bars_on_replay():
    md = """# Cybermed Report

⭐ Top pick · Evidence A · Relevance 5/5 · Practice impact 4/5

Evidence B · Relevance 4/5 · Practice impact 3/5
"""
    backgrounds, scorecards = set(), set()
    for cadence, label in [("daily", "Daily"), ("weekly", "Weekly"),
                           ("monthly", "Monthly"), ("yearly", "Year in Review")]:
        html = emailer._render_email_html(md, report_key="cybermed", cadence=cadence)
        soup = BeautifulSoup(html, "html.parser")
        assert emailer._plain_email(html).startswith(f"Cybermed {label}\n")
        backgrounds.add(soup.h1.find_parent("table")["bgcolor"])
        top, ordinary = soup.select("table.rating")
        assert "#fff4d8" in top["style"] and "#e7f4f2" in ordinary["style"]
        scorecards.add((str(top), str(ordinary)))
    assert len(backgrounds) == 4
    assert len(scorecards) == 1
