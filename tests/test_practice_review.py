"""Editorial decision prompts and inbox delivery, no network or private state."""
from copy import deepcopy
from datetime import date
import json
from pathlib import Path
import unittest

from newsagent2.practice_review import (
    PRACTICE_LABELS, PRIOR_GUIDANCE, club_prompts, practice_code, practice_review, weekly_club,
)


def paper(pmid, **fields):
    return {"id": pmid, "kind": "rct", "title": "Trial", "top": True, "added": "2026-12-27", **fields}


class ReviewTests(unittest.TestCase):
    def test_curated_prompts_and_pairs(self):
        picks = json.loads((Path(__file__).parents[1] / "web/cybermed/picks.json").read_text())
        curated = [p for p in picks if p["top"]]
        self.assertTrue(curated)
        for p in curated:
            note = practice_review(p)
            self.assertIn(note["code"], PRACTICE_LABELS)
            self.assertTrue(note["why"])
            card = club_prompts(p)
            self.assertTrue(card["question"].endswith("?") and card["discussion"].endswith("?"))
            self.assertEqual(card["why"], note["why"])
        self.assertEqual(club_prompts(paper("42873070"))["also"], "41535952")
        for pmid, (prior, label) in PRIOR_GUIDANCE.items():
            self.assertTrue(label and prior.isascii() and prior.isdecimal() and pmid != prior)
            self.assertFalse(club_prompts(paper(pmid), {prior})["also"])

    def test_discussion_lenses_do_not_rate_strength(self):
        self.assertEqual(practice_code(paper("12", kind="consensus")), "guidance")
        self.assertEqual(practice_code(paper("13", title="Pilot randomised trial")), "context")
        self.assertEqual(practice_code(paper("14", kind="review")), "review")
        self.assertEqual(practice_code({"id":"15", "title":"Audit of clinical practice guidelines"}), "context")
        self.assertEqual(practice_review(paper("16", kind="notice")), {})
        self.assertEqual(practice_review(paper("17", limited=True)), {})
        self.assertEqual(practice_review(paper("18", title="Retraction of a trial")), {})
        self.assertEqual(practice_review(paper("https://example.test/")), {})
        self.assertEqual(practice_review(paper("123?utm=private")), {})

    def test_closed_week_then_archive_and_iso_rollover(self):
        data = {"papers": [paper("100"), paper("101", added="2026-12-29"), paper("102", top=False)]}
        copy = deepcopy(data)
        card = weekly_club(data, as_of=date(2027, 1, 1))
        self.assertEqual((card["id"], card["context"], card["week"]), ("100", "current", "2026-W53"))
        self.assertEqual(card, weekly_club(data, as_of="2026-12-28"))
        self.assertEqual(weekly_club(data, as_of="2027-01-04")["id"], "101")
        self.assertEqual(weekly_club(data, as_of="2027-02-01")["context"], "archive")
        self.assertEqual(weekly_club(data, as_of="2026-12-10"), {})
        self.assertEqual(weekly_club(data, as_of="invalid date"), {})
        self.assertEqual(data, copy)

    def test_notices_and_blocked_aliases_override_cards(self):
        picks = [paper("43198583", doi="10.1/Example")]
        for block in ({"blockedDois": ["10.1/example"]}, {"blockedPmids":["43198583"]},
                      {"papers":[paper("3", kind="notice", related=["43198583"])]}):
            self.assertEqual(weekly_club(block, picks, as_of="2026-12-27"), {})
        card = weekly_club({"blockedPmids":["39374347"]}, picks, as_of="2026-12-27")
        self.assertEqual(card["also"], "")
        self.assertNotIn("WHO", card["discussion"])


def render(body, cadence="weekly", heading="Papers"):
    from newsagent2.emailer import _render_email_html, _plain_email
    md = f"# Cybermed\n\n## {heading}\n\n" + body
    html = _render_email_html(md, report_key="cybermed", cadence=cadence)
    return _plain_email(html)


def entry(pmid, *, lead=True, title="Paper A", confidence="High"):
    star = "⭐ Top pick · " if lead else ""
    return (f"**[{title}](https://pubmed.ncbi.nlm.nih.gov/{pmid}/)**\n\n"
            f"{star}Evidence B · Confidence {confidence}\n\n"
            f"**BOTTOM LINE:** Finding for {title}.\n\n")


def test_actual_weekly_renderer_attaches_one_club_to_starred_paper():
    weekly = render(entry("42873070", lead=False) + entry("43198583", title="Influenza"))
    assert weekly.count("Journal club of the week") == 1
    assert weekly.count("Practice changing?") == 1
    assert weekly.count("Finding for Influenza.") == 1
    assert weekly.index("Finding for Influenza.") < weekly.index("Practice changing?") < weekly.index("Journal club of the week")
    assert "https://pubmed.ncbi.nlm.nih.gov/39374347/" in weekly
    assert "https://pubmed.ncbi.nlm.nih.gov/41535952/" not in weekly
    assert "Discuss together" in weekly
    assert "Finding for Paper A." in weekly


def test_practice_only_for_other_cadences_and_no_duplicate_team_block():
    for cadence in ("daily", "monthly", "yearly"):
        text = render(entry("42873070"), cadence)
        assert "Practice changing?" in text
        assert "Journal club of the week" not in text
    manual = render(entry("42873070"), heading="Selected papers")
    assert "Practice changing?" not in manual and "Journal club of the week" not in manual


def test_sparse_week_uses_existing_paper_without_reporting_missing_guideline():
    text = render(entry("123456", lead=False))
    assert "Journal club of the week" in text
    assert "No earlier guideline matched" not in text
    assert "Practice changing?" not in text and "⭐" not in text


def test_do_not_add_clinical_interpretation_to_uncertain_or_updated_papers():
    notice = "\n## PubMed source updates\n\n- [Correction](https://pubmed.ncbi.nlm.nih.gov/43198583/)"
    for body in (entry("43198583") + notice, entry("43198583", confidence="Low"),
                 entry("43198583").replace("⭐", "*Source update: revised figures.*\n\n⭐"),
                 entry("43198583").replace("pubmed.ncbi.nlm.nih.gov", "pubmed.ncbi.nlm.nih.gov.example.test")):
        text = render(body)
        assert "Practice changing?" not in text and "Journal club of the week" not in text
        assert "Finding for Paper A." in text
