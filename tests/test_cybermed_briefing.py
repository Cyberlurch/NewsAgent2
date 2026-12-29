"""Exercise the actual outgoing MIME renderer. Synthetic papers, no network."""
from bs4 import BeautifulSoup
import pytest
from newsagent2.emailer import _render_email_html, _plain_email

_MD = """# Cybermed Daily

## Papers

### Critical Care

#### Circulation

**[Comparison A](https://example.test/a)** — *Journal A*

Evidence B · Relevance 4/5 · Practice impact 3/5 · Confidence Low

**BOTTOM LINE:** No difference was demonstrated.

---

**[Comparison B](https://example.test/b)** — *Journal B*
[Free full text · PMC](https://example.test/free)

⭐ Top pick · Evidence A · Relevance 5/5 · Practice impact 5/5 · Confidence High

**BOTTOM LINE:** The endpoint was not met.

## FOAMed & Commentary

- No new FOAMed posts in the report window.

## Deep Dives

### ⭐ Journal B: [Comparison B](https://example.test/b)

**BOTTOM LINE:** The endpoint was not met.

- **Key results:** 10% versus 12%.
- **Limitations:** Few events.

## PubMed source updates

- **Correction** — [Notice](https://example.test/correction)
"""

_INDEX = """## Top Picks

**⭐ [Comparison B](https://example.test/b)** — *Journal B*

Evidence A · Relevance 5/5 · Practice impact 5/5 · Confidence High

"""


@pytest.mark.parametrize("cadence", ["daily", "weekly", "monthly"])
def test_picks_then_other_papers_keep_clinical_links_and_scores_without_audit_notes(cadence):
    md = _MD if cadence == "daily" else _MD.replace("## Papers", _INDEX + "## Papers")
    html = _render_email_html(md, report_key="cybermed", cadence=cadence)
    plain = _plain_email(html)
    assert plain.index("Top Picks") < plain.index("Comparison B") < plain.index("Comparison A")
    assert plain.count("The endpoint was not met.") == 1
    assert plain.count("Top Picks") == 1 and plain.count("Comparison B") == 2
    for body in (plain, html):
        assert "Evidence A · Relevance 5/5 · Practice impact 5/5" in body
        assert "Evidence B · Relevance 4/5 · Practice impact 3/5" in body
        assert "Limited source information" not in body and "Confidence Low" not in body
        assert "PubMed source updates" not in body and "Correction" not in body and "/correction" not in body
    assert "10% versus 12%" in plain and "Few events" in plain
    assert "No difference was demonstrated." in plain and "No new FOAMed" not in plain
    assert all("https://example.test/" + s in plain for s in ("a", "b", "free"))
    assert all("https://democrit.org/cybermed/#" + s in plain for s in ("guidelines", "week", "club"))
    soup = BeautifulSoup(html, "html.parser")
    assert len(soup.select(".rating")) == 2
    assert all("background:" in t["style"] for t in soup.select(".rating"))
    assert not soup.find_all(["script", "img", "style", "iframe"])
    assert "Georgia" in soup.find("a", string="Comparison B")["style"]
    assert "Georgia" not in soup.find("a", href="https://example.test/free")["style"]


def test_different_deep_dive_is_never_folded():
    changed = _MD.replace("**BOTTOM LINE:** The endpoint was not met.\n\n- **Key",
                          "**BOTTOM LINE:** Mortality was higher.\n\n- **Key")
    html = _render_email_html(changed, report_key="cybermed", cadence="daily")
    assert "Mortality was higher." in html and "The endpoint was not met." in html
    assert "Correction" not in html


def test_a_partial_or_mixed_index_remains_visible():
    md = _MD.replace("## Papers", _INDEX + "**[Teaching](https://example.test/lesson)**\n\n## Papers")
    plain = _plain_email(_render_email_html(md, report_key="cybermed", cadence="weekly"))
    assert "https://example.test/lesson" in plain
    assert "The endpoint was not met." in plain and "https://example.test/free" in plain


def test_source_update_stays_out_of_its_top_pick():
    md = _MD.replace("⭐ Top pick", "*Source update: revised figures.*\n\n⭐ Top pick")
    plain = _plain_email(_render_email_html(md, report_key="cybermed", cadence="daily"))
    assert "Source update:" not in plain
    assert plain.index("Comparison B") < plain.index("The endpoint") < plain.index("Comparison A")


@pytest.mark.parametrize("heading", ["Papers", "Selected papers", "Top papers of the year"])
def test_internal_notes_hidden_including_on_sparse_and_legacy_editions(heading):
    md = f"""# Cybermed

## PubMed source updates

- **Correction** — [Corrigendum to a trial](https://pubmed.ncbi.nlm.nih.gov/42/)

## {heading}

**[Title](https://pubmed.ncbi.nlm.nih.gov/43/)**

Evidence A · Relevance 5/5 · Practice impact 4/5 · Confidence Low

**BOTTOM LINE:** The primary clinical result is not reported in the available source.

> Some PubMed sources were temporarily unavailable. This edition includes only the available material.
"""
    html = _render_email_html(md, report_key="cybermed", cadence="weekly")
    for body in (html, _plain_email(html)):
        assert "https://pubmed.ncbi.nlm.nih.gov/43/" in body
        assert "Evidence A · Relevance 5/5 · Practice impact 4/5" in body
        assert not any(token in body for token in ("unavailable", "available source", "Confidence Low",
                                                   "Corrigendum", "/42/", "PubMed source updates"))


@pytest.mark.parametrize("cadence", ["daily", "weekly", "monthly"])
def test_selected_papers_get_a_real_top_pick_if_initial_score_pass_found_none(cadence):
    from newsagent2.reporter import to_markdown
    lead = dict(source="pubmed", id="43", pmid="43", url="https://pubmed.ncbi.nlm.nih.gov/43/",
                title="A critical care review", journal="A journal", top_pick=False,
                evidence_strength_label="A", clinical_relevance_1_5=5, practice_change_potential_1_5=4,
                clinical_priority=dict(version=1, domain="icu", kind="synthesis"),
                clinical_context=dict(version=1, track="Critical Care", subcategory="Respiration",
                                      domain_basis="source_content", result_basis="primary_reported"),
                bottom_line="No difference in ventilator-free days was observed.")
    other = dict(lead, id="44", pmid="44", url="https://pubmed.ncbi.nlm.nih.gov/44/",
                 title="A smaller study", practice_change_potential_1_5=1)
    md = to_markdown([other, lead], "", {}, report_title="Cybermed", report_language="en", report_mode=cadence)
    plain = _plain_email(_render_email_html(md, report_key="cybermed", cadence=cadence))
    assert plain.count("Top Picks") == plain.count("⭐ Top pick") == 1
    assert plain.index("Top Picks") < plain.index("A critical care review") < plain.index("A smaller study")
    assert "Evidence A · Relevance 5/5 · Practice impact 4/5" in plain
    assert not lead["top_pick"] and not other["top_pick"]


def test_email_bars_show_real_numeric_scores_with_text_in_both_parts():
    md = _MD.replace("- No new FOAMed posts in the report window.",
                     "Source quality Core · Usefulness 1/5 · Practice relevance 2/5")
    html = _render_email_html(md, report_key="cybermed", cadence="weekly")
    soup = BeautifulSoup(html, "html.parser")
    cards = soup.select("table.rating")
    assert len(cards) == 3 and cards[0]["bgcolor"] != cards[1]["bgcolor"]
    assert not soup.find_all(["img", "progress", "meter", "svg", "canvas"])
    plain = _plain_email(html)
    for card, labels, widths in (
        (cards[0], ["⭐ Top pick", "Evidence A", "Relevance 5/5", "Practice impact 5/5"],
         [["100%"], ["100%"]]),
        (cards[1], ["Evidence B", "Relevance 4/5", "Practice impact 3/5"],
         [["80%", "20%"], ["60%", "40%"]]),
        (cards[2], ["Source quality Core", "Usefulness 1/5", "Practice relevance 2/5"],
         [["20%", "80%"], ["40%", "60%"]]),
    ):
        assert [c.get_text(strip=True) for c in card.select("td.metric")] == labels
        assert plain.count(" · ".join(labels)) == 1
        assert [[p["width"] for p in bar.select("td")] for bar in card.select("table")] == widths
        assert all(p["bgcolor"] and int(p["height"]) >= 5 for bar in card.select("table") for p in bar.select("td"))
        assert all(bar["role"] == "presentation" for bar in card.select("table"))


def test_missing_scores_do_not_manufacture_a_bar():
    md = "Evidence C · Confidence Low\n\nRelevance 8/5\n\n⭐ Top pick"
    html = _render_email_html(md, report_key="cybermed", cadence="daily")
    assert not BeautifulSoup(html, "html.parser").select("table.rating")
    assert "Evidence C" in _plain_email(html) and "Confidence Low" not in _plain_email(html)
