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
def test_alert_then_picks_then_other_papers_keep_every_link_and_qualifier(cadence):
    md = _MD if cadence == "daily" else _MD.replace("## Papers", _INDEX + "## Papers")
    html = _render_email_html(md, report_key="cybermed", cadence=cadence)
    plain = _plain_email(html)
    assert plain.index("Correction") < plain.index("Top Picks") < plain.index("Comparison B") < plain.index("Comparison A")
    assert plain.count("The endpoint was not met.") == 1
    assert plain.count("Top Picks") == 1 and plain.count("Comparison B") == 2
    assert "Relevance 5/5" not in plain and "Limited source information" in plain
    assert "10% versus 12%" in plain and "Few events" in plain
    assert "No difference was demonstrated." in plain and "No new FOAMed" not in plain
    assert all("https://example.test/" + s in plain for s in ("a", "b", "free", "correction"))
    assert all("https://democrit.org/cybermed/#" + s in plain for s in ("guidelines", "week", "club"))
    soup = BeautifulSoup(html, "html.parser")
    assert not soup.find_all(["script", "img", "style", "iframe"])
    assert "Georgia" in soup.find("a", string="Comparison B")["style"]
    assert "Georgia" not in soup.find("a", href="https://example.test/free")["style"]


def test_different_deep_dive_or_source_update_is_never_folded():
    changed = _MD.replace("**BOTTOM LINE:** The endpoint was not met.\n\n- **Key",
                          "**BOTTOM LINE:** Mortality was higher.\n\n- **Key")
    html = _render_email_html(changed, report_key="cybermed", cadence="daily")
    assert "Mortality was higher." in html and "The endpoint was not met." in html
    assert "Correction" in html


def test_a_partial_or_mixed_index_remains_visible():
    md = _MD.replace("## Papers", _INDEX + "**[Teaching](https://example.test/lesson)**\n\n## Papers")
    plain = _plain_email(_render_email_html(md, report_key="cybermed", cadence="weekly"))
    assert "https://example.test/lesson" in plain
    assert "The endpoint was not met." in plain and "https://example.test/free" in plain


def test_source_update_stays_with_its_top_pick():
    md = _MD.replace("⭐ Top pick", "*Source update: revised figures.*\n\n⭐ Top pick")
    plain = _plain_email(_render_email_html(md, report_key="cybermed", cadence="daily"))
    assert plain.count("Source update: revised figures.") == 1
    assert plain.index("Comparison B") < plain.index("Source update:") < plain.index("The endpoint") < plain.index("Comparison A")
