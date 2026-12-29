"""Cybermed inbox layout. Operates only on sanitized, known report blocks."""
from __future__ import annotations

import re

from bs4 import BeautifulSoup

from .practice_review import PRIOR_GUIDANCE, club_prompts, has_specific_question
from .pubmed_presentation import placeholder_finding

_PORTAL = "https://democrit.org/cybermed/"
_RATING = re.compile(
    r"(?:Evidence [A-E]|Source quality [A-Za-z0-9 -]{1,28}|"
    r"(?:Relevance|Practice impact|Usefulness|Practice relevance) [1-5]/5|"
    r"Confidence (?:High|Medium|Moderate|Low|Unknown))"
)


def _text(node):
    return node.get_text(" ", strip=True) if node else ""


def _heading(soup, label):
    return soup.find("h2", string=label)


def _section(heading):
    if not heading:
        return []
    result = []
    for tag in heading.find_next_siblings():
        if tag.name == "h2":
            break
        result.append(tag)
    return result


def _ratings(tag):
    if tag.name != "p" or tag.find(True):
        return None
    parts = _text(tag).split(" · ")
    star = parts[0] == "⭐ Top pick"
    values = parts[1:] if star else parts
    if not all(_RATING.fullmatch(s) for s in values):
        return None
    return star, values


def _article(tag):
    if tag and tag.name == "p" and tag.strong and tag.strong.a and tag.strong.a.get("href"):
        return tag.strong.a["href"], _text(tag.strong.a)
    return None


def _remove_repeated_index(soup, featured):
    # A weekly or monthly index is redundant only if every source and title
    # will move with its full briefing. Leave unknown formats untouched.
    heading = _heading(soup, "Top Picks")
    if not heading:
        return True
    block = _section(heading)
    titles = [_article(tag) for tag in block if _article(tag)]
    if not titles or sorted(titles) != sorted(featured):
        return False
    if any(tag.name != "hr" and not _article(tag) and _ratings(tag) is None for tag in block):
        return False
    if any(len(tag.find_all("a")) > 1 for tag in block):
        return False
    for tag in [heading, *block]:
        tag.decompose()
    return True


def _compact_body(soup, papers, *, annual=False):
    highlights = []
    seen = set()
    for tag in [*_section(papers), *_section(_heading(soup, "FOAMed & Commentary"))]:
        rating = _ratings(tag)
        # Legacy annual records can have a finding without a scorecard.
        if rating is None and not (annual and _article(tag)):
            continue
        lead, _ = rating or (False, [])
        title = tag.find_previous_sibling() if rating else tag
        update = []
        if title and title.name == "p" and title.em and _text(title).startswith("Source update:"):
            update.append(title)
            title = title.find_previous_sibling()
        key = _article(title)
        line = tag.find_next_sibling()
        if not key or not line or line.name != "p" or _text(line.strong) != "BOTTOM LINE:":
            continue
        is_paper = tag.find_previous_sibling("h2") is papers
        seen.add((key[0], _text(line)))
        if lead and is_paper:
            highlights.append((key, title, *update, tag, line))

    if not annual and highlights and _remove_repeated_index(soup, [row[0] for row in highlights]):
        heading = soup.new_tag("h2")
        heading.string = "Top Picks"
        papers.insert_before(heading)
        for _, *parts in highlights:
            # Move full blocks, retaining direct original and free-text links.
            for part in parts:
                papers.insert_before(part.extract())
        for node in reversed(_section(papers)):
            if node.name in ("h3", "h4", "hr"):
                after = node.find_next_sibling()
                if not after or after.name == "h2" or (node.name == "h4" and after.name in ("h3", "h4")) or (
                        node.name == "h3" and after.name == "h3") or (node.name == "hr" and after.name != "p"):
                    node.decompose()
        if not _section(papers):
            papers.decompose()
    # Suppress only identical visible reader prose with the same source
    # and additional detail. No arithmetic, truncation or synthesized claims.
    for title in _section(_heading(soup, "Deep Dives")):
        if title.name != "h3" or not title.a:
            continue
        line = title.find_next_sibling()
        extra = line.find_next_sibling() if line else None
        if (line and line.name == "p" and not line.a and extra and extra.name in ("ul", "ol")
                and (title.a.get("href"), _text(line)) in seen):
            line.decompose()


_SOURCE = re.compile(r"https://pubmed\.ncbi\.nlm\.nih\.gov/([1-9][0-9]{0,9})/?")


def _placeholder(line):
    """Only stock missing-data responses. Keep actual clinical caveats intact."""
    return (_text(line.strong) == "BOTTOM LINE:" and not line.a
            and placeholder_finding(_text(line).removeprefix("BOTTOM LINE:")))


def _clinical_candidates(soup, sections):
    """Match complete report blocks before reordering or removing ratings."""
    blocked = set()
    for alert in soup.find_all("h2", string="PubMed source updates"):
        for tag in _section(alert):
            for link in tag.find_all("a", href=True):
                if match := _SOURCE.fullmatch(link["href"]):
                    blocked.add(match[1])
    rows = []
    for title in sections:
        key = _article(title)
        if not key:
            continue
        match = _SOURCE.fullmatch(key[0])
        if not match or match[1] in blocked:
            continue
        next_tag = title.find_next_sibling()
        if not next_tag:
            continue
        # A status change disqualifies the paper from editorial interpretation.
        rating = _ratings(next_tag)
        line = next_tag.find_next_sibling() if rating else next_tag
        if not line or line.name != "p" or _text(line.strong) != "BOTTOM LINE:":
            continue
        finding = _text(line).removeprefix("BOTTOM LINE:").strip()
        if not finding or _placeholder(line) or finding.lower().startswith("not reported"):
            continue
        star, labels = rating or (False, [])
        if any(s in labels for s in ("Confidence Low", "Confidence Unknown")):
            continue
        card = club_prompts({"id": match[1], "title": key[1]}, blocked)
        if card:
            rows.append((star, line, card))
    return rows


def _add_prompts(soup, rows, weekly):
    if not rows:
        return
    # Prefer the issue's own starred articles, then verified prior guidance.
    # An unstarred weekly paper may host a discussion without acquiring a star.
    host = max(rows, key=lambda row: (row[0], bool(row[2]["also"]), row[2]["practice"] != "context")) if weekly else None
    used = set()
    for row in rows:
        star, line, card = row
        if star and card["why"] not in used:
            note = soup.new_tag("p", attrs={"class": "practice"})
            emphasis = soup.new_tag("strong")
            emphasis.string = "Practice changing?"
            note.append(emphasis)
            note.append(" " + card["why"])
            used.add(card["why"])
            line.insert_after(note)
            line = note
        if row is not host:
            continue
        block = soup.new_tag("p", attrs={"class": "journal-club"})
        label = soup.new_tag("strong")
        label.string = "Journal club of the week"
        block.append(label)
        block.append(soup.new_tag("br"))
        block.append(card["question"])
        block.append(soup.new_tag("br"))
        if card["also"]:
            prior = soup.new_tag("a", href="https://pubmed.ncbi.nlm.nih.gov/" + card["also"] + "/")
            prior.string = "Earlier guidance · " + PRIOR_GUIDANCE[card["id"]][1]
            block.append(prior)
            block.append(soup.new_tag("br"))
        cue = soup.new_tag("em")
        cue.string = "Discuss together"
        block.append(cue)
        block.append(" · " + card["discussion"])
        line.insert_after(block)


def _reader_view(soup):
    """Keep ingest/status information in the audit copy only, also on replay."""
    for heading in soup.find_all("h2", string=["PubMed source updates", "Publication updates"]):
        for node in [heading, *_section(heading)]:
            node.decompose()
    for quote in soup.find_all("blockquote"):
        if _text(quote).startswith((
            "Some PubMed sources were temporarily unavailable", "Einige PubMed-Quellen waren vorübergehend",
            "Vissa PubMed-källor var tillfälligt", "Partial review: based on ", "Teilrückblick aus ",
            "Partiell översikt baserad på ", "Coverage preview:",
        )):
            quote.decompose()
    # A missing-data template is not a study limitation. Do not remove substantive
    # caveats or an attached reference just because the wording overlaps.
    for field in soup.find_all(["li", "p"]):
        if field.a or field.find(["ul", "ol"]) or not re.fullmatch(
                r"(?:(?:Limitations|Key results|Study type|Primary endpoints?|Population/setting|"
                r"Intervention/exposure & comparator): (?:Not explicitly reported in the supplied evidence|"
                r"Not reported|Not provided|Not available|Unknown)|Study type: Journal Article)\.?",
                _text(field), re.I):
            continue
        parent = field.parent
        field.decompose()
        if parent.name in ("ul", "ol") and not parent.li:
            parent.decompose()
    for tag in soup.find_all("p"):
        if _placeholder(tag) or (tag.em and _text(tag).startswith(("Source update:", "Months included:"))):
            tag.decompose()
            continue
        parsed = _ratings(tag)
        if not parsed:
            continue
        star, labels = parsed
        # Confidence is an internal source-text check, not an evidence grade.
        visible = (["⭐ Top pick"] if star else []) + [v for v in labels if not v.startswith("Confidence ")]
        if visible:
            tag["class"] = "rating"
            tag.string = " · ".join(visible)
        else:
            tag.decompose()
    for label, message in (
        ("Papers", r"No (?:new papers selected for this edition|papers selected for this reporting period|papers found in the PubMed search window)\."),
        ("FOAMed & Commentary", r"No (?:new )?FOAMed posts (?:selected for this reporting period|in the (?:report window|last \d+ hours))\."),
    ):
        heading = _heading(soup, label)
        block = _section(heading)
        if len(block) == 1 and not block[0].a and re.fullmatch(message, _text(block[0])):
            block[0].decompose()
            heading.decompose()


def _review_focus(soup, rows, annual):
    """Anchor a clinical question to its own paper, never to an unrelated lead."""
    if not rows:
        return
    if annual:
        selected = [r for r in rows if has_specific_question(r[2]["id"])][:3]
    else:
        selected = [max(rows, key=lambda r: (has_specific_question(r[2]["id"]), r[0],
                                              r[2]["practice"] != "context"))]
    for star, line, card in selected:
        box = soup.new_tag("p", attrs={"class": "review-question"})
        label = soup.new_tag("strong")
        label.string = "In practice" if annual else "Clinical question of the month"
        box.append(label)
        box.append(soup.new_tag("br"))
        box.append(card["discussion"] if annual else card["question"])
        if not annual:
            box.append(soup.new_tag("br"))
            if star:
                cue = soup.new_tag("em")
                cue.string = "Practice changing?"
                box.append(cue)
                box.append(" " + card["why"])
            else:
                box.append(card["discussion"])
        line.insert_after(box)


def _edition_intro(soup, cadence, subject):
    """Keep the saved issue date instead of the time the mail was generated."""
    heading = soup.h1
    if not heading:
        return
    dated = cadence in {"monthly", "yearly"}
    if (cadence in {"daily", "weekly"} and heading.string
            and _text(heading) in {"Cybermed", "Cybermed Report", "The Cybermed Report",
                                   "Cybermed Daily", "Cybermed Weekly Report"}
            and re.fullmatch(rf"Cybermed {cadence.title()} · [0-9A-Za-z –]+\d{{4}}", subject)):
        heading.string = subject
        dated = True
    for p in heading.find_next_siblings():
        if p.name in {"h2", "hr"}:
            break
        if p.name != "p" or p.a:
            continue
        if re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d(?: Uhr)?", _text(p)):
            p.decompose()
            continue
        intro = re.fullmatch(
            r"(?P<period>Period: [\d-]+ to [\d-]+\.)? ?"
            r"(?:This period: \d+ papers?, \d+ FOAMed articles? and \d+ top picks? \(⭐\)\.)?", _text(p))
        if intro and intro.group():
            if not dated and intro["period"]:
                p.string = intro["period"]
            else:
                p.decompose()


def _trim_review_intro(soup, annual):
    # When a saved summary opens by quoting the linked title verbatim,
    # keep the actual conclusion. No broad similarity or numeric matching.
    for title in soup.select("p > strong > a[href]"):
        block = title.parent.parent
        next_tag = block.find_next_sibling()
        line = next_tag.find_next_sibling() if next_tag and _ratings(next_tag) else next_tag
        if not line or line.name != "p" or _text(line.strong) != "BOTTOM LINE:" or _placeholder(line):
            continue
        lead = line.strong.next_sibling
        if isinstance(lead, str):
            prefix = (r"^\s*The (?:study|trial|randomized trial|meta-analysis|review) addressed “"
                      + re.escape(_text(title).rstrip(".")) + r"”\.\s+(?=\S)")
            trimmed = re.sub(prefix, " ", lead)
            if trimmed != lead:
                lead.replace_with(trimmed)
    label = "Clinical themes of the year" if annual else "This month’s clinical themes"
    heading = _heading(soup, label)
    block = _section(heading)
    if heading and len(block) == 1 and not block[0].a and _text(block[0]).endswith(")"):
        block[0].decompose()
        heading.decompose()


def brief(soup: BeautifulSoup, *, cadence="", subject=""):
    _edition_intro(soup, cadence, subject)
    annual = cadence == "yearly" and _heading(soup, "Top papers of the year") is not None
    review = annual or cadence == "monthly"
    papers = _heading(soup, "Top papers of the year" if annual else "Papers")
    sections = _section(papers)
    if not any(_article(tag) for tag in sections) or not any(
            tag.name == "p" and _text(tag.strong) == "BOTTOM LINE:" for tag in sections):
        _reader_view(soup)
        return
    candidates = _clinical_candidates(soup, sections)
    _compact_body(soup, papers, annual=annual)
    if review:
        _trim_review_intro(soup, annual)
        _review_focus(soup, candidates, annual)
    else:
        _add_prompts(soup, candidates, cadence == "weekly")
    _reader_view(soup)
    footer = soup.new_tag("p", attrs={"class": "archive-nav"})
    for fragment, text in [("week", "This week"), ("guidelines", "Guidelines"), ("club", "Journal club")]:
        if footer.contents:
            footer.append("   ·   ")
        a = soup.new_tag("a", href=_PORTAL + "#" + fragment)
        a.string = text
        footer.append(a)
    soup.append(footer)
