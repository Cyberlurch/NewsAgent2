"""Cybermed inbox layout. Operates only on sanitized, known report blocks."""
from __future__ import annotations

import re

from bs4 import BeautifulSoup

from .practice_review import PRIOR_GUIDANCE, club_prompts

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


def _compact_body(soup, papers):
    highlights = []
    seen = set()
    for tag in [*_section(papers), *_section(_heading(soup, "FOAMed & Commentary"))]:
        rating = _ratings(tag)
        if rating is None:
            continue
        lead, values = rating
        title = tag.find_previous_sibling()
        update = []
        if title and title.name == "p" and title.em and _text(title).startswith("Source update:"):
            update.append(title)
            title = title.find_previous_sibling()
        key = _article(title)
        line = tag.find_next_sibling()
        if not key or not line or line.name != "p" or _text(line.strong) != "BOTTOM LINE:":
            continue
        # The complete rating stays in the internal Markdown. A low source
        # coverage warning is retained. Never label a design as a GRADE rating.
        flags = ["⭐ Top pick"] if lead else []
        if "Confidence Low" in values or "Confidence Unknown" in values:
            flags.append("Limited source information")
        is_paper = tag.find_previous_sibling("h2") is papers
        if not is_paper:
            flags.extend(s for s in values if s.startswith("Source quality "))
        if flags:
            tag.string = " · ".join(flags)
        else:
            tag.decompose()
        seen.add((key[0], _text(line)))
        if lead and is_paper:
            highlights.append((key, tag, title, *update, line))

    if highlights and _remove_repeated_index(soup, [row[0] for row in highlights]):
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
        # A source update between heading and rating disqualifies this paper
        # from editorial interpretation, but its original alert remains visible.
        rating = _ratings(next_tag)
        line = next_tag.find_next_sibling() if rating else next_tag
        if not line or line.name != "p" or _text(line.strong) != "BOTTOM LINE:":
            continue
        finding = _text(line).removeprefix("BOTTOM LINE:").strip()
        if not finding or finding.lower().startswith(("see the original paper", "not reported")):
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
        else:
            block.append("No earlier guideline matched for this issue.")
        block.append(soup.new_tag("br"))
        cue = soup.new_tag("em")
        cue.string = "Discuss together"
        block.append(cue)
        block.append(" · " + card["discussion"])
        line.insert_after(block)


def brief(soup: BeautifulSoup, *, cadence=""):
    papers = _heading(soup, "Papers")
    # Unknown or legacy Markdown must keep its exact text and links.
    if not papers:
        return
    sections = _section(papers)
    if not any(_article(tag) for tag in sections) or not any(
            tag.name == "p" and _text(tag.strong) == "BOTTOM LINE:" for tag in sections):
        return
    candidates = _clinical_candidates(soup, sections)
    _compact_body(soup, papers)
    _add_prompts(soup, candidates, cadence == "weekly")
    # Bring alerts that the ingestion layer appends to the end back above
    # ordinary reading, preserving all links and the original alert wording.
    for alert in reversed(soup.find_all("h2", string="PubMed source updates")):
        first = soup.find("h2")
        if first and first is not alert:
            block = _section(alert)
            for tag in [alert, *block]:
                first.insert_before(tag.extract())
        alert["class"] = "alert"
    commentary = _heading(soup, "FOAMed & Commentary")
    block = _section(commentary)
    if (len(block) == 1 and block[0].name == "ul" and not block[0].a
            and re.fullmatch(r"No (?:new )?FOAMed posts (?:selected for this reporting period|in the (?:report window|last \d+ hours))\.", _text(block[0]))):
        block[0].decompose()
        commentary.decompose()
    footer = soup.new_tag("p", attrs={"class": "archive-nav"})
    for fragment, text in [("week", "This week"), ("guidelines", "Guidelines"), ("club", "Journal club")]:
        if footer.contents:
            footer.append("   ·   ")
        a = soup.new_tag("a", href=_PORTAL + "#" + fragment)
        a.string = text
        footer.append(a)
    soup.append(footer)
