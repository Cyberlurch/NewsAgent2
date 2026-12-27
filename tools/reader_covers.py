"""Choose a shared three-paper cover. History contains only public IDs and Mondays."""
from datetime import date, timedelta
import re

PAPER = re.compile(r"[1-9][0-9]{0,9}|WHO-9789240127418")
HORIZON = 8
WEEK = timedelta(weeks=1)
ICU = {"general-icu", "resp", "circ", "infection", "renal", "acute", "cns"}
GUIDANCE = {"guideline", "consensus"}


def day(value):
    try:
        return date.fromisoformat(str(value))
    except ValueError:
        return None


def clean_ids(ids):
    if not isinstance(ids, list):
        return []
    return list(dict.fromkeys(i for i in ids[:3] if isinstance(i, str) and PAPER.fullmatch(i)))


def previous_rows(previous, monday):
    """Rebuild the tiny allow-list. Never pass prior JSON through to the new public file."""
    if not isinstance(previous, dict):
        return {}
    history = previous.get("history", [])
    weeks = {}
    for entry in [*(history[:HORIZON] if isinstance(history, list) else []), previous]:
        if not isinstance(entry, dict):
            continue
        stamp = day(entry.get("monday"))
        ids = clean_ids(entry.get("ids"))
        if stamp and stamp.weekday() == 0 and monday-HORIZON*WEEK <= stamp <= monday and ids:
            weeks[stamp] = ids
    return weeks


def eligible(archive, picks, today):
    rows = [*archive["papers"], *picks]
    blocked = set(archive.get("blockedPmids", []))
    withdrawn = {doi.strip().casefold() for doi in archive.get("blockedDois", [])}
    for p in rows:
        if p.get("kind") == "notice":
            blocked.update([p["id"], *p.get("related", [])])
            if p.get("doi"):
                withdrawn.add(p["doi"].strip().casefold())
    blocked.update(p["id"] for p in rows if p.get("doi", "").strip().casefold() in withdrawn)
    # Prefer the same editorial representation used by the reader. A curated
    # non-top replaces the underlying article too. Match parallel publications.
    candidates, aliases, dois, titles = {}, {}, {}, {}
    parallel = {}
    for p in picks:
        for label, url in p.get("refs", []):
            if label == "Parallellpublikation":
                match = re.fullmatch(r"https://pubmed\.ncbi\.nlm\.nih\.gov/([1-9]\d*)/?", url)
                if match:
                    parallel[match[1]] = p["id"]
    blocked.update(main for alt, main in parallel.items() if alt in blocked)
    for p in [*picks, *(p for p in archive["papers"] if p.get("top") is True)]:
        key = p.get("id")
        if not isinstance(key, str) or not PAPER.fullmatch(key) or key in blocked or key in aliases:
            continue
        added = day(p.get("added"))
        title = " ".join((p.get("title") or "").casefold().split()).rstrip(".")
        doi = (p.get("doi") or "").strip().casefold()
        if not added or added > today or not title:
            continue
        same = parallel.get(key) or (doi and dois.get(doi)) or (len(title) >= 70 and titles.get(title))
        if same:
            aliases[key] = same
            continue
        aliases[key] = key
        if doi:
            dois[doi] = key
        titles[title] = key
        if p.get("top") is True and p.get("kind") != "notice":
            candidates[key] = p
    return candidates, aliases


def cover_issue(archive, picks, as_of, previous=None):
    today = day(as_of)
    if not today:
        raise ValueError("Invalid issue date")
    monday = today - timedelta(days=today.weekday())
    candidates, aliases = eligible(archive, picks, today)
    weeks = previous_rows(previous, monday)
    current = weeks.pop(monday, [])
    history = [{"monday": d.isoformat(), "ids": weeks[d]} for d in sorted(weeks, reverse=True)]
    leads, seen = {}, {}
    for stamp in sorted(weeks):
        for slot, old in enumerate(weeks[stamp]):
            key = aliases.get(old, old)
            seen[key] = stamp
            if slot == 0:
                leads[key] = stamp

    def topic(key):
        return next(iter(candidates.get(key, {}).get("areas") or ()), "")

    def fresh(key):
        p = candidates[key]
        published = day(p.get("date"))
        return day(p["added"]) >= monday-WEEK and (
            published >= monday-timedelta(days=30) if published else
            not p.get("date") or p["date"] >= str(monday.year))

    def score(key, position):
        p = candidates[key]
        # With enough candidates avoid repeating any of the three positions.
        # With a thin pool protect the lead first, then rotate the side stories.
        last = seen.get(key, date.min)
        lead = leads.get(key, date.min)
        areas = p.get("areas", [])
        kind = p.get("kind")
        preference = (lead, last) if position == 0 else (last, lead)
        repeated_topic = bool(topic(key)) and topic(key) in topics
        repeated_series = p.get("trial") and any(
            old and candidates[old].get("trial") == p["trial"] for old in chosen)
        return (*preference, not fresh(key), bool(repeated_series), repeated_topic,
                not p.get("cover"), not bool(ICU.intersection(areas)),
                0 if kind in GUIDANCE else 1 if kind == "rct" else 2,
                not bool(p.get("summary")), -len(p.get("mentions", [])),
                -day(p["added"]).toordinal(),
                -(day(p.get("date")) or date.min).toordinal(), key)

    # Reserve valid positions before choosing replacements for removed papers.
    chosen = [None] * min(3, len(candidates))
    for pos, old in enumerate(current[:len(chosen)]):
        key = aliases.get(old, old)
        if key in candidates and key not in chosen:
            chosen[pos] = key
    for pos, existing in enumerate(chosen):
        if existing:
            continue
        topics = {topic(key) for key in chosen if key}
        if pos == 0 and history:
            topics.add(topic(history[0]["ids"][0]))
        chosen[pos] = min(candidates.keys() - set(chosen), key=lambda key: score(key, pos))
    return {"monday": monday.isoformat(), "ids": chosen, "history": history,
            "archived": [key for key in chosen if not fresh(key)]}
