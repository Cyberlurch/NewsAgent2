"""Publish the cover, short reading prompts and weekly discussion in archive.json."""
from datetime import datetime
import importlib.util
import json
from pathlib import Path
import re
import sys
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('practice_review', ROOT / 'src/newsagent2/practice_review.py')
practice = importlib.util.module_from_spec(spec)
spec.loader.exec_module(practice)
cover_spec = importlib.util.spec_from_file_location("reader_covers", ROOT / "tools/reader_covers.py")
covers = importlib.util.module_from_spec(cover_spec)
cover_spec.loader.exec_module(covers)


def edition(archive, picks, as_of, previous=None):
    blocked = set(archive.get("blockedPmids", []))
    dois = {d.lower() for d in archive.get("blockedDois", [])}
    for p in archive["papers"]:
        if p["kind"] == "notice":
            blocked.update([p["id"], *p.get("related", [])])
            if p.get("doi"):
                dois.add(p["doi"].lower())
    rows = [*archive["papers"], *picks]
    blocked.update(p["id"] for p in rows if p.get("doi", "").lower() in dois)
    notes = {}
    for p in rows:
        key = p["id"]
        if not p.get("top") or key in blocked:
            continue
        note = practice.practice_review(p)
        if not note:
            continue
        prior, label = practice.PRIOR_GUIDANCE.get(key, ("", ""))
        if prior and prior not in blocked:
            note.update(also=prior, guide=label)
        notes[key] = note
    club = practice.weekly_club(archive, picks, as_of=as_of)
    if club and club["id"] not in notes:
        club = {}
    if club:
        club = {key: club[key] for key in ("id", "week", "question", "discussion", "context")}
    for key, note in notes.items():
        if (not re.fullmatch(r"[1-9][0-9]{0,9}|WHO-9789240127418", key)
                or set(note) not in ({"code", "why"}, {"code", "why", "also", "guide"})
                or note["code"] not in practice.PRACTICE_LABELS
                or ("also" in note and not re.fullmatch(r"[1-9][0-9]{0,9}", note["also"]))):
            raise ValueError("Invalid editorial note")
    for item in [*notes.values(), club]:
        if any(not isinstance(s, str) or not 1 <= len(s) <= 460 or re.search(r"[@<>\r\n]|https?://", s)
               for s in item.values()):
            raise ValueError("Unexpected editorial content")
    return {"notes": notes, "club": club, "cover": covers.cover_issue(archive, picks, as_of, previous)}


def publish(path, prior=None):
    if path.name != "archive.json" or path.is_symlink() or 'state' in path.resolve().parts:
        raise ValueError
    archive = json.loads(path.read_text(encoding="utf-8"))
    picks = json.loads((ROOT / "web/cybermed/picks.json").read_text(encoding="utf-8"))
    today = datetime.now(ZoneInfo("Europe/Stockholm")).date()
    previous = None
    if prior is not None:
        if prior.is_symlink() or prior.stat().st_size > 20_000_000:
            raise ValueError("Invalid previous issue")
        previous = json.loads(prior.read_bytes()).get("edition", {}).get("cover")
    archive["edition"] = edition(archive, picks, today, previous)
    cover = archive["edition"]["cover"]
    print("Validated cover", cover["monday"], len(cover["ids"]), "articles,",
          len(cover["history"]), "preceding issues")
    path.write_text(json.dumps(archive, ensure_ascii=False, allow_nan=False, separators=(",", ":"))+"\n", encoding="utf-8")
    print("Validated weekly discussion", archive["edition"]["club"].get("week", "none"),
          len(archive["edition"]["notes"]), "reading notes")


if __name__ == "__main__":
    publish(Path(sys.argv[1]), Path(sys.argv[2]) if len(sys.argv) > 2 else None)
