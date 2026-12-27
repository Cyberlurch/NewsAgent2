"""Build the portable Cybermed site using only approved fields from Daily."""
import argparse
import json
from pathlib import Path
from urllib.parse import urlsplit

from reader_editions import edition
from export_cybermed import ROOT, SOURCE, build_archive

WEB = ROOT / "web" / "cybermed"


def build(destination):
    target = destination.resolve()
    if target.is_relative_to(ROOT / "state") or target.is_relative_to(WEB):
        raise ValueError("Choose a separate build directory")
    archive = build_archive(json.loads(SOURCE.read_text(encoding="utf-8")))
    picks = json.loads((WEB / "picks.json").read_text(encoding="utf-8"))
    sources = json.loads((WEB / "sources.json").read_text(encoding="utf-8"))
    if not picks or len({p["id"] for p in picks}) != len(picks):
        raise ValueError("Missing or repeated editorial selection")
    links = [s["url"] for s in sources] + [p["free"] for p in picks if p["free"]]
    links += [link for p in picks for name, link in p.get("refs", [])]
    for link in links:
        parsed = urlsplit(link)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("Invalid public reference")
    payload = {"archive": archive, "sources": sources, "picks": picks,
               "updated": max(p["added"] for p in picks)}
    archive["edition"] = edition(archive, picks, max(archive["asOf"], payload["updated"]))
    html = (WEB / "index.html").read_text(encoding="utf-8")
    for marker, value in {
        "/* STYLES */": (WEB / "style.css").read_text(encoding="utf-8"),
        "/* APPLICATION */": (WEB / "app.js").read_text(encoding="utf-8").replace(
            "/* COVER_ART */", (WEB / "cover-art.js").read_text(encoding="utf-8"), 1),
        "/* ARCHIVE */": json.dumps(payload, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c"),
    }.items():
        if html.count(marker) != 1:
            raise ValueError("Ambiguous template")
        html = html.replace(marker, value)
    target.mkdir(exist_ok=True, parents=True)
    (target / "index.html").write_text(html, encoding="utf-8")
    (target / "archive.json").write_text(json.dumps(archive, ensure_ascii=False, separators=(",", ":"))+"\n", encoding="utf-8")
    print(f"Cybermed: {len(archive['papers'])} archive rows to {archive['asOf']}, {len(picks)} curated, {len(sources)} sources")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--output", type=Path, required=True)
    build(cli.parse_args().output)
