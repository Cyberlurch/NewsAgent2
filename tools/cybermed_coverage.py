"""Independent Cybermed reference audit. Read-only, no recipient or delivery path."""
import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from html.parser import HTMLParser
import http.client
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import time
from urllib.parse import unquote, urlencode, urlsplit
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
spec = spec_from_file_location("public_archive", ROOT / "tools/export_cybermed.py")
archive = module_from_spec(spec)
spec.loader.exec_module(archive)

SOURCES = {
    "CCR guidelines": "https://www.criticalcarereviews.com/latest-evidence/hot-guidelines",
    "CCR trials": "https://www.criticalcarereviews.com/latest-evidence/hot-trials",
    "CCR journal": "https://criticalcarereviews.com/latest-evidence/journal-watch",
    "ESICM": "https://www.esicm.org/resources/guidelines-consensus-statements/",
    "SSAI": "https://ssai.info/guidelines/",
    "TBL": "https://www.thebottomline.org.uk/feed/",
    "ESAIC": "https://esaic.org/search-guidelines/",
    "SCCM": "https://www.sccm.org/clinical-resources/guidelines",
    "SFAI": "https://sfai.se/riktlinje/riktlinjetrad/",
}
API = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
PMID = re.compile(r"[1-9][0-9]{0,9}")
DOI = re.compile(r"10\.[0-9]{4,9}/[a-z0-9._;()/+:-]{1,140}")
WINDOW = 42
MAX_BATCHES = 18
BATCH = 30
SCOPE = ("intensive care", "critical care", "critically ill", "sepsis", "septic shock",
         "mechanical ventilation", "cardiac arrest", "anaesthesia", "anesthesia",
         "perioperative", "airway", "resuscitation", "ESICM", "ESAIC", "SSAI", "SCCM")
TOPIC = "(" + " OR ".join('TITLE:"' + x + '"' for x in SCOPE) + ")"
SEARCHES = {
    "MED guidance": TOPIC + ' AND (PUB_TYPE:"Guideline" OR PUB_TYPE:"Practice Guideline" OR '
                    'TITLE:guidelines OR TITLE:guideline OR TITLE:consensus OR TITLE:recommendations)',
    "MED trials": TOPIC + ' AND (PUB_TYPE:"Randomized Controlled Trial" OR TITLE:randomized OR '
                  'TITLE:randomised) AND (PUB_TYPE:"Multicenter Study" OR TITLE:multicenter OR '
                  'TITLE:multicentre OR JOURNAL:"N Engl J Med" OR JOURNAL:JAMA OR JOURNAL:Lancet OR JOURNAL:BMJ)',
    "MED reviews": TOPIC + ' AND (TITLE:"year in review" OR TITLE:"year in intensive care" OR '
                   'JOURNAL:"Cochrane Database Syst Rev")',
}
EXCLUDE = re.compile(r"\b(?:erratum|retract(?:ion|ed)|correct(?:ion|ed and republished)|corrigendum|"
                     r"expression of concern|withdrawn|letter|editorial|protocol|feasibility|pilot|"
                     r"post[ -]?hoc|subgroup analysis|secondary analysis|rationale and design)\b", re.I)
GUIDE = re.compile(r"\b(?:guidelines?|consensus|recommendations?)\b", re.I)
NOT_GUIDE = re.compile(r"\b(?:adherence|compliance|survey|audit|impact|implementation|appraisal|"
                       r"comparison|evaluation|critique|concordance|draft|knowledge|review of)\b", re.I)


def day(value):
    try:
        d = date.fromisoformat(value)
        return d if d.isoformat() == value else None
    except (ValueError, TypeError):
        return None


def identifier(href):
    try:
        url = urlsplit(href)
        if url.scheme != "https" or url.username or url.password or url.port is not None:
            return ""
        host = url.hostname or ""
        path = unquote(url.path).strip("/").lower()
        if host == "pubmed.ncbi.nlm.nih.gov" and PMID.fullmatch(path):
            return path
        if host in {"doi.org", "dx.doi.org", "www.doi.org", "link.springer.com", "www.nejm.org",
                    "www.bmj.com", "journals.sagepub.com", "onlinelibrary.wiley.com"}:
            doi = re.sub(r"^(?:article/|doi/(?:full/|abs/|pdf/)?)", "", path)
            if DOI.fullmatch(doi):
                return doi
    except (ValueError, TypeError):
        pass
    return ""


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids = {}

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            key = identifier(dict(attrs).get("href") or "")
            if key:
                self.ids[key] = None


def parse(body):
    parser = Links()
    parser.feed(body.replace("<![CDATA[", "").replace("]]>", ""))
    parser.close()
    return list(parser.ids)


class RateLimit(Exception):
    pass


def fetch(url, deadline):
    if url not in SOURCES.values() and not url.startswith(API + "?"):
        raise ValueError
    parsed = urlsplit(url)
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError
    conn = http.client.HTTPSConnection(parsed.hostname, timeout=min(8, remaining))
    try:
        conn.request("GET", parsed.path + ("?" + parsed.query if parsed.query else ""),
                     headers={"User-Agent": "NewsAgent2/2.0 (weekly bibliography audit)"})
        with conn.getresponse() as response:
            if response.status == 429:
                raise RateLimit
            if response.status != 200:
                raise ValueError
            body = bytearray()
            while time.monotonic() < deadline:
                piece = response.read1(65536)
                if not piece:
                    return body.decode("utf-8", errors="replace")
                body.extend(piece)
                if len(body) > 5_000_000:
                    raise ValueError
            raise TimeoutError
    finally:
        conn.close()


def search(query, deadline):
    params = urlencode({"query": "SRC:MED AND " + query, "format": "json",
                        "resultType": "lite", "pageSize": 250})
    data = json.loads(fetch(API + "?" + params, deadline))
    rows = data["resultList"]["result"]
    if not isinstance(rows, list) or type(data["hitCount"]) is not int or len(rows) > 250:
        raise ValueError
    return rows, data["hitCount"] > len(rows)


def keys(pmid, doi):
    return {i for i in (pmid if PMID.fullmatch(pmid or "") else "",
                        doi if DOI.fullmatch(doi or "") else "") if i}


def history(daily, weekly, end):
    selected, rolled, held, editions, weeks = {}, {}, set(), set(), set()
    for stamp, rows in sorted(archive._production_rows(daily), key=lambda x: x[0]):
        if day(stamp) > end:
            continue
        editions.add(stamp)
        for row in rows:
            if row.get("source_type") != "pubmed":
                continue
            pmid, doi = archive._pmid(row.get("pmid")), archive._doi(row.get("doi"))
            if not pmid or archive._pmid(row.get("item_id", pmid)) != pmid:
                continue
            ids = keys(pmid, doi)
            notice, _, related = archive._status(row, {s.lower() for s in row.get("publication_types") or []})
            if notice:
                held.update(ids | set(related))
            else:
                selected.update(dict.fromkeys(ids, stamp))
    if weekly and weekly.get("schema_version") == 1:
        for record in weekly["digests"]:
            first, last = record.get("period_start"), record.get("period_end")
            if (not day(first) or not day(last) or day(last) > end or first > last
                    or record.get("report_key") != "cybermed" or record.get("cadence") != "weekly"
                    or record.get("edition_id") != f"cybermed:weekly:{first}:{last}:production"
                    or record.get("qa_replay") or record.get("backfill_mode")
                    or record.get("email_mode", "real") != "real"):
                continue
            weeks.add(last)
            for row in record["items"]["pubmed"]:
                if row.get("source_type") == "pubmed":
                    for key in keys(archive._pmid(row.get("pmid")), archive._doi(row.get("doi"))):
                        rolled[key] = max(last, rolled.get(key, ""))
    return selected, rolled, held, editions, weeks


def collect(end, deadline):
    statuses, mentions, articles = {}, defaultdict(set), {}
    errors = (OSError, ValueError, KeyError, TypeError, http.client.HTTPException)
    # Reserve time for identifier resolution even when society sites fail.
    sites_until = min(deadline, time.monotonic()+44)
    for name, url in SOURCES.items():
        try:
            ids = parse(fetch(url, sites_until))
            limit = 170 if name == "CCR journal" else 120
            for key in ids[:limit]:
                mentions[key].add(name)
            statuses[name] = {"status": "capped" if len(ids) > limit else "ok" if ids else "manual",
                              "ids": len(ids), "sampled": min(limit, len(ids))}
        except (*errors, RateLimit):
            statuses[name] = {"status": "unavailable"}
    # Explicit date-bounded searches catch newly indexed papers before list updates.
    start = end - timedelta(days=WINDOW-1)
    jobs = [(name, f"FIRST_PDATE:[{start} TO {end}] AND {query}", set()) for name, query in SEARCHES.items()]
    ordered = sorted(mentions, key=lambda x: (not any(s in mentions[x] for s in
                     {"ESICM", "SSAI", "SCCM", "ESAIC", "SFAI", "TBL"}), len(mentions[x]) < 2))
    for pos in range(0, min(len(ordered), MAX_BATCHES*BATCH), BATCH):
        batch = ordered[pos:pos+BATCH]
        query = "(" + " OR ".join("EXT_ID:"+key if key.isdigit() else 'DOI:"'+key+'"' for key in batch) + ")"
        jobs.append(("lookup", query, set(batch)))
    failed, ambiguous = 0, set()
    stop = False
    for name, query, batch in jobs:
        try:
            if stop or time.monotonic() >= deadline:
                raise TimeoutError
            rows, capped = search(query, deadline)
            count = 0
            for row in rows:
                if not isinstance(row, dict) or row.get("source") != "MED":
                    continue
                pmid, doi = row.get("id"), row.get("doi") or ""
                if (not isinstance(pmid, str) or not PMID.fullmatch(pmid) or pmid != row.get("pmid")
                        or not isinstance(doi, str) or not isinstance(row.get("title"), str)
                        or not row["title"].strip() or len(row["title"]) > 3000):
                    continue
                ids = keys(pmid, doi.lower())
                if batch and not batch.intersection(ids):
                    continue
                count += 1
                if pmid in articles and any(articles[pmid].get(k) != row.get(k)
                                           for k in ("doi", "firstPublicationDate", "title", "isRetracted")):
                    ambiguous.add(pmid)
                articles[pmid] = row
                if not batch:
                    mentions[pmid].add(name)
            if not batch:
                statuses[name] = {"status": "capped" if capped else "ok", "ids": count, "sampled": count}
        except (*errors, RateLimit) as exc:
            stop |= isinstance(exc, RateLimit)
            failed += 1
            if not batch:
                statuses[name] = {"status": "unavailable"}
    return statuses, mentions, articles, failed, ambiguous


def classify(row, refs):
    title = row["title"]
    types = str(row.get("pubType", ""))
    if (row.get("isRetracted", "N") != "N" or EXCLUDE.search(title+" "+types)
            or re.search(r"\b(?:reply|comment|news)\b", types, re.I)):
        return ""
    if (GUIDE.search(title+" "+types) and not NOT_GUIDE.search(title)) or "CCR guidelines" in refs:
        return "guidance"
    if "CCR trials" in refs or "MED trials" in refs:
        return "trial screen"
    if "MED reviews" in refs:
        return "review"
    if len({s.split()[0] for s in refs if not s.startswith("MED ")}) >= 2:
        return "multiple sources"
    if re.search(r"randomi[sz]ed", title+" "+types, re.I) and re.search(
            r"\bmulti[- ]?cent(?:er|re)|\b(?:jama|n engl j med|lancet|bmj)\b",
            title+" "+types+" "+str(row.get("journalTitle", "")), re.I):
        return "trial screen"
    return ""


ICU = re.compile(r"\b(?:intensive care|critical care|critically ill|icu|ards|ecmo|resuscitation|crrt|continuous (?:kidney|renal) replacement|"
                 r"cardiac arrest|mechanical ventilation|patient.ventilator|septic shock|"
                 r"organ support|respiratory failure|sepsis|acute kidney injury)\b", re.I)
SOCIETY = re.compile(r"\b(?:ESICM|ESAIC|SSAI|SCCM|SFAI|ERS|ATS|ELSO|AAST|ICAROS|ILCOR|"
                     r"surviving sepsis campaign|European Society|American Society|"
                     r"clinical practice guidelines?|international consensus)\b", re.I)
TANGENT = re.compile(r"\b(?:dental|dentistry|veterinary|audit|quality improvement|survey|bibliometric|"
                     r"cross.sectional|case report|experimental model|simulation|manikin|mice|rats|"
                     r"guideline concordance|machine learning|survey of|cost.effectiveness)\b", re.I)


def short_title(raw):
    # Plain text only in public Markdown and JSON. Do not copy URLs, table
    # delimiters, HTML, mentions, raw control characters or provider errors.
    title = archive._text(raw, 3000)
    if not title or re.search(r"[<>]|(?:\w\.){2,}\w|(?i:\b[a-z0-9-]+\.[a-z]{2,}\b)", title):
        return "See PubMed"
    plain = " ".join(re.sub(r"[^\w ,.;:%–—+\-()/?!'’]", " ", title).replace("_", " ").split())
    if not plain:
        return "See PubMed"
    return plain if len(plain) <= 135 else plain[:134].rsplit(" ", 1)[0]+"…"


def site_ids(picks):
    # Other references on a card are commentary, not necessarily this study.
    result = set()
    for pick in picks:
        result.update(keys(archive._pmid(pick.get("id")), archive._doi(pick.get("doi"))))
        for label, url in pick.get("refs", []):
            if label == "Parallellpublikation" and (key := identifier(url)):
                result.add(key)
    return result


def priority(row, refs, kind):
    title = row["title"]
    if (TANGENT.search(title)
            or re.search(r"\b(?:outpatients?|key changes in|guidelines? highlights?|guidelines? review|"
                         r"attitudes towards?|in the (?:[\w-]+ ){1,6}guidelines?)\b", title, re.I)
            or (re.search(r"\bskin care\b", title, re.I) and re.search(r"\bpreterm infants?\b", title, re.I))
            or re.search(r"\byear in review at\b", title, re.I)):
        return "other"
    society = SOCIETY.search(title) or refs.intersection({"ESICM", "SSAI", "ESAIC", "SFAI", "SCCM"})
    if ((kind == "guidance" and (society or "CCR guidelines" in refs))
            or "CCR trials" in refs or ICU.search(title)):
        return "priority"
    return "standard"


def review_order(rows):
    # Alternate guidance and trials in the leading positions of each tier.
    # An entire series of statements must not bury major randomized trials.
    rows = list(rows)
    result = []
    for tier in ("priority", "standard", "other"):
        subset = sorted((r for r in rows if r["priority"] == tier),
                        key=lambda r: (-r["editors"], -day(r["published"]).toordinal(), r["pmid"]))
        guides = [r for r in subset if r["kind"] == "guidance"]
        trials = [r for r in subset if r["kind"] == "trial screen"]
        for pos in range(max(len(guides), len(trials))):
            for group in (guides, trials):
                if pos < len(group):
                    result.append(group[pos])
        result.extend(r for r in subset if r["kind"] not in {"guidance", "trial screen"})
    return result


def audit(daily, weekly, end, collected, picks=()):
    statuses, mentions, articles, failed, ambiguous = collected
    selected, rolled, held, editions, weeks = history(daily, weekly, end)
    start = end - timedelta(days=WINDOW-1)
    latest = max(editions, default="")
    recent = [d for d in editions if d >= start.isoformat()]
    web = site_ids(picks)
    tally, sample, resolved = Counter(), [], set()
    doi_counts = Counter(str(r.get("doi") or "").lower() for r in articles.values())
    for pmid, row in articles.items():
        doi = (row.get("doi") or "").lower()
        ids = keys(pmid, doi)
        resolved.update(ids)
        refs = set().union(*(mentions.get(i, set()) for i in ids))
        first = day(row.get("firstPublicationDate"))
        if pmid in ambiguous or ids & held or (doi and doi_counts[doi] > 1):
            tally["held"] += 1
            continue
        if not first:
            tally["undated"] += 1
            continue
        if not start <= first <= end:
            tally["outside"] += 1
            continue
        kind = classify(row, refs)
        if not kind:
            tally["excluded"] += 1
            continue
        daily_date = max((selected.get(k, "") for k in ids), default="")
        weekly_date = max((rolled.get(k, "") for k in ids), default="")
        if daily_date:
            status = "daily" if daily_date >= start.isoformat() else "earlier"
        elif weekly_date:
            status = "weekly only"
        elif ids & web:
            status = "site only"
        elif not recent:
            status = "no baseline"
        elif first.isoformat() > latest:
            status = "pending"
        else:
            status = "check"
        tally[status] += 1
        sample.append({"pmid": pmid, "url": f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/",
                       "title": short_title(row["title"]), "priority": priority(row, refs, kind),
                       "published": first.isoformat(), "kind": kind, "status": status, "daily": daily_date,
                       "areas": archive.classify_areas(row["title"][:1000])[:3],
                       "weekly": weekly_date, "sources": sorted(refs),
                       "editors": len({s.split()[0] for s in refs if not s.startswith("MED ")})})
    gaps = review_order(r for r in sample if r["status"] == "check")
    sample = gaps + [r for r in sample if r["status"] != "check"]
    return {"version": 1, "start": start.isoformat(), "through": end.isoformat(), "lastDaily": latest,
            "lastWeekly": max(weeks, default=""), "dailyEditions": len(recent),
            "weeklyEditions": sum(d >= start.isoformat() for d in weeks), "sources": statuses,
            "counters": dict(tally), "failedQueries": failed, "unresolved": len(set(mentions)-resolved),
            "sample": sample}


def display_rows(gaps, articles):
    seen = set()
    for row in gaps:
        full = articles.get(row["pmid"], {}).get("title", row["title"])
        key = " ".join(full.casefold().split()).rstrip(".")
        if row["title"] == "See PubMed" or (row["pmid"] not in articles and full.endswith("…")):
            key = row["pmid"]
        if key in seen:
            continue
        seen.add(key)
        yield row
        if len(seen) == 25:
            return


def summary(report, articles=None):
    c = Counter(report["counters"])
    rows = report["sample"]
    gaps = [r for r in rows if r["status"] == "check"]
    lines = ["## Cybermed · weekly coverage review", "",
             f"First publication {report['start']} – {report['through']}. "
             f"Daily through {report['lastDaily'] or 'unavailable'} ({report['dailyEditions']} editions), "
             f"Weekly through {report['lastWeekly'] or 'unavailable'} ({report['weeklyEditions']} editions).", "",
             f"**{len(gaps)} candidates for editorial review** in a sample of {len(rows)}. "
             f"Daily matches {c['daily']}, earlier {c['earlier']}, Weekly only {c['weekly only']}, "
             f"site only {c['site only']}, newer than Daily {c['pending']}, no recent baseline {c['no baseline']}.", "",
             "Check publication status, scope and indexing lag in PubMed. A match means inclusion in stored "
             "editions. Unmatched papers are leads for review, not confirmed omissions. Trial screens do "
             "not establish study size or quality.", ""]
    if gaps:
        lines += ["### Check first", "",
                  f"**{sum(r['priority'] == 'priority' for r in gaps)} high-priority candidates** before grouping identical titles. "
                  "Priority favors ICU material and society guidance. The full list is in the JSON file.", "",
                  "| Priority | PubMed | Short title | Published | Screen | Sources |", "| --- | --- | --- | --- | --- | --- |"]
        for r in display_rows(gaps, articles or {}):
            level = {"priority": "**High**", "standard": "Standard", "other": "Other"}[r["priority"]]
            lines.append(f"| {level} | [{r['pmid']}]({r['url']}) | {r['title']} | {r['published']} | {r['kind']} | "
                         + ", ".join(r["sources"]) + " |")
    web = [r for r in rows if r["status"] == "site only"]
    if web:
        lines += ["", "### On the website only", "",
                  "No matching production edition. Check these separately for newsletter inclusion.", ""]
        lines.extend(f"- [{r['pmid']}]({r['url']}) · {r['title']}" for r in web[:10])
    lines += ["", "### Source health", "", "| Source | Status | IDs | Sampled |", "| --- | --- | --- | --- |"]
    for name, entry in report["sources"].items():
        label = f"[{name}]({SOURCES[name]})" if name in SOURCES else name
        lines.append(f"| {label} | {entry['status']} | {entry.get('ids','–')} | {entry.get('sampled','–')} |")
    lines += ["", f"Unresolved identifiers {report['unresolved']}, failed queries {report['failedQueries']}, "
              f"undated records {c['undated']}, outside window {c['outside']}, on hold {c['held']}, "
              f"screened out {c['excluded']}.", "",
              "Review manual, capped and unavailable sources separately. Three CCR pages count as one editor. "
              "MED searches supply no editorial votes. The JSON file retains all eligible PubMed links.", ""]
    if not rows or not report["dailyEditions"]:
        lines += ["**Insufficient reference coverage or edition history. Manual review required.**", ""]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", type=date.fromisoformat, default=datetime.now(ZoneInfo("Europe/Stockholm")).date())
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--summary", type=Path, required=True)
    args = parser.parse_args()
    state = ROOT / "state"
    if any(p.resolve().is_relative_to(state.resolve()) or p.is_symlink() for p in (args.output, args.summary)):
        raise ValueError("Choose output files outside state")
    daily = json.loads((state/"cybermed_daily_digests.json").read_bytes())
    weekly_file = state/"cybermed_weekly_digests.json"
    weekly = json.loads(weekly_file.read_bytes()) if weekly_file.is_file() else {}
    picks = json.loads((ROOT / "web/cybermed/picks.json").read_bytes())
    collected = collect(args.as_of, time.monotonic()+140)
    result = audit(daily, weekly, args.as_of, collected, picks)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False)+"\n", encoding="utf-8")
    with args.summary.open("a", encoding="utf-8") as file:
        file.write(summary(result, collected[2]))
    counts = Counter(result["counters"])
    candidates = [r for r in result["sample"] if r["status"] == "check"]
    print("Edition matches", counts["daily"], "earlier", counts["earlier"], "weekly only", counts["weekly only"],
          "site only", counts["site only"], "pending", counts["pending"], "no baseline", counts["no baseline"])
    print("Review priorities", sum(r["priority"] == "priority" for r in candidates),
          "guidance candidates", sum(r["kind"] == "guidance" for r in candidates),
          "trial candidates", sum(r["kind"] == "trial screen" for r in candidates))
    print("Sources", dict(Counter(r["status"] for r in result["sources"].values())))
    print("Coverage sample", len(result["sample"]), "candidates", result["counters"].get("check", 0),
          "failed queries", result["failedQueries"], "unresolved IDs", result["unresolved"])


if __name__ == "__main__":
    main()
