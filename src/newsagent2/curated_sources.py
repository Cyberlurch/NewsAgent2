"""Independent editorial mentions. Match only identifiers, never text or reputation."""
from __future__ import annotations

import re
import time
from html.parser import HTMLParser
from urllib.parse import unquote, urlsplit

# No user-supplied URLs, redirects, cookies, credentials, or article downloads.
LISTS = {
    "CCR": "https://criticalcarereviews.com/latest-evidence/journal-watch",
    "ESICM": "https://www.esicm.org/resources/guidelines-consensus-statements/",
    "SSAI": "https://ssai.info/guidelines/",
    "TBL": "https://www.thebottomline.org.uk/feed/",
    "EAST": "https://www.east.org/education-resources/east-monthly-literature-reviews",
}
MAX_BYTES = 2_000_000


def verified_pmc(item):
    """Only reuse the explicit result of pmc_fulltext.get_oa_links."""
    value = item.get("verified_pmc")
    return value if isinstance(value, str) and re.fullmatch(r"PMC[1-9][0-9]{0,10}", value) else ""


def _keys(row):
    pmid = str(row.get("pmid") or row.get("id") or "").strip()
    doi = str(row.get("doi") or "").strip().lower()
    if re.fullmatch(r"[1-9]\d{0,9}", pmid):
        yield pmid
    if re.fullmatch(r"10\.[0-9]{4,9}/[-a-z0-9._;()/+:]{1,190}", doi):
        yield doi


class _Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.keys = set()

    def handle_starttag(self, tag, attrs):
        if tag != "a":
            return
        try:
            url = urlsplit(dict(attrs).get("href") or "")
            if url.scheme != "https" or not url.hostname or url.username or url.password:
                return
            host = url.hostname.removeprefix("www.")
            path = unquote(url.path).strip("/")
            if host == "pubmed.ncbi.nlm.nih.gov":
                self.keys.update(_keys({"pmid": path}))
            elif host in {"doi.org", "dx.doi.org", "link.springer.com", "nejm.org",
                          "journals.sagepub.com", "onlinelibrary.wiley.com", "academic.oup.com"}:
                doi = re.sub(r"^(?:article/|doi/(?:full/|abs/|pdf/)?)", "", path)
                self.keys.update(_keys({"doi": doi}))
        except (ValueError, UnicodeError):
            return


def identifiers(body: str) -> set[str]:
    parser = _Links()
    # RSS often embeds article links in the content:encoded CDATA section.
    parser.feed(body.replace("<![CDATA[", "").replace("]]>", ""))
    parser.close()
    return parser.keys


def independent_mentions(item) -> int:
    labels = item.get("curated_by")
    if not isinstance(labels, list):
        return 0
    return len({x for x in labels if isinstance(x, str) and x in LISTS})


def _read(url, deadline):
    import requests
    remaining = max(0.1, deadline - time.monotonic())
    with requests.get(url, timeout=min(3, remaining), allow_redirects=False, stream=True,
                      headers={"User-Agent": "NewsAgent2/2.0 (bibliographic link index)"}) as resp:
        if resp.status_code != 200:
            raise ValueError("unavailable")
        buf = bytearray()
        for block in resp.iter_content(32768):
            if time.monotonic() > deadline or len(buf) + len(block) > MAX_BYTES:
                raise ValueError("limit")
            buf.extend(block)
        return buf.decode("utf-8", errors="replace")


def annotate_sources(items, read=_read):
    """Only enrich already retrieved PubMed candidates. Never suppress on error."""
    deadline = time.monotonic() + 12
    stats = {}
    for item in items:
        item["curated_by"] = []
    for label, url in LISTS.items():
        if time.monotonic() >= deadline:
            stats[label] = {"status": "budget"}
            continue
        try:
            keys = identifiers(read(url, deadline))
        except Exception:
            stats[label] = {"status": "unavailable"}
            continue
        hits = 0
        for item in items:
            if not keys.isdisjoint(_keys(item)):
                item["curated_by"].append(label)
                hits += 1
        stats[label] = {"status": "ok" if keys else "no_identifiers", "ids": len(keys), "hits": hits}
    return stats


def complete_top_links(rows, convert, metadata):
    """Fill at most three missing top links without downloading article content."""
    wanted = {}
    for row in rows:
        pmid = str(row.get("pmid") or "")
        if (row.get("source") == "pubmed" and row.get("top_pick") is True
                and re.fullmatch(r"[1-9][0-9]{0,9}", pmid) and not verified_pmc(row)):
            wanted[pmid] = row
            if len(wanted) == 3:
                break
    if not wanted:
        return 0
    try:
        matches = convert(list(wanted), timeout=3.0)
    except Exception:
        return 0
    found = 0
    for pmid, row in wanted.items():
        try:
            candidate = matches.get(pmid, "")
            if re.fullmatch(r"PMC[1-9][0-9]*\.[1-9][0-9]*", candidate) and metadata(
                    candidate, timeout=2.0, expected_pmid=pmid):
                row["verified_pmc"] = candidate.split(".")[0]
                found += 1
        except Exception:
            continue
    return found
