"""Best-effort PMC links for the sanitized Cybermed export, never source state.

Usage: python3 -I -B tools/enrich_archive_links.py /path/to/archive.json
Only numeric PMIDs leave this process. Never follow URLs supplied by a response.
"""
from collections import Counter
import http.client
import json
from pathlib import Path
import re
import sys
import tempfile
import time
from urllib.parse import urlencode

HOST = "www.ebi.ac.uk"
SEARCH = "/europepmc/webservices/rest/search"
BASE = "https://pmc.ncbi.nlm.nih.gov/articles/"
BATCH, REQUESTS, SECONDS = 100, 12, 120
MAX_BYTES = 1_048_576
FIELDS = {"id", "title", "journal", "date", "added", "doi", "kind", "areas", "top", "free"}
NOTICE = re.compile(r"\b(?:retract(?:ion|ed)|erratum|corrigendum|correction|withdrawn|withdrawal notice|"
                    r"expression of concern|corrected and republished)\b", re.I)


def _search(ids, deadline):
    query = "SRC:MED AND IN_PMC:y AND OPEN_ACCESS:y AND (" + " OR ".join(
        "EXT_ID:" + i for i in ids) + ")"
    params = urlencode({"query": query, "format": "json", "resultType": "lite", "pageSize": BATCH})
    # Direct TLS connection with default certificate validation, no proxy, cookies or redirects.
    conn = http.client.HTTPSConnection(HOST, timeout=min(12, max(0.1, deadline - time.monotonic())))
    try:
        conn.request("GET", SEARCH + "?" + params, headers={"Accept": "application/json"})
        with conn.getresponse() as response:
            if response.status != 200 or response.headers.get_content_type() != "application/json":
                raise ValueError("unexpected response")
            body = bytearray()
            while time.monotonic() < deadline:
                chunk = response.read1(65536)
                if not chunk:
                    break
                body.extend(chunk)
                if len(body) > MAX_BYTES:
                    raise ValueError("response too large")
            else:
                raise TimeoutError
            page = json.loads(body)
            rows = page["resultList"]["result"]
            if not isinstance(rows, list) or len(rows) != page["hitCount"] or len(rows) > BATCH:
                raise ValueError("incomplete page")
            return rows
    finally:
        conn.close()


def _verified(row, paper, blocked):
    pmc = row.get("pmcid", "")
    doi = row.get("doi", "").lower()
    return (
        row.get("source") == "MED" and row.get("pmid") == row.get("id") == paper["id"]
        and (not paper["doi"] or doi == paper["doi"].lower()) and doi not in blocked
        and re.fullmatch(r"PMC[1-9][0-9]{0,10}", pmc)
        and row.get("fullTextIdList", {}).get("fullTextId") == [pmc]
        and row.get("isOpenAccess") == row.get("inPMC") == row.get("inEPMC") == "Y"
        and not any(value for k, value in row.items() if "embargo" in k.lower())
        and row.get("isRetracted", "N") == "N" and row.get("pubType") and row.get("title")
        and not NOTICE.search(row["pubType"]) and not NOTICE.search(row["title"])
    )


def enrich(data, *, progress=None):
    if (type(data.get("version")) is not int or data["version"] != 1
            or set(data) - {"version", "asOf", "papers", "blockedPmids", "blockedDois"}
            or not isinstance(data.get("papers"), list) or not data.get("asOf")):
        return 0
    blocked_ids = set(data.get("blockedPmids", []))
    blocked = {d.lower() for d in data.get("blockedDois", [])}
    papers = data["papers"]
    for p in papers:
        if not FIELDS <= p.keys() <= FIELDS | {"related", "mentions"}:
            return 0
        if p["kind"] == "notice" or p.get("related") or NOTICE.search(p["title"]):
            blocked_ids.update([p["id"], *p.get("related", [])])
            if p["doi"]:
                blocked.add(p["doi"].lower())
    candidates = [p for p in papers if p["kind"] in {"guideline", "review", "rct", "other", "consensus"}
                  and p["free"] == "" and p["id"] not in blocked_ids and p["doi"].lower() not in blocked
                  and re.fullmatch(r"[1-9][0-9]{0,9}", p["id"])]
    # Stable within priority groups, retaining the exporter's newest-first order.
    candidates.sort(key=lambda p: not (p["top"] or p["kind"] == "guideline"))
    if len({p["id"] for p in papers}) != len(papers):
        return 0
    counts = Counter(p["free"].removeprefix(BASE).rstrip("/") for p in papers if p["free"])
    valid = []
    deadline = time.monotonic() + SECONDS
    for start in range(0, min(len(candidates), BATCH * REQUESTS), BATCH):
        if time.monotonic() >= deadline:
            break
        batch = {p["id"]: p for p in candidates[start:start+BATCH]}
        try:
            rows = _search(list(batch), deadline)
            seen = Counter(r.get("pmid") for r in rows)
            counts.update(r.get("pmcid") for r in rows)
            verified = []
            for row in rows:
                pmid = row.get("pmid")
                if pmid in batch and seen[pmid] == 1 and _verified(row, batch[pmid], blocked):
                    verified.append((batch[pmid], row["pmcid"]))
            valid.extend(verified)
            if progress is not None:
                progress["checked"] += len(batch)
                progress["matches"] += len(rows)
        except TimeoutError:
            # One slow batch must not hide every older article. No retries.
            if progress is not None:
                progress["timeouts"] += 1
            continue
        except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError, AttributeError):
            # Stop on refusal (including rate limiting) or unexpected structure.
            if progress is not None:
                progress["stopped"] += 1
            break
    added = 0
    for p, pmc in valid:
        if counts[pmc] == 1:
            p["free"] = BASE + pmc + "/"
            added += 1
    return added


def main(path, *, progress=None):
    try:
        if path.name != "archive.json" or path.is_symlink() or "state" in path.resolve().parts:
            return
        original = path.read_bytes()
        data = json.loads(original)
        if not enrich(data, progress=progress):
            return
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
            output = Path(tmp.name)
        try:
            output.write_text(json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
                              + "\n", encoding="utf-8")
            output.chmod(path.stat().st_mode & 0o777)
            if path.read_bytes() == original:
                output.replace(path)
        finally:
            output.unlink(missing_ok=True)
    except Exception:
        # Optional enrichment may never block publishing the untouched export.
        return


if __name__ == "__main__" and len(sys.argv) == 2:
    stats = Counter()
    main(Path(sys.argv[1]), progress=stats)
    print("PMC coverage", stats["checked"], "checked,", stats["matches"], "matches,",
          stats["timeouts"], "timeouts,", stats["stopped"], "early stops")
