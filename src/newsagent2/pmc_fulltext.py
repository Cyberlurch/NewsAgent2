"""Current NLM PMC article versions. Missing or mismatched evidence stays unavailable."""
from __future__ import annotations

import os
import re
import xml.etree.ElementTree as ET
from typing import Dict, List, Tuple

import requests

_PMC_ID_CONVERTER_URL = "https://pmc.ncbi.nlm.nih.gov/tools/idconv/api/v1/articles/"
_PMC_CLOUD = "https://pmc-oa-opendata.s3.amazonaws.com"
_DEFAULT_HEADERS = {"User-Agent": os.getenv("NCBI_TOOL") or "NewsAgent2/1.0"}
_VERSION = re.compile(r"(PMC[1-9][0-9]*)\.([1-9][0-9]*)")


def _bounded_get(url: str, *, timeout: float, max_bytes: int) -> Tuple[bytes, bool]:
    with requests.get(url, timeout=timeout, stream=True, headers=_DEFAULT_HEADERS,
                      allow_redirects=False) as resp:
        if resp.status_code != 200:
            return b"", False
        data = bytearray()
        for chunk in resp.iter_content(chunk_size=8192):
            if len(data) + len(chunk) > max_bytes:
                return b"", True
            data.extend(chunk)
        return bytes(data), False


def get_pmcids_for_pmids(pmids: List[str], *, timeout: float = 10.0) -> Dict[str, str]:
    """Resolve the current version explicitly. An unversioned PMCID need not mean v1."""
    ids = list(dict.fromkeys(str(pid).strip() for pid in pmids if re.fullmatch(r"[1-9][0-9]*", str(pid).strip())))
    pmcid_map: Dict[str, str] = {}
    for offset in range(0, len(ids), 200):
        batch = ids[offset:offset + 200]
        params = {
            "ids": ",".join(batch), "format": "json", "idtype": "pmid", "versions": "yes",
            "tool": os.getenv("NCBI_TOOL") or "NewsAgent2", "email": os.getenv("NCBI_EMAIL", ""),
        }
        try:
            r = requests.get(_PMC_ID_CONVERTER_URL, params=params, timeout=timeout, headers=_DEFAULT_HEADERS)
            r.raise_for_status()
            data = r.json()
        except (requests.RequestException, ValueError):
            continue
        if not isinstance(data, dict) or data.get("status") != "ok" or not isinstance(data.get("records"), list):
            continue
        for rec in data["records"]:
            if not isinstance(rec, dict) or not isinstance(rec.get("versions"), list):
                continue
            pmid = str(rec.get("pmid") or "")
            if pmid not in batch or str(rec.get("requested-id", pmid)) != pmid:
                continue
            current = [str(v.get("pmcid") or "") for v in rec["versions"]
                       if isinstance(v, dict) and v.get("current") is True]
            match = _VERSION.fullmatch(current[0]) if len(current) == 1 else None
            if match and match[1] == rec.get("pmcid"):
                pmcid_map[pmid] = current[0]
    return pmcid_map


def get_oa_links(pmcid: str, *, timeout: float = 10.0, expected_pmid: str = "") -> List[Dict[str, str]]:
    """Only non-retracted open access records from the official versioned dataset."""
    version = _VERSION.fullmatch(pmcid)
    if not version:
        return []
    base = f"{_PMC_CLOUD}/{pmcid}/{pmcid}"
    try:
        r = requests.get(base + ".json", timeout=timeout, headers=_DEFAULT_HEADERS, allow_redirects=False)
        if r.status_code != 200:
            return []
        meta = r.json()
    except (requests.RequestException, ValueError):
        return []
    if (not isinstance(meta, dict) or meta.get("pmcid") != version[1]
            or str(meta.get("version")) != version[2] or meta.get("is_pmc_openaccess") is not True
            or meta.get("is_retracted") is not False or not meta.get("xml_url")):
        return []
    pmid = str(meta.get("pmid") or "")
    if not re.fullmatch(r"[1-9][0-9]*", pmid) or (expected_pmid and pmid != expected_pmid):
        return []
    # The metadata advertises S3 links. Derive a fixed HTTPS origin from the verified ID.
    return [{"href": base + ".xml", "format": "xml", "version": pmcid, "pmid": pmid}]


def fetch_and_extract_fulltext(
    links: List[Dict[str, str]], *, timeout_s: float, max_bytes: int, max_chars: int,
) -> Tuple[str, bool]:
    """Return bounded JATS body text, excluding references and supplementary articles."""
    if not links or max_chars <= 0 or max_bytes <= 0:
        return "", False
    link = links[0]
    version = link.get("version", "")
    url = f"{_PMC_CLOUD}/{version}/{version}.xml"
    if not _VERSION.fullmatch(version) or link.get("href") != url or link.get("format") != "xml":
        return "", False
    try:
        xml, exceeded = _bounded_get(url, timeout=timeout_s, max_bytes=max_bytes)
        if exceeded or not xml:
            return "", exceeded
        article = ET.fromstring(xml)
    except (requests.RequestException, ET.ParseError, ValueError, LookupError):
        return "", False
    if article.tag != "article" or article.get("article-type") == "retraction":
        return "", False
    for kind, expected in (("pmcid-ver", version), ("pmid", link.get("pmid"))):
        found = article.findall(f"./front/article-meta/article-id[@pub-id-type='{kind}']")
        if not expected or len(found) != 1 or (found[0].text or "").strip() != expected:
            return "", False
    body = article.find("./body")
    if body is None:
        return "", False
    paragraphs = []
    for element in body.iter():
        if element.tag in {"title", "p"}:
            line = " ".join("".join(element.itertext()).split())
            if line:
                paragraphs.append(line)
    return "\n".join(paragraphs)[:max_chars].rstrip(), False
