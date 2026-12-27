"""Export only public bibliographic metadata from production Cybermed Daily snapshots.

Run from the checkout with python tools/export_cybermed.py --output out/archive.json.
No network, secrets, email, model calls, raw state copies or writeback. An archive
entry records editorial selection, not proof of receipt or current publication status.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime
import html
import json
from pathlib import Path
import re
import tempfile
import unicodedata
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "state" / "cybermed_daily_digests.json"

# OPIVA subject labels are independent of staff assignments. Restrict matching to
# the source title, without author affiliations, generated conclusions or FOAM.
_AREAS = {
    "cns": r"neuro(?:log|surg|crit|protect|intens|cogn|imag|monitor)\w*|brain|intracranial|cerebr\w*|stroke|cns|coma|seizure\w*|epilep\w*|eeg|"
           r"deliri\w*|encephal\w*|sedati\w*|pain|analgesi\w*|cognitive dysfunction|awakening",
    "resp": r"respirat\w*|ventilat\w*|acute lung injury|lung protect\w*|asthma|copd|bronchi\w*|dyspn\w*|cystic fibrosis|lung (?:fibrosis|disease|function|transplant\w*)|osa|sleep apn\w*|pulmonary|ards|ecmo|"
            r"oxygen\w*|hypox\w*|hypercapni\w*|weaning|peep|hfno|hfnc|cpap|bipap|niv|"
            r"intubat\w*|extubat\w*|tracheostom\w*|pneumoni\w*|prone positioning|breathing|laryngoscop\w*|airway\w*",
    "circ": r"circulat\w*|h(?:ae|e)modynamic\w*|shock|vasopress\w*|inotrop\w*|nor(?:adrenaline|epinephrine)|"
            r"cardiac arrest|resuscitat\w*|cpr|ecpr|ohca|ihca|hypotensi\w*|blood pressure|fluid therap\w*|"
            r"fluid balance|fluid management|atrial fibrillation|heart failure|myocardial|echocardiogra\w*|ecmo",
    "renal": r"renal|kidney\w*|dialys\w*|(?:hae|he)modialys\w*|(?:hae|he)mofiltrat\w*|crrt|ckrt|rrt|aki|"
             r"cvvh\w*|krt|citrate anticoagulation|metabolic acidos\w*|acid base|hyperkal\w*",
    "nutrition": r"nutrit\w*|malnutrit\w*|undernutrit\w*|refeeding|feeding|enteral nutrition|caloric\w*|calorie\w*|"
                 r"protein (?:intake|dose|supplement\w*)|gastric residual\w*|fasting|gastric emptying",
    "access": r"(?:vascular|venous|intraosseous|intravenous) access|(?:venous|arterial|central|vascular|"
              r"intravenous|dialysis|intravascular) (?:line|catheter|cannul)\w*|picc\w*|cvcs?|clabsi\w*|"
              r"catheter related bloodstream|venipuncture|cannulation",
    "ethics": r"ethic\w*|palliat\w*|end of life|goals of care|withdraw\w* of (?:care|life)|life sustaining|"
              r"advance care planning|consent|shared decision making|moral distress|do not resuscitate",
    "donation": r"organ (?:donat\w*|donors?|procurement|preservation)|brain death|death by neurologic\w*|"
                r"donation after|deceased donors?|donor management|dcd|dbd",
    "infection": r"infect\w*|sepsis|septic|tuberculosis|covid 19|influenza|antibiotic\w*|antimicrobi\w*|pneumoni\w*|bacter(?:ae|e)mia|"
                 r"clabsi\w*|coagulat\w*|anticoagul\w*|(?:hae|he)mosta\w*|thromb\w*|transfus\w*|"
                 r"bleeding|h(?:ae|e)morrhag\w*|platelet\w*|fibrinogen|tranexamic|pulmonary embol\w*",
    "nora": r"nora|non ?operating room|outside the operating|remote (?:location|site) ana?esthe\w*|"
            r"procedural sedation|endoscop\w*|interventional radiology|mri sedation",
    "surgery": r"urolog\w*|prostatectom\w*|cystectom\w*|nephrectom\w*|colorectal|laparo\w*|"
               r"(?:abdominal|general|gastrointestinal|bariatric|bowel|pancreatic|hepatic|liver) surg\w*|"
               r"colectom\w*|cholecystectom\w*|hernia\w*|appendectom\w*|hypospadias",
    "obs": r"obstetric\w*|gynec\w*|gynaec\w*|ca?esarean|pregnan\w*|maternal|parturient\w*|hysterectom\w*|"
           r"(?:pre ?)?eclampsia|post ?partum|labo[u]?r analgesia|childbirth|peripartum|uterine",
    "ent": r"otolaryng\w*|otorhinolaryng\w*|tonsillectom\w*|adenoidectom\w*|ent surgery|dental|"
           r"dentistry|maxillofacial|head and neck|oral surgery|difficult airway\w*|difficult intubation",
    "ortho": r"orthopa?edic\w*|arthroplast\w*|arthroscop\w*|fracture\w*|joint replacement|"
             r"(?:knee|shoulder|hip|spine|spinal) surg\w*|regional ana?esthe\w*|neuraxial|"
             r"(?:nerve|plexus|plane|interscalene|caudal|penile|adductor canal) blocks?|perineural",
    "transport": r"pre ?hospital|out of hospital|ambulance\w*|patient transfer\w*|interhospital|"
                 r"interfacility|(?:critical care|patient|medical|air) transport\w*|aeromedical|"
                 r"retrieval medicine|disaster\w*|mass casualt\w*|preparedness|major trauma|trauma patients",
    "paeds": r"pa?ediatric\w*|child(?:ren|hood)?|neonat\w*|infan\w*|adolescen\w*|picu|nicu|newborn\w*",
    "research": r"research (?:methods?|priorities|design|agenda)|methodolog\w*|trial design\w*|"
                r"core outcome\w*|publication bias|research integrity|reporting guidelines|consort|prisma",
    "education": r"education\w*|medical students?|residency|trainees?|curricul\w*|teaching|"
                 r"simulation based|clinical simulation|simulation training|skills training|ultrasound training|competency",
    "documentation": r"electronic (?:medical|health|patient) records?|clinical documentation|"
                     r"medical records?|ehrs?|clinical informatics|electronic chart\w*",
    "general-icu": r"icu\w*|intensive care|critical care|critical illness|critically ill|organ failure assessment|sofa score\w*",
    "general-op": r"ana?esthe\w*|peri ?operati\w*|(?:pre|post|intra) ?operati\w*|surgery|surgical|pacu|rapid sequence induction|neuromuscular block\w*|malignant hyperthermia|rocuronium|neostigmine|sugammadex",
    "acute": r"emergency (?:care|department\w*|medicine|medical|services?)|resuscitat\w*|cpr|ohca|ihca|"
             r"out of hospital|pre ?hospital|cardiac arrest|paramedic\w*|trauma|ems|emergency room",
}
_PATTERNS = {key: re.compile(r"\b(?:" + expr + r")\b") for key, expr in _AREAS.items()}


def classify_areas(title: str) -> list[str]:
    terms = re.sub(r"[\W_]+", " ", title.casefold())
    return [key for key, pattern in _PATTERNS.items() if pattern.search(terms)]


def _text(value: object, limit: int) -> str:
    if not isinstance(value, str):
        return ""
    text = " ".join(unicodedata.normalize("NFC", html.unescape(value)).split())
    if len(text) > limit or re.search(
        r"@|<[/!a-z]|[\x00-\x1f\u202a-\u202e\u2066-\u2069]|(?:https?://|www\.)|"
        r"(?:api[_ -]?key|password|token|secret|smtp\w*)\s*[:=]|\b(?:sk-|ghp_)[\w-]{12,}", text, re.I
    ):
        return ""
    return text


def _pmid(value: object) -> str:
    result = str(value).strip()
    return result if re.fullmatch(r"[1-9][0-9]{0,9}", result) else ""


def _doi(value: object) -> str:
    raw = unquote(value.strip()).lower() if isinstance(value, str) else ""
    raw = re.sub(r"^(?:https?://(?:dx\.)?doi\.org/|doi:\s*)", "", raw)
    return raw if re.fullmatch(r"10\.[0-9]{4,9}/[-a-z0-9._;()/+:]{1,190}", raw) else ""


def _publication_date(raw: str, added: str) -> str:
    if not isinstance(raw, str):
        return ""
    if re.fullmatch(r"[12][0-9]{3}", raw):
        return raw
    try:
        dt = datetime.fromisoformat(raw).date()
    except ValueError:
        return ""
    # collectors_pubmed substitutes day 1 for an absent day. Avoid conveying
    # false precision and never sort by a future print date as a new release.
    return str(dt.year) if dt.day == 1 or dt.isoformat() > added else dt.isoformat()


_NOTICES = {"retraction_notice", "correction_notice", "expression_of_concern_notice",
            "corrected_republication", "retracted_original", "ambiguous_notice", "source_status_update"}
_NOTICE_TYPES = {"retracted publication", "published erratum", "retraction of publication",
                 "expression of concern", "corrected and republished article"}
_FOR = {"ErratumFor", "RetractionOf", "ExpressionOfConcernFor", "CorrectedandRepublishedFrom"}
_IN = {"ErratumIn", "RetractionIn", "ExpressionOfConcernIn", "CorrectedandRepublishedIn"}


def _status(row, types):
    paper = row.get("paper_delivery") or {}
    refs = (row.get("comments_corrections") or []) + (paper.get("relations") or [])
    affected = {_pmid(ref.get("pmid")) for ref in refs if ref.get("ref_type") in _FOR} - {""}
    related = {_pmid(ref.get("pmid")) for ref in refs if ref.get("ref_type") in _FOR | _IN} - {""}
    notice = (types & _NOTICE_TYPES or row.get("paper_update") in _NOTICES or paper.get("kind") in _NOTICES
              or any(ref.get("ref_type") in _FOR | _IN for ref in refs)
              or re.match(r"^(?:(?:author|publisher) )?(?:correction:|correction to\b|corrigendum\b|"
                          r"erratum\b|retraction\b|retracted\b|expression of concern\b|withdrawn\b)",
                          row.get("title") or "", re.I))
    return bool(notice), affected, sorted(related)


def _kind(title: str, types: set[str], priority: str) -> str:
    if types & {"editorial", "letter", "comment", "news"} or re.search(
        r"^(?:reply to|comment on|response to|editorial|guidelines in action)\b", title, re.I
    ):
        return "other"
    if types & {"guideline", "practice guideline", "consensus statement", "consensus development conference"} \
            or priority == "guidance":
        return "guideline"
    if re.search(r"\bconsensus on science with treatment recommendations\b", title, re.I) \
            and not re.search(r"\b(?:adherence|appraisal|commentary|impact|survey|audit)\b", title, re.I):
        return "guideline"
    if (re.search(r"\b(?:clinical practice guidelines?|guidelines? (?:for|from|on)|consensus "
                  r"(?:statement|guidelines?|recommendations?))\b", title, re.I)
            and not re.search(r"\b(?:adherence|compliance|evaluation|audit|impact|survey|review|draft|"
                              r"compared|cohort|meta.analysis|randomi[sz]ed|implementation|paradox|lessons)\b", title, re.I)):
        return "guideline"
    if types & {"review", "systematic review", "meta-analysis", "network meta-analysis", "scoping review"} \
            or re.search(r"\b(?:systematic review|meta[ -]analysis|scoping review|narrative review|year in review)\b", title, re.I):
        return "review"
    if not re.search(r"\b(?:secondary|subgroup|post[ -]?hoc|exploratory|pooled|prespecified)(?: \w+){0,2} analys[ei]s\b|"
                     r"\b(?:sub[ -]?study|target trial|follow.up of|mendelian randomi[sz]ation)\b", title, re.I):
        if "randomized controlled trial" in types or re.search(
            r"\brandomi[sz]ed\b.{0,65}\btrial\b", title, re.I
        ):
            return "rct"
    return "other"


def _production_rows(store):
    if (not isinstance(store, dict) or type(store.get("schema_version")) is not int
            or store["schema_version"] != 1 or not isinstance(store.get("digests"), list)):
        raise ValueError("Invalid daily archive schema")
    for day in store["digests"]:
        if (day.get("report_key") != "cybermed" or day.get("cadence") != "daily"
                or day.get("qa_replay") is not False or day.get("backfill_mode") is not False
                or day.get("email_mode") != "real" or (day.get("diagnostic_summary") or {}).get("qa_replay")):
            continue
        added = date.fromisoformat(day["run_date"]).isoformat()
        if day["run_date"] != added or day["digest_id"] != f"cybermed_daily_{added}":
            raise ValueError("Invalid production digest identity")
        rows = day["items"]["pubmed"]
        if not isinstance(rows, list) or not all(isinstance(item, dict) for item in rows):
            raise ValueError("Invalid PubMed rows")
        yield added, rows


def build_archive(store: dict) -> dict:
    by_id, superseded, notices, blocked_dois = {}, set(), set(), set()
    as_of = ""
    for added, rows in sorted(_production_rows(store), key=lambda x: x[0]):
        as_of = added
        for row in rows:
            if row.get("source_type") != "pubmed":
                continue
            pmid, doi = _pmid(row.get("pmid")), _doi(row.get("doi"))
            types = {x.lower() for x in row.get("publication_types") or []}
            notice, affected, related = _status(row, types)
            superseded.update(affected)
            if notice:
                notices.add(pmid)
                if doi:
                    blocked_dois.add(doi)
            identity = row.get("paper_delivery") or {}
            if (not pmid or identity.get("pmid", pmid) != pmid
                    or _pmid(row.get("item_id", pmid)) != pmid
                    or (identity.get("doi") and _doi(identity["doi"]) != doi)):
                continue
            raw_title = row.get("title") or ""
            if not notice and ("clinical trial protocol" in types or re.search(
                r"(?:^|:\s*)(?:a\s+)?protocol (?:for|of)\b|"
                r"\b(?:statistical analysis plan|(?:study|trial) protocol|protocol (?:for|of) (?:an?|the)|"
                r"(?:rationale and design|design and rationale) of|draft guidelines?)\b|"
                r"\bprotocol\.?$", raw_title, re.I
            )):
                continue
            if notice:
                raw_title = re.sub(r"https?://doi\.org/\S+$", "", raw_title, flags=re.I)
            title, journal = _text(raw_title, 900), _text(row.get("journal"), 220)
            if not title or not journal:
                continue
            previous = by_id.get(pmid, {})
            if pmid in notices and not notice:
                continue
            priority = row.get("clinical_priority")
            rank = (priority.get("kind") if isinstance(priority, dict)
                    and type(priority.get("version")) is int and priority["version"] == 1 else "")
            kind = "notice" if notice else _kind(title, types, rank)
            facts = row.get("pubmed_facts")
            design = str(facts.get("design") or "") if isinstance(facts, dict) else ""
            if kind == "rct" and (rank == "secondary" or re.search(
                r"^[^.\n]{0,100}\b(?:secondary|subgroup|post[ -]?hoc|exploratory|ancillary)"
                r"(?: \w+){0,2} analys[ei]s\b", design, re.I
            )):
                kind = "other"
            pmc = row.get("verified_pmc")
            free = (f"https://pmc.ncbi.nlm.nih.gov/articles/{pmc}/" if not notice
                    and isinstance(pmc, str) and re.fullmatch(r"PMC[1-9][0-9]{0,10}", pmc) else "")
            votes = row.get("curated_by")
            labels = sorted({v for v in votes if isinstance(v, str) and
                             v in {"CCR", "ESICM", "SSAI", "EAST", "TBL"}}) if isinstance(votes, list) else []
            by_id[pmid] = {
                "id": pmid, "title": title, "journal": journal,
                "date": _publication_date(row.get("published_at"), added),
                "added": previous.get("added", added), "doi": doi or previous.get("doi", ""),
                "kind": kind, "areas": classify_areas(title),
                "top": (not notice and row.get("top_pick") is True
                        and rank in {"guidance", "major_trial", "synthesis", "trial", "clinical"}),
                **({"mentions": labels} if labels and not notice else {}),
                "free": free, **({"related": related} if related else {}),
            }
    # A separately published notice may follow its original months later. Resolve
    # links across all runs before emitting anything, including DOI aliases.
    blocked_dois.update(by_id[p]["doi"] for p in superseded | notices if p in by_id and by_id[p]["doi"])
    papers, seen = [], set()
    for entry in sorted(by_id.values(), key=lambda p: (p["added"], p["id"]), reverse=True):
        doi = entry["doi"]
        if entry["id"] in superseded or (entry["kind"] != "notice" and
                                          (entry["id"] in notices or doi in blocked_dois)):
            continue
        if doi and doi in seen:
            continue
        seen.add(doi)
        papers.append(entry)
    if not papers:
        raise ValueError("No eligible papers for export")
    # Carry identifiers even when a notice itself has no safe public title.
    blocked = sorted((superseded | notices) - {""})
    return {"version": 1, "asOf": as_of, "papers": papers,
            **({"blockedPmids": blocked} if blocked else {}),
            **({"blockedDois": sorted(blocked_dois)} if blocked_dois else {})}


def export(source: Path, output: Path) -> None:
    if source.resolve() == output.resolve() or output.resolve().is_relative_to((ROOT / "state").resolve()):
        raise ValueError("Refusing to overwrite state")
    archive = build_archive(json.loads(source.read_text(encoding="utf-8")))
    output.parent.mkdir(parents=True, exist_ok=True)
    tmp = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent, delete=False)
    path = Path(tmp.name)
    try:
        with tmp:
            json.dump(archive, tmp, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            tmp.write("\n")
        path.replace(output)
    finally:
        path.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    export(SOURCE, args.output)
