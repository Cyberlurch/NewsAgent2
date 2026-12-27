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
    "cns": r"neuro(?:log|surg|crit|protect|intens|cogn|imag|monitor|modulat)\w*|brain|intracranial|"
           r"cerebr\w*|stroke|cns|coma|seizure\w*|epilep\w*|eeg|electroencephalo\w*|deliri\w*|"
           r"encephal\w*|(?:analgo)?sedati\w*|pain|analgesi\w*|cognitive dysfunction|awakening|"
           r"fibromyalgia|spinal cord stimula\w*|intrathecal (?:morphine|drug)|narcolepsy|multiple sclerosis",
    "resp": r"respirat\w*|ventilat\w*|acute lung injury|lung protect\w*|asthma|copd|bronch(?:i|oscop)\w*|"
            r"dyspn\w*|cystic fibrosis|lung (?:fibrosis|disease|function\w*|transplant\w*|ultras\w*|mechanics)|"
            r"ild|interstitial lung|emphysema|atelectas\w*|osa|sleep apn\w*|pulmonary|ards|ecmo|"
            r"oxygen\w*|hypox\w*|hypercapni\w*|weaning|peep|hfno|hfnc|cpap|bipap|niv|"
            r"(?:re)?intubat\w*|extubat\w*|tracheostom\w*|pneumoni\w*|prone positioning|breathing|"
            r"(?:video)?laryngoscop\w*|airway\w*|supraglottic|oropharyngeal leak|capnograph\w*",
    "circ": r"circulat(?:ion|ory)|h(?:ae|e)modynamic\w*|shock|vasopress\w*|vasoactive|inotrop\w*|"
            r"nor(?:adrenaline|epinephrine)|cardiac arrest|resuscitat\w*|cpr|ecpr|ohca|ihca|hypotensi\w*|"
            r"blood pressure|mean arterial pressure|cardiac (?:output|index)|fluid therap\w*|fluid balance|"
            r"fluid management|atrial fibrillation|heart failure|myocardial|echocardiogra\w*|ecmo|"
            r"extracorporeal membrane oxygenation|venous excess ultrasound|pulse wave analysis|"
            r"defibrillat\w*|cardioversion|asystole|pulseless|stemi|coronary|cardiomyopath\w*|"
            r"aortic valve|arterial hypertension|pulmonary embol\w*|syncope|vexus|pci",
    "renal": r"renal|kidney\w*|dialys\w*|(?:hae|he)modialys\w*|(?:hae|he)mofiltrat\w*|crrt|ckrt|rrt|aki|"
             r"cvvh\w*|krt|citrate anticoagulation|metabolic acidos\w*|acid base|(?:hyper|hypo)(?:kal|natr)\w*|"
             r"(?:hae|he)mo(?:adsor|perfus)\w*|blood purification|ultrafiltrat\w*",
    "nutrition": r"nutrit\w*|malnutrit\w*|undernutrit\w*|refeeding|feeding|caloric\w*|calorie\w*|"
                 r"protein (?:intake|dose|supplement\w*)|gastric residual\w*|fasting|gastric emptying|"
                 r"nasogastric tubes?|enteral feeding|indirect calorimetry",
    "access": r"(?:vascular|venous|intraosseous|intravenous) access|(?:venous|arterial|central|vascular|"
              r"intravenous|dialysis|intravascular|pulmonary artery) (?:line|catheter|cannul)\w*|picc\w*|cvcs?|"
              r"clabsi\w*|catheter related bloodstream|venipuncture|cannulation|intraosseous infusion",
    "ethics": r"ethic\w*|palliat\w*|end of life|goals of care|withdraw\w* of (?:care|life)|life sustaining|"
              r"advance care planning|consent|shared decision making|moral distress|do not resuscitate|"
              r"family cent(?:er|r)ed|communication (?:for|with) (?:the )?famil\w*|"
              r"limitation of (?:treatment|care)|medical futility",
    "donation": r"organ (?:donat\w*|donors?|procurement|preservation)|brain death|death by neurologic\w*|"
                r"donation after|(?:deceased|brain dead) donors?|donor (?:management|cent(?:er|re) icu)|dcd|dbd",
    "infection": r"infect\w*|sepsis|septic|tuberculosis|tb transmission|covid 19|influenza|hiv|antiretroviral|"
                 r"antibiotic\w*|antimicrobi\w*|antibacterial\w*|antifungal\w*|pneumoni\w*|bacter(?:ae|e)mia|"
                 r"candid(?:ae|e)mia|piperacillin|meropenem|rsv|virus|clabsi\w*|coagulat\w*|anticoagul\w*|"
                 r"(?:hae|he)mosta\w*|thromb\w*|transfus\w*|bleeding|h(?:ae|e)morrhag\w*|(?:anti)?platelet\w*|"
                 r"fibrinogen|tranexamic|pulmonary embol\w*",
    "nora": r"nora|non ?operating room|outside the operating|remote (?:location|site) ana?esthe\w*|"
            r"procedural sedation|endoscop\w*|interventional radiology|mri sedation|"
            r"sedation.{0,70} (?:mri|magnetic resonance imaging)|transcatheter aortic valve replacement",
    "surgery": r"urolog\w*|prostatectom\w*|cystectom\w*|nephrectom\w*|colorectal|laparo\w*|"
               r"(?:abdominal|general|gastrointestinal|bariatric|bowel|pancreatic|hepatic|liver) (?:cancer )?surg\w*|"
               r"colectom\w*|cholecystectom\w*|hernia\w*|append(?:ectom|ic)\w*|hypospadias|"
               r"pancreaticoduodenectom\w*|gastrectom\w*|o?esophagectom\w*",
    "obs": r"obstetric\w*|gynec\w*|gynaec\w*|ca?esarean|pregnan\w*|maternal|parturient\w*|hysterectom\w*|"
           r"(?:pre ?)?eclampsia|post ?partum|labou?r (?:analgesia|and delivery)|childbirth|peripartum|uterine",
    "ent": r"otolaryng\w*|otorhinolaryng\w*|tonsillectom\w*|adenoidectom\w*|ent surgery|dental|"
           r"dentistry|maxillofacial|head and neck|oral surgery|difficult (?:airway\w*|(?:tracheal )?intubation)|"
           r"cleft palate|palatine nerve|thyroidectom\w*|sinus surgery",
    "ortho": r"orthopa?edic\w*|arthroplast\w*|arthroscop\w*|fracture\w*|joint replacement|"
             r"(?:knee|shoulder|hip|spine|spinal|foot|wrist) surg\w*|regional ana?esthe\w*|neuraxial|"
             r"(?:nerve|plexus|plane|interscalene|caudal|penile|adductor canal|ankle|paravertebral|"
             r"locoregional|quadratus lumborum|infraclavicular) block(?:s|ade)?|perineural|"
             r"hallux valgus|adhesive capsulitis|osteoarthritis|regional analgesia|plane (?:analgesia|catheter\w*)",
    "transport": r"pre ?hospital|out of hospital|ambulance\w*|patient transfer\w*|interhospital|"
                 r"interfacility|(?:critical care|patient|medical|air) transport\w*|aeromedical|"
                 r"retrieval medicine|disaster\w*|mass casualt\w*|preparedness|major trauma|trauma patients|"
                 r"first responders?|icu transfer|ohca|ems|paramedic\w*",
    "paeds": r"pa?ediatric\w*|child(?:ren|hood)?|neonat\w*|infan\w*|adolescen\w*|picu|nicu|newborn\w*",
    "research": r"research (?:methods?|priorities|design|agenda)|methodolog\w*|trial design\w*|"
                r"core outcome\w*|publication bias|research integrity|reporting guidelines|consort|prisma|"
                r"meta research|meta epidemiolog\w*|bibliometric\w*|registry publication comparison|"
                r"critical care research|resuscitation education research|reporting of diagnostic accuracy|"
                r"p values to priors|trial landscape|research ethics|consent for clinical research",
    "education": r"education\w*|medical students?|residency|trainees?|curricul\w*|teaching|"
                 r"simulation based|clinical simulation|simulation training|skills training|ultrasound training|competency|"
                 r"(?:emergency|clinical|critical care|resuscitation|cpr) training|training initiative",
    "documentation": r"electronic (?:medical|health|patient) records?|clinical documentation|medical records?|"
                     r"ehrs?|clinical informatics|electronic chart\w*|coding validity|diagnostic coding|"
                     r"documented supporting diagnosis|documentation quality",
    "general-icu": r"icu\w*|intensive care|critical care|critical illness|critically ill|organ failure assessment|sofa score\w*",
    "general-op": r"ana?esthe\w*|peri ?operati\w*|(?:pre|post|intra) ?operati\w*|surgery|surgical|pacu|"
                  r"rapid sequence induction|neuromuscular (?:block|monitor)\w*|malignant hyperthermia|rocuronium|"
                  r"neostigmine|sugammadex|mivacurium|acceleromyography|prehabilitation",
    "acute": r"emergency (?:care|department\w*|medicine|medical|services?|physician\w*|room|admission|training)|"
             r"resuscitat\w*|cpr|ohca|ihca|out of hospital|pre ?hospital|cardiac arrest|paramedic\w*|trauma|ems|"
             r"first responders?|pulseless|asystole|defibrillat\w*|severe burn\w*|anaphyla\w*",
}
_PATTERNS = {key: re.compile(r"\b(?:" + expr + r")\b") for key, expr in _AREAS.items()}


def classify_areas(title: str) -> list[str]:
    terms = re.sub(r"[\W_]+", " ", title.casefold())
    # "Days alive and out of hospital" is an outcome, not the prehospital setting.
    terms = re.sub(r"\b(?:days (?:alive )?(?:and )?|time )out of hospital\b", " ", terms)
    tags = [key for key, pattern in _PATTERNS.items() if pattern.search(terms)]
    # In this clinic Kir/Uro and Gyn/Obs are distinct responsibilities.
    if "obs" in tags and "surgery" in tags and "laparoscop" in terms and not re.search(
        r"\b(?:urolog\w*|colorectal|gastrointestinal|append\w*|nephrectomy)\b", terms
    ):
        tags.remove("surgery")
    return tags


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
    # Explicit recommendations sometimes appear as Review or Journal Article
    # before indexing. A study about a guideline is not a guideline.
    if (re.search(r"\b(?:consensus on science with treatment recommendations|"
                  r"international evidence[ -]based recommendations for|consensus report from the international liaison|"
                  r"prospect guideline for|prospect\) recommendations|"
                  r"consensus recommendations(?=\.?$)|guidance from the \w+ society)\b", title, re.I)
            and not re.search(r"\b(?:adherence|appraisal|commentary|impact|survey|audit|critique|"
                              r"evaluation of|review of (?:the )?guidelines?)\b", title, re.I)):
        return "guideline"
    if (re.search(r"\b(?:clinical practice guidelines?|guidelines? (?:for|from|on)|consensus "
                  r"(?:statement|guidelines?|recommendations?))\b", title, re.I)
            and not re.search(r"\b(?:adherence|compliance|evaluation|audit|impact|survey|review|draft|"
                              r"compared|cohort|meta.analysis|randomi[sz]ed|implementation|paradox|lessons)\b", title, re.I)):
        return "guideline"
    if types & {"review", "systematic review", "meta-analysis", "network meta-analysis", "scoping review"} \
            or re.search(r"\b(?:systematic review|meta[ -]analysis|scoping review|narrative review|year in review|educational review|a (?:clinical )?review(?=\.?$))\b", title, re.I):
        return "review"
    if not re.search(r"\b(?:secondary|subgroup|post[ -]?hoc|exploratory|pooled|prespecified)(?: \w+){0,2} analys[ei]s\b|"
                     r"\b(?:sub[ -]?study|target trial|follow.up of|mendelian randomi[sz]ation|revisiting|"
                     r"re[ -]?analysis|lessons from|commentary on|trial protocol)\b", title, re.I):
        if "randomized controlled trial" in types or re.search(
            r"\brandomi[sz]ed\b.{0,65}\btrial\b|\brandomi[sz]ed[,\s-]+"
            r"(?:crossover|sham[ -]controlled feasibility|double[ -]blind(?:ed)?.{0,35})\s+study\b", title, re.I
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


def _group_titles(entries: list[dict]) -> list[dict]:
    """Group same-journal long titles for display only. Preserve every PMID.

    A journal can index correspondence under the full original title and a
    different DOI. Do not equate citations or transfer evidence, votes, or
    free links between them. Preserve punctuation, doses and part numbers.
    """
    groups = {}
    result = []
    for row in sorted(entries, key=lambda x: (x["added"], x["id"])):
        title = row["title"]
        compact = re.sub(r"(?<=[a-z])[‐‑-](?=[a-z])", "", title.casefold())
        if (row["kind"] == "notice" or not row["date"] or len(title.split()) < 12
                or len(compact) < 90 or row["top"] or row["free"] or row.get("mentions")):
            result.append(row)
            continue
        key = (row["journal"].casefold(), row["date"][:4], row["kind"], compact)
        if key in groups:
            groups[key].setdefault("related", []).append(row["id"])
        else:
            groups[key] = row
            result.append(row)
    return list(reversed(result))


def build_archive(store: dict) -> dict:
    by_id, superseded, notices, blocked_dois = {}, set(), set(), set()
    aliases = {}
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
            if doi:
                aliases.setdefault(pmid, set()).add(doi)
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
    for pmid in superseded | notices:
        blocked_dois.update(aliases.get(pmid, ()))
    papers, seen = [], set()
    for entry in sorted(by_id.values(), key=lambda p: (p["added"], p["id"]), reverse=True):
        doi = entry["doi"]
        if entry["id"] in superseded:
            continue
        if entry["kind"] != "notice" and (entry["id"] in notices or doi in blocked_dois):
            continue
        # Generic correction titles can contain only the journal and page.
        # Route alerts to the same clinical teams as the affected paper.
        if entry["kind"] == "notice":
            tags = set(entry["areas"])
            for related_id in entry.get("related", []):
                tags.update(by_id.get(related_id, {}).get("areas", []))
            entry["areas"] = [tag for tag in _AREAS if tag in tags]
        if doi and doi in seen:
            continue
        seen.add(doi)
        papers.append(entry)
    papers = _group_titles(papers)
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
