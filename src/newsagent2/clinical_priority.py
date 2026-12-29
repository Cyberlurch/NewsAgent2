"""Ordering of eligible Cybermed papers. No model calls, new evidence or inferred benefit."""
from __future__ import annotations

import re
from collections import Counter

from .curated_sources import independent_mentions
from .paper_delivery import is_source_notice
from .pubmed_facts import build_pubmed_facts

_COMMENT = {"news", "letter", "comment", "editorial", "commentary", "published erratum"}
_GUIDELINE = {"practice guideline", "guideline", "consensus development conference",
              "consensus development conference, nih", "consensus statement"}
_REGIONAL = re.compile(
    r"\b(?:regional ana?esthe\w*|neuraxial|epidural|spinal (?:or general )?ana?esthe\w*|"
    r"adductor canal|fascia iliaca|perineural (?:catheters?|dexmedetomidine)|"
    r"(?:nerve(?: group)?|plexus|plane|interscalene|infraclavicular|paravertebral|quadratus lumborum|"
    r"locoregional|femoral triangle|ipack|penile|ankle|peng|tap)[- ](?:blocks?|blockade))\b", re.I)
_SECONDARY = re.compile(r"\b(?:(?:secondary|post[- ]?hoc|subgroup|exploratory|ancillary|"
                        r"retrospective|randomi[sz]ation[- ]anchored) analys(?:is|es)|target[- ]trial emulation|"
                        r"meta[- ]research study|methodolog(?:ic|ical) survey|sub[- ]study)\b", re.I)
_COMMENT_TITLE = re.compile(r"\b(?:editorial|commentary|letter to the editor|reply to|comment on|"
                            r"correspondence|erratum|corrigendum|correction to|retraction of)\b", re.I)
_CLINICAL_ENDPOINT = re.compile(
    r"\b(?:mortalit\w*|survival|deaths?|died|delirium|complications?|intubat\w*|organ support|"
    r"ventilator[- ]free|kidney replacement|renal replacement|days (?:at home|alive)|"
    r"functional (?:status|outcome)|quality of life|disability|major bleeding|cardiac arrest|"
    r"chronic post[- ]?(?:surgical|thoracotomy) pain|acute kidney injury|aki|"
    r"ventilator[- ]associated pneumonia|vap|hypotension|surgical site infection)\b", re.I)
_LEVEL = {"guidance": 4, "major_trial": 3, "synthesis": 2, "trial": 2,
          "clinical": 1, "other": 0, "regional": -1, "secondary": -1, "small": -2, "comment": -3}


def _types(item: dict) -> set[str]:
    return {str(t).strip().lower() for t in item.get("publication_types") or []}


def guidance(item: dict) -> bool:
    """A guideline mention in an abstract or automatically derived tag is insufficient."""
    types = _types(item)
    title = str(item.get("title") or "")
    if types & _COMMENT or _COMMENT_TITLE.search(title) or is_source_notice(item):
        return False
    if re.search(r"\b(?:draft|withdrawn|superseded|protocol for|development protocol|gap between|methodology series)\b", title, re.I):
        return False
    if types & _GUIDELINE:
        return True
    if types & {"observational study", "randomized controlled trial", "clinical trial", "clinical trial protocol"}:
        return False
    if re.search(r"\b(?:adherence|compliance|survey|audit|impact|implement(?:ing|ation of|ation study)|appraisal|comparison|"
                 r"review|evaluation|evaluating|uptake|protocol|draft|concordance|knowledge)\b", title, re.I):
        return False
    # A guideline can also be indexed as a synthesis. Require an explicit
    # document name and evidence that this panel issued the recommendations.
    abstract = str(item.get("abstract") or item.get("text") or "")[:6000]
    if types & {"systematic review", "meta-analysis"}:
        return bool(re.search(r"\b(?:consensus statement|clinical practice guideline)\b", title, re.I)
                    and re.search(r"\b(?:we|(?:the|our) (?:panel|task force|group)) "
                                  r"(?:recommend|suggest|endorse|issued|developed|agreed)\b", abstract, re.I))
    # Some society publications enter PubMed before their final article type.
    return bool(re.search(r"\b(?:clinical practice guidelines?|international guidelines?|"
                          r"guidelines? (?:for|on|from)|practice advisory|(?:clinical|evidence-based) recommendations|"
                          r"consensus (?:statement|recommendations?|guidelines?|on science with treatment recommendations))\b",
                          title, re.I)
                and re.search(r"\b(?:recommend\w*|suggest\w*|consensus|task force|guideline panel)\b",
                              abstract, re.I))


def secondary_analysis(item: dict) -> bool:
    # Parent RCTs are often in the title even when the publication is a
    # secondary analysis. Use explicit methods, never a background citation.
    abstract = str(item.get("abstract") or item.get("text") or "")
    return bool(_SECONDARY.search(str(item.get("title") or "")) or re.search(
        r"\b(?:methods?|design|population)\s*:\s*[^.\n]{0,100}\b(?:secondary|post[- ]?hoc|subgroup|"
        r"ancillary|exploratory) analys(?:is|es)\b", abstract, re.I))


def primary_trial(item: dict) -> bool:
    """An explicit source design can precede indexing. Generic tags cannot."""
    types = _types(item)
    title = str(item.get("title") or "")
    abstract = str(item.get("abstract") or item.get("text") or "")[:6000]
    if (types & (_COMMENT | _GUIDELINE | {"clinical trial protocol", "observational study", "review",
                                         "systematic review", "meta-analysis"})
            or _COMMENT_TITLE.search(title) or secondary_analysis(item)
            or re.search(r"\b(?:review|meta[- ]analysis|trial protocol|analysis plan|cohort)\b", title, re.I)):
        return False
    if "randomized controlled trial" in types:
        return True
    # Require concordance between title and source text, or the authors'
    # explicit design in the methods. An RCT in the references is not enough.
    if (re.search(r"\brandomi[sz]ed\b[^.]{0,60}\btrial\b", title, re.I)
            and re.search(r"\brandomi[sz]ed\b", abstract, re.I)):
        return True
    return bool(re.search(r"\b(?:methods?|design)\s*:\s*(?:we (?:conducted|performed)|this was|"
                          r"in this|we undertook)[^.\n]{0,100}\brandomi[sz]ed\b[^.\n]{0,45}\btrial\b",
                          abstract, re.I))


def sample_hint(hay: str) -> int:
    """Coarse ordering signal only. Never publish as an analysed denominator."""
    # Discount labelled background, decimal values, ratios and doses.
    # An unlabelled subgroup count may still be ambiguous.
    body = "\n".join(line for line in hay.splitlines()
                     if not re.search(r" / (?:background|objectives|conclusions):", line))
    count = r"(?<![\d.,/])(\d{1,3}(?:,\d{3}){1,2}|\d{1,7})(?![\d.,/]\d)"
    noun = r"(?:patients|participants|adults|children|neonates|infants|subjects|people)"
    for pattern in (
        r"\b(?:randomi[sz]ed|enrolled|recruited|included|assigned|a total of)\s+" + count + r"\s+" + noun + r"\b",
        count + r"\s+(?:" + noun + r"\s+)?were (?:randomi[sz]ed|enrolled|included|(?:randomly )?assigned)\b",
        count + r"\s+" + noun + r"\b",
        r"\b(?:total\s+)?n\s*[=:]\s*" + count + r"(?=[\s;)\]]|$)",
    ):
        if match := re.search(pattern, body, re.I):
            return int(match[1].replace(",", ""))
    return 0


def classify(item: dict, hay: str) -> dict:
    """Use only the original article and bounded independent curation signals."""
    title = str(item.get("title") or "")
    types = _types(item)
    context = item.get("clinical_context") or {}
    track = context.get("track")
    flags = item.get("cybermed_domain_flags") or {}
    acute = (re.search(r"\b(?:prehospital|pre-hospital|out-of-hospital|ems|emergency department|"
                       r"mass casualty|paramedic\w*)\b", title, re.I)
             or (flags.get("emergency_resus") and not flags.get("icu_ccm")))
    domain = ("acute" if acute else "icu" if track == "Critical Care" else
              "perioperative" if track == "Anaesthesiology" else "other")
    basis = item.get("evidence_strength_label_basis")
    n = sample_hint(hay)
    randomized = primary_trial(item)
    study = "\n".join(line for line in hay.splitlines() if not re.search(
        r" / (?:background|conclusions|limitations|objectives):", line, re.I))
    multicentre = "multicenter study" in types or re.search(r"\bmulti[- ]?cent(?:er|re)\b", study, re.I)
    # Incidental adverse events and secondary endpoints do not make a trial
    # of a surrogate marker a major clinical trial. Keep unknowns reviewable.
    endpoint = build_pubmed_facts(item).primary_endpoint if randomized else ""
    endpoints = re.split(r"\bsecondary\b", endpoint, flags=re.I)[0] or study
    regional = _REGIONAL.search(title) and domain != "icu"
    if types & _COMMENT or _COMMENT_TITLE.search(title) or is_source_notice(item):
        kind = "comment"
    elif domain == "other" or item.get("evidence_strength_label") not in {"A", "B", "C"}:
        kind = "other"
    elif guidance(item):
        kind = "guidance"
    elif secondary_analysis(item):
        kind = "secondary"
    elif (types & {"meta-analysis", "systematic review"}
          or re.search(r"\b(?:systematic review|meta[- ]analysis)\b", title, re.I)):
        kind = "regional" if regional else "synthesis"
    elif re.search(r"\b(?:pilot|feasibility|proof[- ]of[- ]concept)\b", title, re.I) or 0 < n < 100:
        kind = "small"
    elif (randomized and basis == "randomized_trial_clinical" and (n >= 500 or multicentre)
          and _CLINICAL_ENDPOINT.search(endpoints)):
        kind = "major_trial"
    elif regional:
        kind = "regional"
    elif randomized and basis == "randomized_trial_clinical":
        kind = "trial"
    else:
        kind = "clinical"
    mentions = max(0, min(2, independent_mentions(item))) if _LEVEL[kind] > 0 else 0
    return {"version": 1, "kind": kind, "domain": domain, "mentions": mentions}


def priority_key(item: dict) -> tuple[int, int, int]:
    """Descending sort. Keep legacy digests neutral without retrospective reclassification."""
    hint = item.get("clinical_priority")
    if not isinstance(hint, dict) or hint.get("version") != 1:
        return (0, 0, 0)
    level = _LEVEL.get(str(hint.get("kind")), 0)
    # Older snapshots can predate the distinction between an RCT and
    # a retrospective analysis of it, or a guideline and its appraisal.
    if hint.get("kind") in {"major_trial", "trial"} and secondary_analysis(item):
        return (-1, 0, 0)
    if hint.get("kind") == "guidance" and re.search(
            r"\b(?:gap between|methodology series)\b", str(item.get("title") or ""), re.I):
        return (0, 0, 0)
    mentions = hint.get("mentions")
    return (level, int(level > 0 and hint.get("domain") == "icu"),
            mentions if level > 0 and type(mentions) is int and 0 <= mentions <= 2 else 0)


def balanced_order(ranked: list[dict]) -> list[dict]:
    """Within a priority band take two ICU papers per one from each other field.

    Keep the order supplied within fields. This is a soft preference, never
    a minimum quota. No item is removed or silently marked as processed.
    """
    seen = Counter()
    decorated = []
    for index, item in enumerate(ranked):
        level, icu, _ = priority_key(item)
        domain = (item["clinical_priority"].get("domain") if level > 0 else "other")
        key = level, str(domain)
        round_no = seen[key] // (2 if icu else 1)
        seen[key] += 1
        decorated.append((-level, round_no, index))
    return [ranked[index] for _, _, index in sorted(decorated)]
