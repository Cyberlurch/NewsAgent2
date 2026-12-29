"""Clinical selection from stored editions, without inferring new evidence grades."""
from __future__ import annotations

from collections import Counter
import re

from .clinical_editorial import is_study_plan
from .clinical_priority import guidance, primary_trial, priority_key, secondary_analysis
from .paper_delivery import is_source_notice
from .pubmed_presentation import placeholder_finding, reader_bottom_line


def _level(row):
    """Compare older and newer records using the same explicit design signals.

    Historical snapshots often have no priority annotation. A design in a
    title can inform ordering, never supply a sample size or a new star.
    """
    title = str(row.get("title") or "")
    level = priority_key(row)[0]
    if level < 0 or secondary_analysis(row):
        return -1
    if guidance(row) or (not level and re.search(
            r"\b(?:official .*?clinical practice guideline|clinical practice guideline[s]? (?:for|on)|"
            r"consensus statement (?:on|for))\b", title, re.I)
            and not re.search(r"\b(?:adherence|appraisal|comparison|survey|review|audit|gap|methodology)\b", title, re.I)):
        return 4
    if level:
        return level
    if primary_trial(row) or re.search(
            r"\b(?:randomi[sz]ed,? (?:(?:controlled|clinical|strategy|multicent(?:er|re)),? ){0,3}trial|meta[- ]analysis|systematic review)\b", title, re.I):
        return 2
    return 1


def _icu(row):
    context = row.get("clinical_context") or {}
    if context.get("track") in {"Critical Care", "Anaesthesiology"}:
        return context["track"] == "Critical Care"
    return bool(priority_key(row)[1] or re.search(
        r"\b(?:icu|ards|sepsis|septic shock|intensive care|critical(?:ly ill| care)|"
        r"mechanical(?:ly)? ventilat\w*|resuscitation|cardiac arrest)\b", str(row.get("title") or ""), re.I))


def _metric(row, name):
    v = row.get(name)
    return v if type(v) in (float, int) and 1 <= v <= 5 else 0


def has_finding(row):
    return bool((row.get("bottom_line") or row.get("pubmed_facts")) and
                not placeholder_finding(reader_bottom_line(row)))


def rank_review_papers(items, *, per_period):
    """Prefer a spread across comparable weeks or quarters, then fill by merit.

    No compulsory slot for any period. A weak, secondary or unsupported
    paper cannot displace a substantive primary result for calendar balance.
    """
    scored = []
    for row in items:
        if is_source_notice(row) or is_study_plan(row) or not str(row.get("title") or "").strip():
            continue
        level = _level(row)
        band = (has_finding(row), level > 0 and str(row.get("text_confidence_label")).lower() != "low")
        merit = (level, _icu(row), priority_key(row)[2],
                 _metric(row, "clinical_relevance_1_5"), _metric(row, "practice_change_potential_1_5"),
                 {"A": 5, "B": 4, "C": 3, "D": 2, "E": 1}.get(row.get("evidence_strength_label"), 0),
                 bool(row.get("top_pick")), bool(row.get("deep_dive_candidate")))
        scored.append((band, merit, row))
    seen = Counter()
    ordered = []
    for band, merit, row in sorted(scored, key=lambda x: x[:2], reverse=True):
        group = (band, row.get("_review_period"))
        wave = seen[group] // per_period
        seen[group] += 1
        ordered.append((band, -wave, merit, row))
    return [entry[-1] for entry in sorted(ordered, key=lambda x: x[:3], reverse=True)]


def review_commentary(rows, papers, limit=3):
    """Prefer a direct discussion of a selected original to a generic roundup."""
    from .foamed_sources import balanced_foamed
    from .paper_delivery import normalize_doi

    ids = {("pmid", str(p["pmid"])) for p in papers if p.get("pmid")}
    ids.update(("doi", normalize_doi(p["doi"])) for p in papers if p.get("doi"))

    def key(row):
        refs = {(r.get("kind"), str(r.get("value", "")).lower()) for r in row.get("primary_references") or []
                if isinstance(r, dict) and r.get("value")}
        clinical_title = bool(re.search(
            r"\b(?:icu|critical care|mechanical ventilation|ards|sepsis|shock|renal replacement|"
            r"resuscitation|vasopressor\w*|heart failure|rv failure|intubation|transfusion)\b",
            str(row.get("title") or ""), re.I))
        return (bool(refs & ids), clinical_title, bool(refs), _icu(row), _metric(row, "clinical_usefulness_1_5"),
                _metric(row, "practice_relevance_1_5"))

    useful = [r for r in rows if r.get("bottom_line") and r.get("url") and not is_source_notice(r)
              and str(r.get("text_confidence_label")).lower() != "low"
              and not re.fullmatch(r"(?:paper of the day|journal (?:feed|watch)(?: weekly wrap-up)?|hot trials|guidelines)",
                                   str(r.get("title") or "").strip(), re.I)]
    return balanced_foamed(sorted(useful, key=key, reverse=True), limit)


def review_results(detail, facts):
    """Recover a complete hospital mortality comparison from the same saved result.

    Some earlier excerpts split 'had died' away from 'hospital mortality'.
    Copy the intact group comparison only, retaining the interval. Never use
    a different time point, subgroup or denominator to fill in a result.
    """
    from .pubmed_facts import sentences
    from .clinical_reader import same_publication

    results = str(detail.get("key_results") or "")
    endpoint = str(detail.get("primary_endpoint") or "")
    if (not same_publication(detail, facts.get("pmid", ""))
            or not re.match(r"^(?:The )?Primary outcome was (?:all-cause )?hospital mortality\.", endpoint, re.I)
            or re.search(r"\b(?:died|deaths?)\b|mortality.{0,60}\d+%", results, re.I)):
        return results
    matches = [
        line for line in sentences(str(facts.get("secondary_results") or ""))
        if re.match(r"At hospital discharge, \d+ of \d+ patients", line, re.I)
        and re.search(r"had died, compared with \d+ of \d+ patients", line, re.I)
        and "95% CI" in line and line.endswith(".") and line in str(facts.get("evidence") or "")
        and not re.search(r"\b(?:subgroup|post[- ]hoc|exploratory|adjusted for|only among)\b", line, re.I)
    ]
    return (matches[0] + " " + results).strip() if len(matches) == 1 else results
