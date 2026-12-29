"""Editorial prompts shared by the reader and Cybermed email. No I/O or model calls."""
from __future__ import annotations

from datetime import date, timedelta
import re

PRACTICE_LABELS = {
    "trial": "Review the evidence", "guidance": "Check the protocol",
    "review": "Compare the evidence", "context": "For discussion",
}

# These pairs were checked individually. A matching topic alone is never sufficient.
PRIOR_GUIDANCE = {
    "43198583": ("39374347", "WHO influenza guidance (2024)"),
    "42873070": ("41535952", "ICU renal replacement guidance (2026)"),
    "43078115": ("41869847", "Surviving Sepsis Campaign, adults (2026)"),
    "43167983": ("37326646", "ESICM ARDS guidance (2023)"),
    "42956771": ("36661420", "PALICC-2 (2023)"),
}

# Stable publication ID -> discussion lens, rationale, question, meeting prompt.
# The actual finding is always displayed with its source, never reconstructed here.
_CARDS = {
    "43198583": ("trial",
        "The mortality signal warrants reviewing ICU guidance specifically for patients already receiving organ support.",
        "Does oseltamivir improve survival in severe influenza requiring organ support?",
        "How should the stopping rule and the timing of treatment affect our reading of the earlier WHO guidance?"),
    "42873070": ("trial",
        "The trial stopped early and did not establish noninferiority, so the two starting strategies cannot be assumed interchangeable.",
        "Can intermittent dialysis replace continuous therapy as initial treatment for severe acute kidney injury?",
        "What difference in major kidney events would we accept, and how does that compare with the trial margin?"),
    "43078115": ("trial",
        "A nonsignificant mortality comparison does not establish that the two fluids are equivalent.",
        "Does crystalloid choice affect survival in septic shock?",
        "Does our threshold for a clinically important mortality difference fall inside the confidence interval?"),
    "43167983": ("trial",
        "The mortality result applies to this PEEP protocol and comparator, leaving other uses of EIT unresolved.",
        "Should electrical impedance tomography guide PEEP selection in ARDS?",
        "How closely does our current PEEP strategy resemble the control arm?"),
    "42956771": ("trial",
        "Early closure limits how precisely we can estimate the effect on ventilator-free days.",
        "Do prone positioning or high-frequency oscillation increase ventilator-free days in paediatric ARDS?",
        "What size of benefit or harm remains plausible after recruitment stopped early?"),
    "43202389": ("guidance",
        "The conditional recommendations make bedside feasibility central to a review of ventilator assessments.",
        "How should we assess breathlessness in a ventilated patient who cannot speak?",
        "Which observations can our team record consistently, and how certain is the evidence behind each?"),
    "43191224": ("guidance",
        "A review of ECMO referral criteria needs to account for selection bias in the underlying observational evidence.",
        "Which trauma patients with severe ARDS warrant discussion with an ECMO centre?",
        "Which features of the referral population differ from those in our trauma service?"),
    "WHO-9789240127418": ("guidance",
        "Differences in available monitoring and staffing may alter which recommendations are transferable.",
        "How do the first 48 hours of sepsis care differ across settings?",
        "Which steps in our pathway depend on resources assumed by the guideline?"),
    "43132082": ("trial",
        "A combined outcome of persistent pain or death leaves the separate pain effect to be examined.",
        "Does perioperative ketamine prevent persistent postsurgical pain?",
        "How much did each component contribute to the primary outcome?"),
    "43001740": ("context",
        "Selection for helicopter treatment could explain part of the observed survival difference.",
        "How much of the observed survival difference can be attributed to prehospital ECPR?",
        "How might age limits, response times and patient selection affect a local comparison?"),
    "43076208": ("trial",
        "Review actual fluid volumes in each group before applying this prehospital comparison to a hospital protocol.",
        "Does a liberal fluid strategy before arrival improve survival in suspected sepsis?",
        "How large was the difference in delivered volume, and how soon did hospital treatment begin?"),
    "42872958": ("trial",
        "A mortality comparison alone cannot settle questions about recovery or the practicalities of sedation.",
        "Does isoflurane change hospital survival compared with intravenous sedation?",
        "Which outcomes besides mortality matter to the ventilated patients we treat?"),
    "43181837": ("review",
        "Consent for donation and participation in research are distinct questions for a local policy review.",
        "Does permission to donate cover interventions undertaken for research?",
        "Where does our donation pathway explicitly address participation in a study?"),
    "42584898": ("trial",
        "Days alive at home capture a different outcome from immediate recovery after anaesthesia.",
        "Does anaesthetic technique affect time at home after major noncardiac surgery?",
        "Would our discharge arrangements materially affect this outcome in older adults?"),
    "42371750": ("guidance",
        "The suggested support strategy depends on how reintubation risk is classified.",
        "How should risk guide the choice of respiratory support after extubation?",
        "How reproducibly would two colleagues classify the same patient before extubation?"),
    "42365349": ("review",
        "Discharge outcomes leave the optimal protein target during later recovery uncertain.",
        "When might higher protein delivery affect recovery after critical illness?",
        "Which phase of illness did the trials cover, and when do we reassess nutritional goals?"),
    "42217356": ("review",
        "Indirect evidence makes the source of each step in our arterial line checklist worth tracing.",
        "How well supported are our arterial catheter care routines?",
        "Which steps rely on direct evidence from arterial lines?"),
    "42128454": ("trial",
        "The composite outcome and transfusion alone support different levels of certainty about clinical benefit.",
        "What outcome does tranexamic acid affect at caesarean delivery for placenta previa?",
        "Would the composite endpoint or transfusion alone drive a protocol review?"),
    "42129846": ("guidance",
        "The monitoring proposals reflect expert consensus, so the basis for local thresholds merits review.",
        "How do we recognise metabolic complications during citrate anticoagulation?",
        "Which monitoring steps in our CRRT protocol rely on consensus alone?"),
    "41869847": ("guidance",
        "The conditional wording matters when reviewing delays in starting vasopressors through peripheral access.",
        "How does vascular access affect time to vasopressor initiation in adult septic shock?",
        "Which patients does the conditional recommendation address, and how do we document delays?"),
    "41869844": ("guidance",
        "Reassessment after each bolus is a concrete point to compare with the paediatric sepsis pathway.",
        "How is the response to a fluid bolus assessed in paediatric sepsis?",
        "What evidence of reassessment would we expect to find in the chart?"),
    "41535952": ("guidance",
        "The low certainty around modality choice makes the patient population and haemodynamic context important.",
        "How should haemodynamic instability inform the choice of renal replacement modality?",
        "Which recommendations predate newer trials, and where might their populations differ?"),
}

_GENERIC = {
    "trial": ("Compare the primary outcome and its uncertainty with the smallest benefit that would justify changing practice.",
              "Would the primary outcome justify changing our current approach?",
              "What difference would matter locally, and does the confidence interval exclude it?"),
    "guidance": ("Compare the original recommendation, its strength and its target population with the local protocol.",
                 "Where does this guidance differ from our current protocol?",
                 "Which recommendation is most relevant to our patients, and what is its stated strength?"),
    "review": ("Check whether the included populations and comparators reflect the decision we face locally.",
               "Does the evidence synthesis address our most common clinical decision?",
               "Which differences between the included studies most affect applicability?"),
    "context": ("The available summary alone cannot establish that changing practice would improve outcomes.",
                "Which clinical decision, if any, can this paper inform?",
                "What competing explanation could account for the reported finding?"),
}
_SKIP = re.compile(r"\b(?:retract(?:ion|ed)|erratum|corrigendum|correction|withdrawn|expression of concern|"
                   r"study protocol|trial protocol|editorial|commentary|reply to|letter to the editor)\b", re.I)


def has_specific_question(pmid):
    """Distinguish a reviewed paper-specific question from a general study prompt."""
    return pmid in _CARDS


def practice_code(p):
    """Classify a selected paper's discussion lens, never its strength of evidence."""
    uid = p.get("id", "")
    title = str(p.get("title", ""))
    kind = p.get("kind")
    if (not isinstance(uid, str) or not re.fullmatch(r"[1-9][0-9]{0,9}|WHO-9789240127418", uid)
            or kind == "notice" or _SKIP.search(title) or p.get("limited")):
        return ""
    if uid in _CARDS:
        return _CARDS[uid][0]
    if kind in {"guideline", "consensus"}:
        return "guidance"
    if kind == "review" or re.search(r"\b(?:systematic review|meta[ -]analysis|scoping review)\b", title, re.I):
        return "review"
    if re.search(r"\b(?:subgroup|post[ -]hoc|secondary analysis|pilot|feasibility)\b", title, re.I):
        return "context"
    if kind == "rct" or re.search(r"\brandomi[sz]ed\b.{0,60}\btrial\b", title, re.I):
        return "trial"
    if not kind and re.search(r"\b(?:clinical practice guideline|consensus statement)s?\b", title, re.I) \
            and not re.search(r"\b(?:adherence|audit|survey|evaluation|appraisal|draft)\b", title, re.I):
        return "guidance"
    return "context"


def practice_review(p):
    code = practice_code(p)
    if not code:
        return {}
    if p["id"] in _CARDS:
        why = _CARDS[p["id"]][1]
    elif re.search(r"\bnon[ -]?inferiority\b", p.get("title", ""), re.I):
        why = "Compare the prespecified noninferiority margin with the largest loss of benefit our patients would accept."
    elif re.search(r"\b(?:observational|retrospective|cohort|registry)\b", p.get("title", ""), re.I):
        why = "Differences between groups could account for the association even after statistical adjustment."
    elif re.search(r"\b(?:pilot|feasibility)\b", p.get("title", ""), re.I):
        why = "Evidence of feasibility alone cannot establish a clinical benefit."
    else:
        why = _GENERIC[code][0]
    return {"code": code, "why": why}


def club_prompts(p, blocked=()):
    review = practice_review(p)
    if not review:
        return {}
    uid, code = p["id"], review["code"]
    question, discussion = _CARDS[uid][2:] if uid in _CARDS else _GENERIC[code][1:]
    prior = PRIOR_GUIDANCE.get(uid, ("", ""))[0]
    if prior and prior in blocked:
        prior = ""
    if uid == "43198583" and not prior:
        discussion = "How might the stopping rule and timing of treatment affect the interpretation of this finding?"
    return {"id": uid, "question": question, "discussion": discussion, "also": prior,
            "practice": code, "why": review["why"]}


def _day(value):
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def weekly_club(archive, picks=(), *, as_of=None):
    """One feature per ISO week. Stable on the prior closed week, then rotate older material."""
    today = _day(as_of or archive.get("asOf"))
    if not today:
        return {}
    monday = today - timedelta(days=today.weekday())
    rows = [*archive.get("papers", ()), *picks]
    blocked = set(archive.get("blockedPmids", ()))
    dois = {d.lower() for d in archive.get("blockedDois", ())}
    for p in rows:
        if p.get("kind") == "notice":
            blocked.update([p["id"], *p.get("related", ())])
            if p.get("doi"):
                dois.add(p["doi"].lower())
    blocked.update(p["id"] for p in rows if p.get("doi", "").lower() in dois)
    candidates = {}
    for p in rows:
        added = _day(p.get("added"))
        if (p.get("top") is not True or not added or added > today or p["id"] in blocked
                or not practice_code(p)):
            continue
        candidates[p["id"]] = p
    if not candidates:
        return {}
    recent = [p for p in candidates.values() if monday - timedelta(days=7) <= _day(p["added"]) < monday]
    # The initial release may have no previous-week highlights. Use its lead
    # until the next complete week rather than claiming a new publication date.
    if not recent:
        recent = [p for p in candidates.values() if _day(p["added"]) >= monday]
    options = sorted(recent or candidates.values(), key=lambda p: (
        p["id"] not in PRIOR_GUIDANCE, p["id"] not in _CARDS, not p.get("summary"),
        not p.get("cover"), -_day(p["added"]).toordinal(), p["id"]))
    selected = options[0] if recent else options[(monday.toordinal() // 7) % len(options)]
    week = today.isocalendar()
    return {**club_prompts(selected, blocked), "week": f"{week.year}-W{week.week:02d}",
            "context": "current" if recent else "archive"}
