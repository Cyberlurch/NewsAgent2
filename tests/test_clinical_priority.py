"""All clinical records here are synthetic, with no external requests."""
from copy import deepcopy

from newsagent2 import clinical_priority as priority
from newsagent2.cybermed_digest_store import aggregate_cybermed_digest_inputs
from newsagent2.selector_medical import select_cybermed_pubmed_items


def paper(key, title, size="1,800", journal="JAMA"):
    text = (f"Methods: We randomized {size} patients to treatment or usual care. "
            "The primary outcome was mortality.\n"
            "Results: Mortality did not differ significantly between groups.\n"
            "Conclusions: No survival benefit was demonstrated.")
    return dict(id=key, pmid=key, source="pubmed", journal=journal, title=title,
                publication_types=["Randomized Controlled Trial"], text=text, abstract=text,
                content_source="pubmed_abstract")


def guideline():
    text = ("Population: Adult ICU patients with sepsis and respiratory failure.\n"
            "Conclusions: We conditionally suggest a structured assessment of ventilation.")
    return dict(paper("20", "ICU practice guideline for ventilation", journal="Other Journal"),
                publication_types=["Practice Guideline"], text=text, abstract=text)


def select(*rows):
    return select_cybermed_pubmed_items(list(rows), config_path="data/cybermed_selection.json")


def test_guideline_and_major_trial_precede_core_journal_niche_studies():
    rows = [paper("1", "Perioperative nerve block after surgery", "42", "Br J Anaesth"),
            paper("2", "Regional anaesthesia during surgery", "280", "Anaesthesia"),
            paper("3", "Mechanical ventilation in the ICU"),
            paper("4", "Sepsis: secondary analysis of randomized trial"), guideline()]
    original = deepcopy(rows)
    result = select(*rows)
    assert rows == original
    assert [r["pmid"] for r in result.overview_items[:2]] == ["20", "3"]
    expected = {"1": "small", "2": "regional", "3": "major_trial", "4": "secondary", "20": "guidance"}
    assert {r["pmid"]: r["clinical_priority"]["kind"] for r in result.overview_items} == expected
    assert {r["pmid"] for r in result.overview_items if r["top_pick"]} == {"20", "3"}
    assert {r["pmid"] for r in result.deep_dive_items} == {"20", "3"}


def test_patient_ventilator_guidelines_use_the_icu_track():
    from newsagent2.clinical_editorial import context_for
    for sep in (" ", "-", "–"):
        record = {"title": f"Clinical practice guideline on patient{sep}ventilator interaction",
                  "publication_types": ["Practice Guideline"], "source": "pubmed"}
        assert context_for(record)["track"] == "Critical Care"


def test_background_mentions_and_derived_tags_do_not_create_a_guideline():
    text = ("Background: Previous guidelines and expert consensus recommend ventilation.\n"
            "Methods: We reviewed the ICU registry of 850 patients with sepsis.\n"
            "Results: Observational associations with mortality were inconclusive.")
    record = dict(paper("1", "Adherence to international guidelines for sepsis"),
                  text=text, abstract=text, evidence_tags=["guideline", "practice_guideline"],
                  publication_types=["Journal Article", "Observational Study"])
    assert not priority.guidance(record)
    row = select(record).overview_items[0]
    assert row["clinical_priority"]["kind"] != "guidance"
    assert row["evidence_strength_label_basis"] == "observational_clinical"
    assert "guideline_or_consensus" not in row["reason_labels"]
    assert row["evidence_strength_score"] == 0
    assert not row["top_pick"]


def test_unindexed_guidance_requires_title_and_recommendation_support():
    rec = dict(guideline(), publication_types=["Journal Article"],
               title="International guidelines for ventilation in the ICU")
    assert priority.guidance(rec)
    assert not priority.guidance(dict(rec, text="", abstract=""))
    assert not priority.guidance(dict(rec, title="Survey of clinical practice guidelines in the ICU"))
    assert not priority.guidance(dict(rec, publication_types=["Editorial"]))
    assert not priority.guidance(dict(rec, paper_update="retraction_notice"))
    assert not select(dict(rec, title="ICU trial protocol"), dict(rec, title="Editorial", publication_types=["Editorial"])).overview_items


def test_priority_bands_balance_specialties_without_filling_to_a_quota():
    rows = [paper(str(n), "ICU ventilation for sepsis") for n in range(1, 6)]
    rows += [paper("6", "Prehospital trauma resuscitation in the emergency department"),
             paper("7", "Delirium after perioperative anesthesia")]
    chosen = select(*rows).overview_items
    assert len(chosen) == len(rows)
    assert [r["clinical_priority"]["domain"] for r in chosen[:2]] == ["icu", "icu"]
    assert {r["clinical_priority"]["domain"] for r in chosen[:4]} == {"icu", "acute", "perioperative"}
    assert sum(r["top_pick"] for r in chosen) == 3
    assert len(select(*rows[:5]).overview_items) == 5


def test_mentions_are_bounded_and_do_not_override_design_or_evidence(monkeypatch):
    monkeypatch.setattr(priority, "independent_mentions", lambda row: 25 if row.get("pmid") == "1" else 0)
    queried = paper("1", "Sepsis and ICU ventilation")
    other = paper("2", "Sepsis and ICU ventilation")
    ranked = select(other, queried, guideline()).overview_items
    assert [r["pmid"] for r in ranked] == ["20", "1", "2"]
    assert ranked[1]["clinical_priority"]["mentions"] == 2
    assert ranked[1]["evidence_strength_score"] == ranked[2]["evidence_strength_score"]
    incomplete = "Methods: Randomized trial in the ICU. Conclusions: Results will follow."
    assert not select(dict(queried, abstract=incomplete, text=incomplete)).overview_items[0]["top_pick"]
    assert not select(dict(queried, publication_types=["News"])).overview_items


def test_size_is_an_ordering_hint_not_a_claim_about_the_analysis_population():
    assert priority.sample_hint("Abstract / background: 8000 patients.\nAbstract / results: 52 were randomized.") == 52
    assert priority.sample_hint("Deaths in 30 patients. We enrolled 2,809 participants.") == 2809
    assert priority.sample_hint("RR 1.20 per 1.25 patients, 80/103 patients, 20% patients.") == 0


def test_weekly_uses_saved_priority_without_overriding_notices_or_legacy(monkeypatch):
    major, niche = select(paper("1", "ICU ventilation for sepsis"),
                          paper("2", "Regional anesthesia trial", "36")).overview_items
    major.update(published_at="2026-09-10", deep_dive_candidate=True)
    niche.update(published_at="2026-09-11", top_pick=True)
    monkeypatch.setattr(priority, "independent_mentions", lambda _: 1 / 0)
    old = {"pmid": "3", "title": "Previously stored", "source_type": "pubmed", "top_pick": True}
    notice = {"pmid": "4", "title": "Erratum", "source_type": "pubmed", "publication_types": ["Published Erratum"]}
    rows = [old, niche, notice, major]
    snapshot = deepcopy(rows)
    out = aggregate_cybermed_digest_inputs(
        [{"run_date": "2026-09-11", "items": {"pubmed": rows}}],
        pubmed_cap=1, foamed_cap=0, deep_dive_cap=1)
    assert [row["pmid"] for row in out["pubmed"]] == ["1", "4"]
    assert out["top_picks"] == ["1"]
    assert rows == snapshot
    assert priority.priority_key(old) == (0, 0, 0)
    assert priority.priority_key({"clinical_priority": None}) == (0, 0, 0)


def test_trial_before_indexing_does_not_inherit_the_background_design():
    row = paper("22", "ICU sepsis management: a cluster randomized clinical trial")
    abstract = "Background: A previous meta-analysis was inconclusive.\n" + row["abstract"]
    row.update(publication_types=["Journal Article"], abstract=abstract, text=abstract)
    selected = select(row).overview_items[0]
    assert selected["clinical_priority"]["kind"] == "major_trial"
    assert selected["evidence_strength_label_basis"] == "randomized_trial_clinical"
    assert selected["top_pick"]
    assert not priority.primary_trial(dict(row, title="ICU treatment strategies: target-trial emulation"))
    assert not priority.primary_trial(dict(row, abstract="Methods: A secondary analysis of randomized participants."))
    assert not priority.primary_trial(dict(row, title="A clinical commentary on the ICU randomized trial"))


def test_consensus_statement_and_annual_resuscitation_update():
    source = dict(guideline(), publication_types=["Journal Article", "Consensus Statement"],
                  title="Consensus on clinical implementation of respiratory support in the ICU")
    assert priority.guidance(source)
    annual = dict(source, publication_types=["Journal Article", "Review"],
                  title="Resuscitation Consensus on Science With Treatment Recommendations: "
                        "Summary from Education, Implementation, and Teams")
    assert priority.guidance(annual)
    assert not priority.guidance(dict(annual, title="Implementation of clinical practice guidelines in the ICU"))
