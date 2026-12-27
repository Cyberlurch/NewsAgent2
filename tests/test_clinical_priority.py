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


def test_named_blocks_and_proof_of_concept_do_not_displace_clinical_trials():
    rows = [paper("1", "Erector spinae plane blocks after cardiac surgery", "240"),
            paper("2", "Postoperative analgesia with an interscalene block", "210"),
            paper("3", "Intraoperative ventilation: a proof-of-concept trial", "192"),
            paper("4", "Perioperative neuromuscular blockade reversal"),
            paper("5", "Regional anesthesia and mortality after surgery")]
    synthesis = dict(rows[0], pmid="6", id="6", publication_types=["Systematic Review"])
    result = select(*rows, synthesis)
    labels = {p["pmid"]: p["clinical_priority"]["kind"] for p in result.overview_items}
    assert labels == {"1": "regional", "2": "regional", "3": "small",
                      "4": "major_trial", "5": "major_trial", "6": "regional"}
    assert all(not p["top_pick"] and not p["cybermed_deep_dive"]
               for p in result.overview_items if p["pmid"] in {"1", "2", "3", "6"})


def test_irrelevant_respiratory_studies_do_not_inherit_icu_from_adverse_events():
    study = paper("1", "Interventions in stable pulmonary sarcoidosis",
                  journal="The Lancet. Respiratory medicine")
    text = ("Methods: We randomized 800 outpatients in a multicentre trial. "
            "The primary outcome was mean dose at week 48.\n"
            "Results: Three patients had respiratory failure. Emergency department visits "
            "were unchanged. Mortality was low.")
    study.update(text=text, abstract=text)
    assert not select(study).overview_items
    assert not select(dict(study, journal="Chest", title="Eastern Cooperative Oncology Group "
                           "trial of ventilatory responses in lung cancer")).overview_items
    good = dict(study, title="Randomized trial in ICU patients with respiratory failure")
    chosen = select(good).overview_items[0]
    assert chosen["clinical_priority"]["domain"] == "icu"
    assert chosen["clinical_priority"]["kind"] == "trial"


def test_representation_of_cardiogenic_shock_and_perioperative_trials():
    from newsagent2.clinical_editorial import context_for
    assert context_for({"title": "Insulin therapy in cardiogenic shock"})["track"] == "Critical Care"
    assert context_for({"title": "Hemodynamic therapy during major abdominal surgery",
                        "abstract": "Results: Cardiac arrest was rare."})["track"] == "Anaesthesiology"
    assert context_for({"title": "Prevention of extubation failure"})["track"] == "Critical Care"
    assert priority.sample_hint("331 patients screened. 268 participants were randomly assigned.") == 268


def test_unstructured_consensus_requires_actual_recommendations_for_a_star():
    text = ("The panel endorsed 34 consensus statements. Key recommendations supported "
            "structured family communication and measures to reduce delirium in intensive care.")
    row = dict(guideline(), publication_types=["Journal Article"], abstract=text, text=text,
               title="Consensus statement on family participation in intensive care")
    selected = select(row).overview_items[0]
    assert selected["clinical_priority"]["kind"] == "guidance"
    assert selected["clinical_context"]["result_basis"] == "recommendation_reported"
    assert selected["top_pick"]
    text = "The expert panel endorsed 34 consensus statements for care in the ICU."
    assert not select(dict(row, text=text, abstract=text)).overview_items[0]["top_pick"]
    text = "We recommend structured assessments before surgery."
    assert priority.guidance(dict(row, publication_types=["Systematic Review"], abstract=text))
    assert not priority.guidance(dict(row, publication_types=["Systematic Review"],
                                      title="Adherence to a consensus statement in the ICU", abstract=text))


def test_meta_research_is_separate_from_clinical_synthesis():
    rec = dict(paper("1", "Discordant evidence in sepsis: a meta-research study"),
               publication_types=["Journal Article", "Meta-Analysis"])
    record = select(rec).overview_items[0]
    assert record["clinical_priority"]["kind"] == "secondary"
    assert not record["top_pick"] and not record["cybermed_deep_dive"]
