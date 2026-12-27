"""Offline publication-boundary tests for the metadata export."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("archive_export", Path(__file__).resolve().parents[1] /
                                              "tools/export_cybermed.py")
archive = importlib.util.module_from_spec(spec)
spec.loader.exec_module(archive)


def item(pmid, **overrides):
    return {"pmid": str(pmid), "title": "ICU care", "source_type": "pubmed", "journal": "Journal",
            "published_at": "2026-07-14 12:00:00+00:00", **overrides}


def daily(day, *rows, **overrides):
    return {"report_key": "cybermed", "cadence": "daily", "email_mode": "real",
            "qa_replay": False, "backfill_mode": False, "digest_id": f"cybermed_daily_{day}",
            "run_date": day, "items": {"pubmed": list(rows)}, **overrides}


def store(*days):
    return {"schema_version": 1, "digests": list(days)}


def project(*rows):
    return {p["id"]: p for p in archive.build_archive(store(daily("2026-07-16", *rows)))["papers"]}


class ArchiveExportTests(unittest.TestCase):
    def test_strictly_production_only_with_no_free_text_or_legacy_priority(self):
        day = "2026-07-16"
        rejected = [daily(day, item(i), **params) for i, params in enumerate([
            {"qa_replay": True}, {"backfill_mode": True}, {"email_mode": "test"},
            {"cadence": "weekly"}, {"report_key": "cyberlurch"}, {"email_mode": "none"},
            {"qa_replay": None}, {"diagnostic_summary": {"qa_replay": True}},
        ], 2)]
        record = item(1, top_pick=True, url="https://invalid.example", bottom_line="secret",
                      abstract="secret", pmcid="PMC2", recipients=["private@example.test"],
                      clinical_summary={"value": "secret"}, evidence_tags=["guideline"])
        exported = archive.build_archive(store(*rejected, daily(day, record, item(20, source_type="foamed"))))
        self.assertEqual(exported, {"version": 1, "asOf": day, "papers": [{
            "id": "1", "title": "ICU care", "journal": "Journal", "date": "2026-07-14",
            "added": day, "doi": "", "kind": "other", "areas": ["general-icu"], "top": False, "free": "",
        }]})

    def test_only_versioned_priority_and_explicit_valid_pmc(self):
        rows = project(
            item(1, verified_pmc="PMC543", top_pick=True,
                 clinical_priority={"version": 1, "kind": "major_trial"}),
            item(2, verified_pmc="PMC1/?user", top_pick=True,
                 clinical_priority={"version": True, "kind": "major_trial"}),
            item(3, verified_pmc="https://invalid.example", top_pick=False,
                 clinical_priority={"version": 1, "kind": "guidance"}),
            item(4, verified_pmc="PMC0", top_pick=True, clinical_priority={"version": 2, "kind": "trial"}),
            item(5, top_pick=True, clinical_priority={"version": 1, "kind": "small"}),
        )
        self.assertEqual(rows["1"]["free"], "https://pmc.ncbi.nlm.nih.gov/articles/PMC543/")
        self.assertEqual([k for k, row in rows.items() if row["top"]], ["1"])
        self.assertFalse(any(row["free"] for k, row in rows.items() if k != "1"))

    def test_sanitized_ids_titles_dates_and_normalization(self):
        rows = project(item(1, doi="https://doi.org/10.1234/AB%28CD%29", published_at="2026-07-01"),
                       item(2, doi="10.1234/X?token=bad", published_at="2027-01-30"),
                       item(3, published_at="2026-02-31"), item(4, published_at="2024"),
                       item(5, title="contact@example.test"), item(6, journal="&lt;script&gt;"),
                       item(7, title="See https://invalid.example"), item("٠١"), item(9, item_id="1"),
                       item(10, paper_delivery={"pmid": "1"}), item("1?leak"))
        self.assertEqual(set(rows), {"1", "2", "3", "4"})
        self.assertEqual(rows["1"]["doi"], "10.1234/ab(cd)")
        self.assertEqual(rows["2"]["doi"], "")
        self.assertEqual([rows[str(i)]["date"] for i in range(1, 5)], ["2026", "2027", "", "2024"])

    def test_same_pmid_or_doi_is_one_record_independent_of_daily_order(self):
        a = daily("2026-07-14", item(1), item(3, doi="10.1234/X"), item(4))
        b = daily("2026-07-16", item(1, title="New title"), item(2, doi="doi:10.1234/x"))
        result = archive.build_archive(store(b, a))
        self.assertEqual(result, archive.build_archive(store(a, b)))
        rows = {r["id"]: r for r in result["papers"]}
        self.assertEqual(set(rows), {"1", "2", "4"})
        self.assertEqual(rows["1"]["added"], "2026-07-14")
        self.assertEqual(rows["1"]["title"], "New title")

    def test_notices_suppress_older_originals_including_doi_aliases(self):
        for relation in ("ErratumFor", "RetractionOf", "ExpressionOfConcernFor", "CorrectedandRepublishedFrom"):
            with self.subTest(relation=relation):
                before = daily("2026-07-14", item(1, doi="10.1234/X"), item(3, doi="10.1234/x"))
                after = daily("2026-07-16", item(2, comments_corrections=[{"ref_type": relation, "pmid": "1"}],
                              verified_pmc="PMC44", top_pick=True, clinical_priority={"version": 1, "kind": "trial"}))
                result = archive.build_archive(store(after, before))["papers"]
                self.assertEqual(len(result), 1)
                self.assertEqual((result[0]["id"], result[0]["related"], result[0]["kind"]), ("2", ["1"], "notice"))
                self.assertFalse(result[0]["top"] or result[0]["free"])

    def test_suppressed_notice_still_blocks_editorial_copies(self):
        blob = archive.build_archive(store(daily(
            "2026-07-14", item(1, doi="10.1234/Abc"), item(3),
            item(2, title="contact@example.test",
                 comments_corrections=[{"ref_type": "RetractionOf", "pmid": "1"}]),
        )))
        self.assertEqual(blob["blockedPmids"], ["1", "2"])
        self.assertEqual(blob["blockedDois"], ["10.1234/abc"])
        self.assertEqual([row["id"] for row in blob["papers"]], ["3"])

    def test_secondary_design_and_resuscitation_consensus(self):
        rows = project(
            item(1, title="ICU consultations in a randomized clinical trial",
                 pubmed_facts={"design": "This is a secondary analysis of ICU consultations."}),
            item(2, title="Consensus on Science With Treatment Recommendations: Implementation and Teams",
                 publication_types=["Review"]),
            item(3, title="Randomized sepsis trial", clinical_priority={"version": 1, "kind": "secondary"}),
        )
        self.assertEqual([rows[str(i)]["kind"] for i in (1, 2, 3)], ["other", "guideline", "other"])

    def test_reverse_status_and_malformed_notice_cannot_restore_old_copy(self):
        rows = project(item(1), item(1, title="", publication_types=["Retracted Publication"]),
                       item(2, paper_delivery={"relations": [{"ref_type": "ErratumIn", "pmid": "3"}]}),
                       item(2), item(4, title="Corrigendum to a clinical trial"), item(5, title="Sedation"))
        self.assertNotIn("1", rows)
        self.assertEqual(rows["2"]["kind"], "notice")
        self.assertEqual(rows["2"]["related"], ["3"])
        self.assertEqual(rows["4"]["kind"], "notice")
        self.assertEqual(rows["5"]["kind"], "other")

    def test_protocols_secondary_analyses_and_guideline_references(self):
        rows = project(item(1, title="Sepsis: protocol for a multicentre randomized trial"),
                       item(2, publication_types=["Clinical Trial Protocol"]),
                       item(3, title="Statistical analysis plan for an ICU trial"),
                       item(4, title="Protocol for randomized trial of airway management"),
                       item(5, title="Sedation: secondary analysis of a randomized trial"),
                       item(6, title="Practice guidelines for sepsis: an adherence survey"),
                       item(7, title="Sepsis: systematic review of randomized trials"),
                       item(8, title="Sepsis: a randomized controlled trial"),
                       item(9, title="AARC clinical practice guideline on ventilation"),
                       item(10, title="Clinical trial of a feeding protocol versus usual care"))
        self.assertEqual({key: value["kind"] for key, value in rows.items()},
                         {"5": "other", "6": "other", "7": "review", "8": "rct", "9": "guideline", "10": "other"})

    def test_cross_team_classification_without_shortstring_false_matches(self):
        for title, expected in {
            "Citrate anticoagulation during CRRT in septic shock": {"renal", "infection", "circ"},
            "Nutrition and delirium in mechanically ventilated ICU patients": {"nutrition", "cns", "resp", "general-icu"},
            "Consent for organ donation after brain death": {"ethics", "donation", "cns"},
            "Prehospital paediatric patient transfer and CPR": {"transport", "acute", "paeds", "circ"},
            "Obstetric anaesthesia and central venous access": {"obs", "general-op", "access"},
            "Procedural sedation for paediatric dentistry": {"nora", "ent", "cns", "paeds"},
            "Hip fracture and colorectal surgery": {"ortho", "surgery", "general-op"},
            "Clinical documentation in training curricula for trial design": {"education", "documentation", "research"},
            "Taking stock of nutritional challenges": {"nutrition"},
            "Knowledge and participation": set(),
        }.items():
            self.assertEqual(set(archive.classify_areas(title)), expected, title)

    def test_corrected_paper_routes_generic_notice_to_affected_teams(self):
        source = item(11, title="Cystic fibrosis in young children", doi="10.1234/old")
        updated = {**source, "doi": "10.1234/new"}
        notice = item(12, title="Correction to Journal 2026, 12, 432",
                      comments_corrections=[{"ref_type": "ErratumFor", "pmid": "11"}])
        data = archive.build_archive(store(daily("2026-07-14", source, item(13, doi="10.1234/old")),
                                           daily("2026-07-16", updated, notice)))
        self.assertEqual(data["blockedDois"], ["10.1234/new", "10.1234/old"])
        self.assertEqual(len(data["papers"]), 1)
        alert = data["papers"][0]
        self.assertEqual((alert["id"], alert["kind"], alert["related"]), ("12", "notice", ["11"]))
        self.assertEqual(alert["areas"], ["resp", "paeds"])

    def test_same_long_title_preserves_related_records_without_equating_other_articles(self):
        title = ("Perioperative fluid balance in patients undergoing elective surgery: "
                 "a pre-planned multicentre analysis of data from twelve hospitals.")
        a = daily("2026-07-14", item(11, title=title, doi="10.1234/first"))
        b = daily("2026-07-16", item(12, title=title.replace("pre-planned", "preplanned").upper(),
                                      doi="10.1234/next"),
                  item(13, title=title, journal="Different journal"),
                  item(14, title=title, published_at="2025"), item(15, title="Reply to: " + title),
                  item(16, title=title + " Part 2."), item(17, title=title, verified_pmc="PMC17"),
                  item(18, title=title, curated_by=["EAST"]), item(19, title=title, top_pick=True,
                      clinical_priority={"version": 1, "kind": "clinical"}))
        data = archive.build_archive(store(b, a))
        self.assertEqual(data, archive.build_archive(store(a, b)))
        rows = {r["id"]: r for r in data["papers"]}
        self.assertEqual(set(rows), {"11", "13", "14", "15", "16", "17", "18", "19"})
        self.assertEqual(rows["11"]["related"], ["12"])
        self.assertEqual(rows["11"]["doi"], "10.1234/first")
        self.assertFalse(rows["11"]["top"] or rows["11"]["free"] or rows["11"].get("mentions"))
        self.assertEqual(len(project(item(1, title="Sepsis"), item(2, title="Sepsis"))), 2)

    def test_title_scope_matches_team_work_instead_of_incidental_words(self):
        for title, expected in {
            "Outcomes for organs from brain-dead donors": {"cns", "donation"},
            "Respiratory therapy in a donor center ICU": {"resp", "donation", "general-icu"},
            "Antifungal therapy for candidemia in critically ill adults": {"infection", "general-icu"},
            "Pediatric sedation for magnetic resonance imaging": {"cns", "paeds", "nora"},
            "Clinical simulation for labor and delivery": {"education", "obs"},
            "Classification of videolaryngoscopy": {"resp"},
            "Coding validity of malignant hyperthermia": {"documentation", "general-op"},
            "Mean arterial pressure in cardiac surgery": {"circ", "general-op"},
            "Circulating biomarkers associated with delirium": {"cns"},
            "Days alive and out-of-hospital after colectomy": {"surgery"},
            "Exercise training for asthma": {"resp"},
            "Gynaecological laparoscopic surgery": {"obs", "general-op"},
            "Ultrafiltration in the ICU": {"renal", "general-icu"},
            "Community training initiative for CPR": {"education", "acute", "circ"},
            "Communication with families in the ICU": {"ethics", "general-icu"},
            "Cleft palate surgery": {"ent", "general-op"},
        }.items():
            self.assertEqual(set(archive.classify_areas(title)), expected, title)

    def test_recommendations_and_trials_distinguished_from_commentary(self):
        rows = project(
            item(1, title="PROSPECT guideline for knee arthroplasty: updated systematic review",
                 publication_types=["Systematic Review"]),
            item(2, title="International evidence-based recommendations for lung ultrasound"),
            item(3, title="Revisiting the ventilation randomized controlled trial"),
            item(4, title="Ventilation in ARDS: a randomized crossover study"),
            item(5, title="Survey of PROSPECT guideline for knee arthroplasty"),
            item(6, title="Acute stroke: A Review."),
        )
        self.assertEqual([rows[str(i)]["kind"] for i in range(1, 7)],
                         ["guideline", "guideline", "other", "rct", "other", "review"])

    def test_corrupt_store_does_not_replace_archive_or_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            source, output = Path(tmp) / "daily.json", Path(tmp) / "archive.json"
            output.write_text("last valid copy")
            for bad in (store(), store(daily("bad", item(1))), {"schema_version": 2, "digests": []}):
                source.write_text(json.dumps(bad))
                with self.assertRaises(ValueError):
                    archive.export(source, output)
                self.assertEqual(output.read_text(), "last valid copy")
            source.write_text(json.dumps(store(daily("2026-07-16", item(1)))))
            with self.assertRaises(ValueError):
                archive.export(source, source)
            archive.export(source, output)
            self.assertEqual(json.loads(output.read_text())["papers"][0]["id"], "1")


def test_daily_store_snapshot_only_public_fields(saved_store_snapshot, tmp_path):
    source = saved_store_snapshot("cybermed_daily_digests.json")
    original = source.read_bytes()
    target = tmp_path / "archive.json"
    archive.export(source, target)
    data = json.loads(target.read_text(encoding="utf-8"))
    assert source.read_bytes() == original
    assert data == archive.build_archive(json.loads(original))
    papers = data["papers"]
    assert len({p["id"] for p in papers}) == len(papers)
    assert len({p["doi"] for p in papers if p["doi"]}) == sum(bool(p["doi"]) for p in papers)
    allowed = {"id", "title", "journal", "date", "added", "doi", "kind", "areas", "top", "free"}
    for row in papers:
        assert allowed <= set(row) <= allowed | {"related", "mentions"}
        assert row["added"] <= data["asOf"]
        if row["kind"] == "notice":
            assert not row["top"] and not row["free"]


if __name__ == "__main__":
    unittest.main()


def test_export_mentions_only_allows_independent_known_sources():
    row = item(1, curated_by=["CCR","SSAI","CCR","confidential@example.test", 5])
    paper = archive.build_archive(store(daily("2026-07-14", row)))["papers"][0]
    assert paper["mentions"] == ["CCR", "SSAI"]
