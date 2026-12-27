"""Read-only coverage checks, with synthetic records and providers."""
from copy import deepcopy
from datetime import date
import importlib.util
import json
from pathlib import Path
import time
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("coverage_audit", Path(__file__).resolve().parents[1]
                                              / "tools/cybermed_coverage.py")
qc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qc)
TODAY = date(2026, 12, 27)


def edition(stamp, *ids, **fields):
    return {"report_key": "cybermed", "cadence": "daily", "email_mode": "real",
            "run_date": stamp, "digest_id": f"cybermed_daily_{stamp}",
            "qa_replay": False, "backfill_mode": False,
            "items": {"pubmed": [{"source_type": "pubmed", "pmid": str(i),
                                  "doi": "10.1234/abc"+str(i)} for i in ids]}, **fields}


def store(*editions):
    return {"schema_version": 1, "digests": list(editions)}


def article(i, stamp="2026-12-10", **fields):
    return {"id": str(i), "source": "MED", "pmid": str(i), "doi": "10.1234/ABC"+str(i),
            "firstPublicationDate": stamp, "title": "ICU guidelines for sepsis", **fields}


def sample(*papers):
    return {}, {r["id"]: {"CCR guidelines"} for r in papers}, {r["id"]: r for r in papers}, 0, set()


class TestCoverage(unittest.TestCase):
    def test_exact_citations_only(self):
        html = """
        <a href="https://doi.org/10.1000%2Fa.B">1</a>
        <a href="https://doi.org/10.1000/a.b">2</a>
        <![CDATA[<a href="https://pubmed.ncbi.nlm.nih.gov/123456/?track=X">3</a>]]>
        <a href="https://link.springer.com/article/10.1000/j-1">4</a>
        <a href="https://evil.test/article/10.1000/j-2">5</a>
        <a href="https://doi.org/10.1000/a%22">6</a>
        <a href="https://fake@pubmed.ncbi.nlm.nih.gov/123457">7</a>
        <a href="https://pubmed.ncbi.nlm.nih.gov/٠١">8</a>
        <a href="https://doi.org:8000/10.1000/m">9</a>"""
        self.assertEqual(qc.parse(html), ["10.1000/a.b", "123456", "10.1000/j-1"])
        with self.assertRaises(ValueError):
            qc.fetch("https://example.test", time.monotonic()+2)

    def test_real_daily_and_weekly_not_tests_backfill_future_or_missing_baseline(self):
        daily = store(edition("2026-12-23", 1), edition("2026-12-24", 2, email_mode="test"),
                      edition("2026-12-24", 3, backfill_mode=True), edition("2026-09-10", 4),
                      edition("2026-12-24", 5, qa_replay=True), edition("2026-12-29", 6))
        weekly = store({"report_key": "cybermed", "cadence": "weekly", "period_start": "2026-12-21",
                        "period_end": "2026-12-25", "edition_id": "cybermed:weekly:2026-12-21:2026-12-25:production",
                        "items": {"pubmed": [{"source_type": "pubmed", "pmid": "7"}]}})
        original = deepcopy(daily)
        ins = sample(*(article(i) for i in range(1, 8)), article(8, "2026-12-24"))
        report = qc.audit(daily, weekly, TODAY, ins)
        self.assertEqual(daily, original)
        self.assertEqual(report["counters"], {"daily": 1, "earlier": 1, "check": 4,
                                               "weekly only": 1, "pending": 1})
        self.assertEqual(report["dailyEditions"], 1)
        self.assertEqual(report["weeklyEditions"], 1)
        self.assertEqual(report["sample"][0]["status"], "check")
        poor = qc.audit(store(), {}, TODAY, ins)
        self.assertEqual(poor["counters"], {"no baseline": 8})
        self.assertIn("Insufficient", qc.summary(poor))

    def test_window_retractions_aliases_multiple_sources_and_private_text(self):
        daily = store(edition("2026-12-23", 2, 9))
        daily["digests"][0]["items"]["pubmed"][1]["comments_corrections"] = [
            {"ref_type": "RetractionOf", "pmid": "7"}]
        ins = sample(article(1, "2026-11-16", title="Guideline <script>private@example.test"),
                     article(3, doi="10.1234/ABC2"), article(4, "2026-11-15"), article(5, None),
                     article(6, isRetracted="Y"), article(7), article(8, "2026-12-28"),
                     article(9), article(10, title="Erratum for ICU guidelines"), article(11, title="Protocol"))
        ins[1]["1"].update({"CCR trials", "CCR journal", "MED guidance"})
        ins[1]["10.1234/abc1"] = {"ESICM"}
        result = qc.audit(daily, {}, TODAY, ins)
        self.assertEqual(result["counters"], {"check": 1, "daily": 1, "outside": 2, "held": 2,
                                               "undated": 1, "excluded": 3})
        self.assertEqual(result["sample"][0]["editors"], 2)
        self.assertIn("https://pubmed.ncbi.nlm.nih.gov/1/", qc.summary(result))
        self.assertNotIn("private", json.dumps(result)+qc.summary(result))

    def test_unavailable_bounded_and_no_identifier_hosts(self):
        def fake(url, deadline):
            if url == qc.SOURCES["TBL"]:
                raise TimeoutError
            if url == qc.SOURCES["ESICM"]:
                return '<a href="https://doi.org/10.1234/ABC1">'
            if url == qc.SOURCES["CCR journal"]:
                return "".join(f'<a href="https://pubmed.ncbi.nlm.nih.gov/{i}/">' for i in range(1, 180))
            return ""
        with patch.object(qc, "fetch", side_effect=fake), patch.object(qc, "search", return_value=(
                [article(1), article(2, source="PPR"), article(3, pmid="4"), article(4, title="")], False)) as spy:
            result = qc.collect(TODAY, time.monotonic()+60)
        self.assertEqual(list(result[2]), ["1"])
        self.assertEqual(result[0]["TBL"]["status"], "unavailable")
        self.assertEqual(result[0]["SSAI"]["status"], "manual")
        self.assertEqual(result[0]["CCR journal"]["sampled"], 170)
        self.assertIn("FIRST_PDATE:[2026-11-16 TO 2026-12-27]", spy.call_args_list[0].args[0])
        self.assertLessEqual(spy.call_count, qc.MAX_BATCHES+len(qc.SEARCHES))
        self.assertEqual(qc.audit(store(), {}, TODAY, result)["unresolved"], 169)

    def test_curated_and_parallel_site_matches_are_distinct_from_daily(self):
        picks = [{"id": "1", "doi": "10.1234/abc2", "refs": [
            ["Parallellpublikation", "https://pubmed.ncbi.nlm.nih.gov/3/"],
            ["Commentary", "https://pubmed.ncbi.nlm.nih.gov/4/"]]}, {"id": "5"}]
        report = qc.audit(store(edition("2026-12-23", 5)), {}, TODAY,
                          sample(*(article(i) for i in range(1, 6))), picks)
        self.assertEqual(report["counters"], {"site only": 3, "check": 1, "daily": 1})
        self.assertEqual(report["sample"][0]["pmid"], "4")
        self.assertIn("site only 3", qc.summary(report))

    def test_trials_interleaved_and_title_markup_removed(self):
        rows = [article(i) for i in range(1, 30)] + [
            article(30, title="Quality improvement guidelines for dental anesthesia"),
            article(31, title="ICU [ventilation] | randomized trial *example*"),
            article(32, title="ESAIC consensus document")]
        ins = sample(*rows)
        ins[1]["31"] = {"MED trials"}
        ins[1]["32"] = {"MED guidance"}
        report = qc.audit(store(edition("2026-12-23", 33)), {}, TODAY, ins)
        self.assertEqual(len(report["sample"]), 32)
        self.assertEqual(report["sample"][1]["pmid"], "31")
        self.assertEqual(report["sample"][-1]["priority"], "other")
        self.assertEqual(next(r for r in report["sample"] if r["pmid"] == "32")["priority"], "priority")
        self.assertIn("ICU ventilation randomized trial example", qc.summary(report))
        for title in ("[My](https://example.test/)", "@user", "<b>hello</b>", "secret: x", "token=abc"):
            self.assertEqual(qc.short_title(title), "See PubMed")
        self.assertLessEqual(len(qc.short_title("Important detail " * 60)), 135)

    def test_discussion_demoted_and_only_display_deduplicated(self):
        for title in ("Key changes in ICU guidelines", "Clinical guideline highlights for ICU",
                      "Guideline review in intensive care", "Attitudes toward ICU guidance",
                      "CPR in the European Resuscitation Council Guidelines", "ICU outpatient visits",
                      "Skin care in preterm infants", "A Year in Review at Critical Care Nurse"):
            self.assertEqual(qc.priority(article(1, title=title, journalTitle="Crit Care Nurse"),
                                         {"CCR guidelines"}, "guidance"), "other")
        for title in ("Paediatric sepsis", "CRRT", "ESAIC guidance", "ERS recommendations"):
            self.assertEqual(qc.priority(article(1, title=title), set(), "guidance"), "priority")
        rows = [article(1), article(2, title="ICU   Guidelines for Sepsis."), article(3, title="ICU guidelines 2")]
        ins = sample(*rows)
        data = qc.audit(store(edition("2026-12-23", 33)), {}, TODAY, ins)
        self.assertEqual(len(data["sample"]), 3)
        self.assertIn("3 high-priority candidates", qc.summary(data, ins[2]))
        self.assertIn("| **High** |", qc.summary(data, ins[2]))
        self.assertEqual(qc.summary(data, ins[2]).count("https://pubmed.ncbi.nlm.nih.gov/"), 2)

    def test_rate_limit_stops_lookup_and_invalid_matches_are_held(self):
        with patch.object(qc, "fetch", return_value=""), patch.object(qc, "search", side_effect=qc.RateLimit) as search:
            result = qc.collect(TODAY, time.monotonic()+60)
            self.assertEqual(search.call_count, 1)
            self.assertEqual(result[3], len(qc.SEARCHES))
        ins = sample(article(1), article(2, doi="10.1234/abc1"), article(3))
        ins[-1].add("3")
        self.assertEqual(qc.audit(store(), {}, TODAY, ins)["counters"], {"held": 3})


if __name__ == "__main__":
    unittest.main()
