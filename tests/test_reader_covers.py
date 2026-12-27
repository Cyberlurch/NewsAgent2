"""Weekly cover rotation and safety. Synthetic paper metadata, no network or disk state."""
from copy import deepcopy
from datetime import date, timedelta
import importlib.util
import json
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location(
    "reader_covers", Path(__file__).resolve().parents[1] / "tools/reader_covers.py"
)
covers = importlib.util.module_from_spec(spec)
spec.loader.exec_module(covers)

MONDAY = date(2026, 12, 28)  # ISO week 53 ends on 3 January 2027.


def paper(i, added="2026-10-12", **kwargs):
    return {"id": str(41000000 + i), "title": f"Randomized trial of respiratory support in ICU cohort {i}",
            "journal": "Synthetic Intensive Care", "areas": ["resp"], "kind": "rct", "top": True,
            "added": added, "date": added, "doi": f"10.1234/icu.{i}", "free": "",
            "summary": "Synthetic finding for layout tests.", **kwargs}


def pool(n):
    return [paper(i) for i in range(1, n + 1)]


class CoverTests(unittest.TestCase):
    def issue(self, picks, now=MONDAY, previous=None, archive=None, size=3):
        data = {"papers": []} if archive is None else archive
        before = deepcopy((data, picks, previous))
        result = covers.cover_issue(data, picks, now, previous)
        self.assertEqual(before, (data, picks, previous))
        when = date.fromisoformat(now) if isinstance(now, str) else now
        self.assertEqual(result["monday"], (when - timedelta(days=when.weekday())).isoformat())
        self.assertEqual(set(result), {"monday", "ids", "archived", "history"})
        self.assertEqual(len(result["ids"]), size)
        self.assertEqual(len(set(result["ids"])), size)
        self.assertTrue(set(result["archived"]) <= set(result["ids"]))
        self.assertTrue(set(result["ids"]) <= {p["id"] for p in picks + data["papers"]})
        stamps = set()
        for row in result["history"]:
            self.assertEqual(set(row), {"ids", "monday"})
            self.assertEqual(date.fromisoformat(row["monday"]).weekday(), 0)
            self.assertNotIn(row["monday"], stamps)
            stamps.add(row["monday"])
        payload = json.dumps(result, allow_nan=False)
        self.assertEqual(json.loads(payload), result)
        self.assertNotIn("Synthetic", payload)
        self.assertNotIn("10.1234/", payload)
        return result

    def test_new_index_date_does_not_make_an_old_paper_current(self):
        old = paper(42, "2026-12-27", date="2025-03-01")
        result = self.issue([old, paper(43, "2026-12-27"), paper(44, "2026-12-27")])
        self.assertEqual(result["archived"], [old["id"]])
        self.assertNotEqual(result["ids"][0], old["id"])

    def test_calendar_week_stable_into_next_year_and_idempotent(self):
        picks = pool(12)
        issue = self.issue(picks)
        self.assertEqual(set(issue["archived"]), set(issue["ids"]))
        self.assertEqual(issue, self.issue(picks, "2026-12-28", json.loads(json.dumps(issue))))
        fresh = paper(90, "2027-01-01")
        retry = self.issue([fresh, *picks], "2027-01-03", issue)
        self.assertEqual(retry, issue)
        after = self.issue([fresh, *picks], "2027-01-04", retry)
        self.assertEqual(after["ids"][0], fresh["id"])
        self.assertNotIn(fresh["id"], after["archived"])

    def test_first_seven_days_and_current_week_beat_archival_fallback(self):
        fresh = [paper(20, "2026-12-21"), paper(21, "2026-12-27"), paper(22, "2026-12-29")]
        picks = [*pool(9), fresh[0], fresh[1], paper(23, "2026-12-31")]
        issue = self.issue(picks, "2026-12-30", archive={"papers": [fresh[2]]})
        self.assertEqual(set(issue["ids"]), {p["id"] for p in fresh})
        self.assertEqual(issue["archived"], [])

    def test_retractions_aliases_and_duplicates_never_fill_spare_slots(self):
        originals = pool(3)
        duplicate = paper(4, doi=originals[0]["doi"].upper())
        invalid = [paper(5, top=False), paper(6, "2026-12-29"), paper(7), paper(8), paper(9)]
        archive = {"papers": [paper(10, kind="notice", related=[invalid[2]["id"]]), originals[1]],
                   "blockedPmids": [invalid[3]["id"]], "blockedDois": [invalid[4]["doi"].upper()]}
        issue = self.issue(originals + [duplicate] + invalid, archive=archive)
        self.assertTrue({originals[1]["id"], originals[2]["id"]} <= set(issue["ids"]))
        self.assertEqual(len(set(issue["ids"]) & {originals[0]["id"], duplicate["id"]}), 1)

    def test_weekday_notice_replaces_only_withdrawn_slot(self):
        picks = pool(12)
        first = self.issue(picks)
        for pos, withdrawn in enumerate(first["ids"]):
            with self.subTest(slot=pos):
                data = {"papers": [paper(90, "2026-12-30", kind="notice", related=[withdrawn])]}
                updated = self.issue(picks, "2026-12-30", first, data)
                self.assertNotIn(withdrawn, updated["ids"])
                for idx, key in enumerate(first["ids"]):
                    if idx != pos:
                        self.assertEqual(updated["ids"][idx], key)
                self.assertEqual(self.issue(picks, "2027-01-03", updated, data), updated)

    def test_eight_week_lead_protection_even_when_supporting_slots_are_exhausted(self):
        for count in (9, 10, 26, 27, 35):
            with self.subTest(count=count):
                picks, issue, past = pool(count), None, []
                for i in range(21):
                    issue = self.issue(picks, MONDAY + timedelta(weeks=i), issue)
                    recent = past[-8:]
                    self.assertNotIn(issue["ids"][0], [ids[0] for ids in recent])
                    if count >= 27:
                        self.assertFalse(set(issue["ids"]) & {k for ids in recent for k in ids})
                    past.append(issue["ids"])

    def test_sparse_supply_rotates_the_least_recent_lead(self):
        for count in (3, 4, 8):
            with self.subTest(count=count):
                picks, issue, leads = pool(count), None, []
                for i in range(2 * count):
                    issue = self.issue(picks, MONDAY + timedelta(weeks=i), issue)
                    leads.append(issue["ids"][0])
                self.assertEqual(len(set(leads[:count])), count)
                self.assertEqual(leads[:count], leads[count:])

    def test_stale_history_after_calendar_gap_does_not_consume_slots(self):
        picks = pool(27)
        first = self.issue(picks)
        later = MONDAY + timedelta(weeks=10)
        gap = self.issue(picks, later, first)
        self.assertEqual(gap["ids"], self.issue(picks, later)["ids"])
        self.assertNotIn(first["monday"], [row["monday"] for row in gap["history"]])

    def test_legacy_or_corrupt_history_cannot_inject_content(self):
        picks = pool(9)
        rows = [{"monday": "2027-01-04", "ids": [picks[1]["id"]]},
                {"monday": "2026-12-22", "ids": [picks[2]["id"]]},
                {"monday": "2026-12-21", "ids": ["<html>", picks[0]["id"], picks[0]["id"]],
                 "other": "Synthetic private text"}]
        prior = {"monday": "not-a-date", "ids": "Synthetic private text", "history": rows}
        issue = self.issue(picks, previous=prior)
        self.assertEqual(issue["history"], [{"monday": "2026-12-21", "ids": [picks[0]["id"]]}])
        self.assertNotEqual(issue["ids"][0], picks[0]["id"])
        self.assertEqual(self.issue(picks, previous={}), self.issue(picks, previous=None))

    def test_parallel_publications_and_non_top_editorial_overrides(self):
        picks = pool(5)
        alternate = paper(90)
        picks[0]["refs"] = [["Parallellpublikation", "https://pubmed.ncbi.nlm.nih.gov/"+alternate["id"]+"/"]]
        papers = [alternate, picks[1].copy()]
        picks[1]["top"] = False
        issue = self.issue(picks, archive={"papers": papers, "blockedPmids": [alternate["id"]]})
        self.assertEqual(set(issue["ids"]), {p["id"] for p in picks[2:]})

    def test_never_invent_extra_slots_for_empty_or_small_editions(self):
        for count in range(3):
            with self.subTest(count=count):
                picks = [*pool(count), paper(50, top=False)]
                self.issue(picks, size=count)


if __name__ == "__main__":
    unittest.main()
