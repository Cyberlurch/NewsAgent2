from pathlib import Path
import importlib.util
import unittest

spec = importlib.util.spec_from_file_location('editions', Path(__file__).resolve().parents[1] / 'tools/reader_editions.py')
editions = importlib.util.module_from_spec(spec)
spec.loader.exec_module(editions)


class EditionTests(unittest.TestCase):
    def test_weekly_club_and_withdrawal(self):
        p = dict(id="43198583", title="Oseltamivir", kind="rct", top=True, added="2026-12-27", doi="10.1234/abc")
        data = {"papers": []}
        e = editions.edition(data, [p], "2026-12-27")
        self.assertEqual(e['club']['id'], p["id"])
        self.assertEqual(e['notes'][p["id"]]['also'], "39374347")
        data['blockedPmids'] = ['39374347']
        self.assertNotIn('also', editions.edition(data, [p], "2026-12-27")['notes'][p["id"]])
        data['blockedDois'] = ['10.1234/ABC']
        self.assertEqual(editions.edition(data, [p], "2026-12-27"), {
            "club": {}, "notes": {}, "cover": {"monday": "2026-12-21", "ids": [], "history": [], "archived": []}})
        data = {"papers": [dict(id="88", kind="notice", related=["43198583"], added="2026-12-27")]}
        self.assertEqual(editions.edition(data, [p], "2026-12-27"), {
            "club": {}, "notes": {}, "cover": {"monday": "2026-12-21", "ids": [], "history": [], "archived": []}})
