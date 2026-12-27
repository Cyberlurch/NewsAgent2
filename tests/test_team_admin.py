"""Offline-only checks for the self-contained private team roster."""
from html.parser import HTMLParser
from pathlib import Path
import tempfile
import unittest

from tools import build_team_admin as admin
from tools.cybermed_teams import AREAS


class Inspect(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tags = []

    def handle_starttag(self, name, attrs):
        self.tags.append((name, dict(attrs)))


class AdminTest(unittest.TestCase):
    def test_self_contained_offline_with_only_the_settings_link(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / admin.OUTNAME
            admin.build(path)
            body = path.read_text(encoding="utf-8")
        parsed = Inspect()
        parsed.feed(body)
        self.assertEqual(len([node for node, _ in parsed.tags if node == "script"]), 1)
        self.assertFalse(any("src" in attrs or "action" in attrs for _, attrs in parsed.tags))
        self.assertEqual(body.count("https://"), 1)
        self.assertIn("https://github.com/Cyberlurch/NewsAgent2/settings/secrets/actions", body)
        self.assertIn("TEAM_SUBSCRIPTIONS_JSON", body)
        self.assertIn("connect-src 'none'", body)
        self.assertIn("form-action 'none'", body)
        self.assertNotIn("unsafe-inline", body)
        self.assertNotRegex(body, r"[a-zA-Z0-9._+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}")
        self.assertNotRegex(body, r"localStorage|sessionStorage|mailto:|fetch\(|XMLHttpRequest")
        self.assertEqual(set(admin.labels()), set(AREAS))
        self.assertEqual(admin.labels()["renal"], "Elimination / Dialys")
        self.assertIn("AES-GCM", body)
        self.assertIn("PBKDF2", body)
        self.assertFalse(any("checked" in attrs for _, attrs in parsed.tags if attrs.get("type") == "checkbox"))
