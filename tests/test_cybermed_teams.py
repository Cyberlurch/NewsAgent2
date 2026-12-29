"""No sockets, local configuration, production state or recipient files."""
from datetime import date
from email import message_from_bytes, policy
import json
import os
import re
import unittest
from unittest.mock import patch, Mock

from tools import cybermed_teams as teams


def user(**changes):
    return {"email": "one@example.test", "areas": ["renal", "resp"], "cadence": "weekly",
            "enabled": True, "confirmed": True, **changes}


def cfg(*rows):
    return json.dumps({"version": 2, "recipients": list(rows)})


def paper(pmid="10101010", **changes):
    return {"id": pmid, "kind": "rct", "areas": ["renal", "resp"], "journal": "Journal",
            "title": "Trial of ventilation", "added": "2026-12-23", "doi": "", "free": "",
            "top": True, **changes}


def archive(*items):
    return {"asOf": "2026-12-25", "papers": list(items)}


def env(mode="test", **updates):
    return {"EMAIL_MODE": mode, "SEND_EMAIL": "1", "GITHUB_REF": "refs/heads/main", "GITHUB_RUN_ID": "16",
            "GITHUB_EVENT_NAME": "workflow_dispatch" if mode == "test" else "schedule",
            "DELIVERY_RECIPIENT_HMAC_KEY": "mock" * 10, "SMTP_HOST": "smtp.example.test",
            "SMTP_PORT": "587", "SMTP_USER": "out@example.test", "SMTP_PASS": "dummy",
            "EMAIL_FROM": "NewsAgent <out@example.test>",
            "TEAM_SUBSCRIPTIONS_JSON": cfg(user()),
            "TEST_RECIPIENTS_CONFIG_JSON": json.dumps({"cybermed": {"daily": ["test@example.test"]}}),
            **updates}


class TeamSelection(unittest.TestCase):
    def test_windows_include_weekend_leap_day_and_previous_year(self):
        day = date.fromisoformat
        self.assertEqual(teams.period(day("2026-12-28"), "daily"), (day("2026-12-26"), day("2026-12-28")))
        self.assertEqual(teams.period(day("2026-12-29"), "daily"), (day("2026-12-29"), day("2026-12-29")))
        self.assertEqual(teams.period(day("2027-01-01"), "weekly"), (day("2026-12-26"), day("2027-01-01")))
        self.assertEqual(teams.period(day("2027-01-01"), "monthly"), (day("2026-12-01"), day("2026-12-31")))
        self.assertEqual(teams.period(day("2028-03-01"), "monthly"), (day("2028-02-01"), day("2028-02-29")))
        for freq in ("daily", "weekly", "monthly"):
            self.assertIsNone(teams.period(day("2026-12-27"), freq))
        self.assertEqual(set(teams.AREAS), set(teams.export._AREAS))

    def test_confirmation_pause_and_rejections(self):
        self.assertEqual(teams.subscriptions(""), [])
        self.assertEqual(teams.subscriptions(cfg(user(confirmed=False))), [])
        self.assertEqual(teams.subscriptions(cfg(user(enabled=False))), [])
        self.assertEqual(teams.subscriptions(cfg(user())), [("one@example.test", "weekly", {"resp", "renal"})])
        for bad in [cfg(user(), user(email="ONE@example.test")), cfg(user(areas=["xx"])),
                    cfg(user(confirmed="true")), cfg(user(areas=[])), cfg(user(cadence="annual")),
                    cfg(user(email="one@example.test,two@example.test")), cfg(user(email="a\nb@example.test")),
                    cfg(user(email="x@example.test\r\nBcc: other@example.test")),
                    '{"version":2,"version":2,"recipients":[]}']:
            with self.assertRaises(ValueError):
                teams.subscriptions(bad)

    def test_topic_edition_preserves_the_final_daily_pick_when_it_qualifies(self):
        item = dict(source_type="pubmed", pmid="12345678", item_id="12345678", top_pick=False,
                    title="Blood pressure targets in critical care", journal="A journal",
                    evidence_strength_label="A", clinical_relevance_1_5=5, practice_change_potential_1_5=4,
                    clinical_priority=dict(version=1, domain="icu", kind="synthesis"),
                    clinical_context=dict(version=1, domain_basis="source_content", result_basis="primary_reported"))
        weaker = dict(item, pmid="23456789", item_id="23456789", practice_change_potential_1_5=1)
        day = dict(report_key="cybermed", cadence="daily", qa_replay=False, backfill_mode=False,
                   email_mode="real", run_date="2026-12-29", digest_id="cybermed_daily_2026-12-29",
                   items={"pubmed": [item, weaker]})
        with patch.object(teams, "path_for") as path:
            path.return_value.read_text.return_value = json.dumps({"schema_version": 1, "digests": [day]})
            library, _ = teams._library()
            path.return_value.write_text.assert_not_called()
        self.assertEqual([p["id"] for p in library["papers"] if p["top"]], ["12345678"])
        span = (date(2026, 12, 29),) * 2
        selected = teams.select(library, [], {"circ"}, *span)
        md = teams._markdown(selected, library, {"circ"}, "daily", *span)
        self.assertEqual(md.count("⭐ Top pick"), 1)
        self.assertEqual(md.count("## Top Picks"), 1)

    def test_notice_suppression_union_and_period(self):
        data = archive(paper(), paper("2", doi="10.1/test"), paper("3", areas=["circ"]),
                       paper("4", kind="notice", related=["10101010"], top=False),
                       paper("5", added="2026-12-16"), paper("6", doi="10.1/test"))
        data["blockedDois"] = ["10.1/changed"]
        picked = teams.select(data, [paper(doi="10.1/other"), paper("7", doi="10.1/changed")],
                              {"resp", "renal"}, date(2026, 12, 19), date(2026, 12, 25))
        self.assertEqual([p["id"] for p in picked], ["2"])
        self.assertFalse(teams.select(archive(*data["papers"][:1], data["papers"][3]), [], {"resp"},
                                      date(2026, 12, 19), date(2026, 12, 25)))

    def test_club_alongside_guidance_without_publication_alerts(self):
        study = paper("42873070", title="Intermittent or continuous renal replacement in acute kidney injury",
                      summary="Illustrative reader text.")
        rows = [paper("5", kind="notice", top=False), study]
        md = teams._markdown(rows, archive(*rows), {"renal"}, "weekly", date(2026, 12, 19), date(2026, 12, 25))
        self.assertIn("Practice changing?", md)
        self.assertIn("pubmed.ncbi.nlm.nih.gov/41535952/", md)
        self.assertEqual(md.count("Illustrative reader text."), 1)
        self.assertEqual(md.count("Journal club of the week"), 1)
        self.assertNotIn("Publication updates", md)
        self.assertNotIn("pubmed.ncbi.nlm.nih.gov/5/", md)
        self.assertIn("⭐ Top pick", md)
        self.assertNotIn("## Selected papers", md)
        md = teams._markdown(rows, {**archive(*rows), "blockedPmids": ["41535952"]},
                             {"renal"}, "weekly", date(2026, 12, 19), date(2026, 12, 25))
        self.assertNotIn("41535952", md)

    def test_test_envelope_exclusively_uses_daily_test_mailbox_and_reservation(self):
        from newsagent2 import emailer
        events = []
        def reserve(token):
            self.assertTrue(re.fullmatch(r"[a-f0-9]{64}", token))
            events.append(token)
            return True

        def deliver(sender, rcpt, raw):
            self.assertEqual(len(events), 1)
            self.assertEqual(sender, "out@example.test")
            self.assertEqual(rcpt, ["test@example.test"])
            msg = message_from_bytes(raw, policy=policy.default)
            self.assertEqual(msg["To"], "test@example.test")
            self.assertIsNone(msg["Cc"])
            self.assertIsNone(msg["Bcc"])
            self.assertEqual(msg["Message-ID"], f"<{events[0]}@newsagent2.invalid>")
            self.assertTrue(msg["Subject"].startswith("[TEST]"))
            self.assertEqual(msg["List-Unsubscribe"], "<https://democrit.org/cybermed/#manage>")
            self.assertFalse(list(msg.iter_attachments()))
            for part in msg.iter_parts():
                body = part.get_content()
                self.assertIn("Practice changing?", body)
                self.assertIn("Journal club of the week", body)
                self.assertNotIn("mailto:", body)
                self.assertIn("https://democrit.org/cybermed/#manage", body)
                self.assertIn("Evidence B · Relevance 4/5 · Practice impact 3/5", body)
                if part.get_content_type() == "text/html":
                    from bs4 import BeautifulSoup
                    cards = BeautifulSoup(body, "html.parser").select("table.rating table")
                    self.assertEqual(len(cards), 2)
                    self.assertEqual([bar.td["width"] for bar in cards], ["80%", "60%"])
                self.assertIn("pubmed.ncbi.nlm.nih.gov/10101010/", body)
                self.assertNotIn('href="https://invalid.example', body)
                self.assertNotIn("one@example.test", body)
            events.append("accepted")
            return {}

        row = paper(title="Study [source](https://invalid.example/bad) <i>study</i>",
                    ratings="Evidence B · Relevance 4/5 · Practice impact 3/5")
        with patch.dict(os.environ, env(TEAM_SUBSCRIPTIONS_JSON="invalid")), \
                patch.object(teams, "_today", return_value=date(2026, 12, 27)), \
                patch.object(teams, "_library", return_value=(archive(row), [])), \
                patch.object(teams, "_held", side_effect=AssertionError), patch.object(emailer, "_get_recipients", side_effect=AssertionError), \
                patch.object(teams.smtplib, "SMTP") as smtp:
            smtp.return_value.sendmail.side_effect = deliver
            self.assertEqual(teams.run("test", reserve)["accepted"], 1)
            smtp.return_value.starttls.assert_called_once()
            smtp.return_value.login.assert_called_once()
            self.assertEqual(len(events), 2)
            self.assertEqual(teams.run("test", lambda token: token != events[0])["already_claimed"], 1)
            smtp.return_value.sendmail.assert_called_once()

    def test_no_production_fallback_invalid_events_empty_and_disabled(self):
        with patch.object(teams.smtplib, "SMTP") as smtp, patch.object(teams, "_library") as lib:
            for updates in ({"TEST_RECIPIENTS_CONFIG_JSON": "[]"},
                            {"TEST_RECIPIENTS_CONFIG_JSON": '["a@example.test","b@example.test"]'},
                            {"GITHUB_REF": "refs/heads/another"}, {"GITHUB_EVENT_NAME": "schedule"},
                            {"EMAIL_MODE": "real"}, {"GITHUB_RUN_ID": ""}):
                with patch.dict(os.environ, env(**updates)), self.assertRaises(RuntimeError):
                    teams.run("test", Mock())
            with patch.dict(os.environ, env("real", GITHUB_EVENT_NAME="workflow_dispatch")), self.assertRaises(RuntimeError):
                teams.run("real", Mock())
            with patch.dict(os.environ, env("real", TEAM_SUBSCRIPTIONS_JSON="")):
                self.assertEqual(teams.run("real", Mock())["accepted"], 0)
            with patch.dict(os.environ, env(SEND_EMAIL="0")):
                self.assertEqual(teams.run("test", Mock())["disabled"], 1)
            lib.assert_not_called()
            smtp.assert_not_called()

    def test_one_issue_per_person_skip_holds_empty_paused_and_unconfirmed(self):
        profiles = cfg(user(), user(email="two@example.test", enabled=False),
                       user(email="three@example.test", confirmed=False), user(email="four@example.test"),
                       user(email="five@example.test", areas=["circ"]), user(email="six@example.test"))
        tokens = []
        def claim(token):
            if token in tokens:
                return False
            tokens.append(token)
            return True

        with patch.dict(os.environ, env("real", TEAM_SUBSCRIPTIONS_JSON=profiles)), \
                patch.object(teams, "_today", return_value=date(2026, 12, 25)), \
                patch.object(teams, "_held", return_value={"four@example.test"}), \
                patch.object(teams, "_library", return_value=(archive(paper()), [])), \
                patch.object(teams, "_message", return_value=b"content"), patch.object(teams.smtplib, "SMTP") as smtp:
            smtp.return_value.sendmail.return_value = {}
            self.assertEqual(teams.run("real", claim), {
                "accepted": 2, "held": 1, "empty": 1, "already_claimed": 0, "disabled": 0})
            self.assertEqual(teams.run("real", claim)["already_claimed"], 2)
            self.assertEqual([c.args[1] for c in smtp.return_value.sendmail.call_args_list],
                             [["one@example.test"], ["six@example.test"]])
            self.assertEqual(len(tokens), 2)

    def test_ambiguous_handoff_never_auto_retries_or_discloses_mailbox(self):
        with patch.dict(os.environ, env("real")), patch.object(teams, "_today", return_value=date(2026, 12, 25)), \
                patch.object(teams, "_held", return_value=set()), \
                patch.object(teams, "_library", return_value=(archive(paper()), [])), \
                patch.object(teams, "_message", return_value=b"content"), patch.object(teams.smtplib, "SMTP") as smtp:
            smtp.return_value.sendmail.side_effect = OSError("one@example.test")
            claim = Mock(return_value=True)
            with self.assertRaises(RuntimeError) as caught:
                teams.run("real", claim)
            self.assertNotIn("one@example.test", str(caught.exception))
            self.assertEqual(claim.call_count, 1)
            self.assertEqual(smtp.return_value.sendmail.call_count, 1)
            with self.assertRaises(RuntimeError):
                teams.run("real", lambda _: None)
            self.assertEqual(smtp.return_value.sendmail.call_count, 1)
