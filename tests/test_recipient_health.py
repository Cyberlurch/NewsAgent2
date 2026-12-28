"""No network or real addresses. Use the same fake transport as the delivery boundary."""
import json
from datetime import datetime, timedelta, timezone

import pytest

from newsagent2 import emailer, recipient_health as health
from newsagent2.delivery import Coordinator, DeliveryError, journal_valid
from test_delivery_boundary import smtp


def dsn(mid, recipient="two@private.test", status="5.1.10", original="text/rfc822-headers"):
    return f"""Return-Path: <>
MIME-Version: 1.0
Content-Type: multipart/report; report-type=delivery-status; boundary="abc"

--abc
Content-Type: text/plain

Diagnostic text alone is never evidence.
--abc
Content-Type: message/delivery-status

Reporting-MTA: dns; mail.private.test

Final-Recipient: rfc822; {recipient}
Action: failed
Status: {status}

--abc
Content-Type: {original}

Message-ID: {mid}
Subject: Original

--abc--
""".replace("\n", "\r\n").encode()


def send(day):
    date = "2026-10-" + str(day)
    c = Coordinator("cybermed", "daily", period_dates=(date, date))
    return emailer.send_markdown("Newsletter", "Verified issue", coordinator=c)


@pytest.mark.parametrize("reply,held", [
    ((550, b"5.1.1 user unknown"), True), ((550, b"5.1.10 rejected"), True),
    ((550, b"5.1.11 something else"), False), ((550, b"5.2.2 full"), False),
    ((550, b"5.7.1 filtered"), False), ((450, b"5.1.1 deferred"), False),
    ((550, b"refused"), False), (None, False),
])
def test_direct_hard_failure_only(smtp, reply, held, monkeypatch):
    cls, calls, root = smtp
    monkeypatch.setenv("EMAIL_DISCLOSE_RECIPIENTS", "1")
    cls.refused = {"two@private.test": reply}
    with pytest.raises(DeliveryError) as err:
        send(12)
    receipt = err.value.result
    assert receipt.status == "partially_accepted"
    assert receipt.hard_bounces == (receipt.rejected if held else [])
    cls.refused = {}
    next_issue = send(13)
    assert next_issue.suppressed == receipt.hard_bounces
    assert len(calls[-1][0]) == (1 if held else 2)
    if held:
        assert "two@private.test" not in calls[-1][1]
    assert send(13).message_id == next_issue.message_id and len(calls) == 2
    stored = (root / "journal.json").read_text()
    assert "@private.test" not in stored and journal_valid(json.loads(stored))
    monkeypatch.setenv("RECIPIENTS_JSON", '["one@private.test"]')
    with pytest.raises(DeliveryError, match="recipient_set_changed"):
        send(13)


def test_two_distinct_bound_dsns_and_expiry(smtp, monkeypatch, capsys):
    cls, calls, root = smtp
    first, second = send(12), send(13)
    monkeypatch.setenv("SMTP_HOST", "smtp.ionos.de")
    bundle = [dsn(first.message_id), dsn(first.message_id), dsn(second.message_id, status="5.2.2"),
              dsn(second.message_id, recipient="unrelated@private.test"), dsn("<" + "0"*64 + "@newsagent2.invalid>"),
              dsn(second.message_id).replace(b"failed", b"delayed"),
              dsn(second.message_id).replace(b"Return-Path: <>", b"Return-Path: <other@private.test>"),
              dsn(second.message_id).replace(b"Final-Recipient:", b"Original-Recipient: rfc822; x@y.test\r\nFinal-Recipient:"),
              dsn(second.message_id).replace(b"Final-Recipient:", b"X-Final-Recipient:"), b"garbage"]
    monkeypatch.setattr(health, "_reports", lambda *args: bundle)
    assert not send(14).suppressed
    bundle.append(dsn(second.message_id, original="message/rfc822"))
    latest = send(15)
    assert len(latest.suppressed) == 1 and calls[-1][0] == ["one@private.test"]
    c = Coordinator("cybermed", "daily", period_dates=("2026-10-16",)*2)
    assert not health.held_ids(c, {"two@private.test": latest.suppressed[0]}, latest.recipient_key_id,
                               now=datetime.now(timezone.utc) + timedelta(days=15))
    output = capsys.readouterr().out
    assert "private" not in output and first.message_id not in output and latest.suppressed[0] not in output
    assert '"matched_pairs": 2' in output and '"dsn_holds": 1' in output
    journal = json.loads((root / "journal.json").read_text())
    row = journal["editions"][latest.edition_id]
    for bad in [row["accepted"], ["raw@private.test"], "wrong_type"]:
        row["suppressed"] = bad
        assert not journal_valid(journal)


def test_mailbox_outage_sender_mismatch_and_test_isolation(smtp, monkeypatch, capsys):
    send(12)
    seen = []
    def unavailable(*args):
        seen.append(1)
        raise TimeoutError("private-password")
    monkeypatch.setattr(health, "_reports", unavailable)
    monkeypatch.setenv("SMTP_HOST", "smtp.ionos.de")
    assert not send(13).suppressed
    assert not send(13).suppressed
    monkeypatch.setenv("EMAIL_FROM", "other@private.test")
    assert not send(14).suppressed
    monkeypatch.delenv("EMAIL_FROM")
    monkeypatch.setenv("EMAIL_MODE", "test")
    monkeypatch.setenv("TEST_RECIPIENTS_CONFIG_JSON", '{"cybermed":{"daily":["test@private.test"]}}')
    assert not send(15).suppressed and seen == [1]
    assert "private" not in capsys.readouterr().out


def test_read_only_and_bounded(monkeypatch):
    class Inbox:
        def __init__(self, host, port, **kwargs):
            assert (host, port) == ("imap.ionos.de", 993) and kwargs["ssl_context"].check_hostname
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def login(self, *args): pass
        def select(self, box, readonly):
            assert readonly and box == "INBOX"
            return "OK", []
        def uid(self, cmd, *args):
            if cmd == "SEARCH":
                assert '"multipart/report"' in args
                return "OK", [b" ".join(str(i).encode() for i in range(1, 25))]
            assert cmd == "FETCH" and args[1] == "(BODY.PEEK[]<0.65536>)"
            return "OK", [(b"metadata", args[0]), b")"]
    monkeypatch.setattr(health.imaplib, "IMAP4_SSL", Inbox)
    stats = {}
    results = list(health._reports("sender", "mock", datetime.now(timezone.utc), stats))
    assert stats["capped"] == 4 and stats["fetched"] == 20 and not stats["complete"]
    assert results == [str(i).encode() for i in range(24, 4, -1)]


def test_all_held_is_never_an_acceptance(smtp):
    cls, calls, root = smtp
    cls.refused = {r: (550, b"5.1.1 user unknown") for r in ("one@private.test", "two@private.test")}
    with pytest.raises(DeliveryError):
        send(12)
    cls.refused = {}
    with pytest.raises(DeliveryError, match="no_deliverable_recipients"):
        send(13)
    assert len(calls) == 1


def test_saved_failure_preserves_holds_and_checks_original_audience(smtp, monkeypatch):
    cls, calls, root = smtp
    cls.refused = {"two@private.test": (550, b"5.1.1 user unknown")}
    with pytest.raises(DeliveryError):
        send(12)
    cls.refused = {"one@private.test": (450, b"4.2.0 retry later")}
    with pytest.raises(DeliveryError) as failed:
        send(13)
    assert failed.value.result.suppressed
    cls.refused = {}
    with monkeypatch.context() as m:
        m.setenv("RECIPIENTS_JSON", '["one@private.test","new@private.test"]')
        with pytest.raises(DeliveryError, match="recipient_set_changed"):
            send(13)
    assert send(13).suppressed == failed.value.result.suppressed
    assert len(calls) == 3 and calls[-1][0] == ["one@private.test"]


def test_receipt_repair_cannot_extend_direct_hold(smtp):
    cls, calls, root = smtp
    cls.refused = {"two@private.test": (550, b"5.1.1 user unknown")}
    with pytest.raises(DeliveryError) as err:
        send(12)
    receipt = err.value.result
    c = Coordinator("cybermed", "daily", period_dates=("2026-10-13",)*2)
    row = c.journal["editions"][receipt.edition_id]
    row["hard_bounce_at_utc"] = (datetime.now(timezone.utc) - timedelta(days=15)).isoformat()
    assert not health.held_ids(c, {"two@private.test": receipt.rejected[0]}, receipt.recipient_key_id)


@pytest.mark.parametrize("status,expected", [("OK", 1), ("NO", 0)])
def test_empty_search_distinguished_from_unavailable(smtp, monkeypatch, capsys, status, expected):
    class Empty:
        def __init__(self, *args, **kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def login(self, *args): pass
        def select(self, box, readonly): return ("OK" if readonly else "NO", [])
        def uid(self, command, *args):
            assert command == "SEARCH"
            return status, [b""]

    monkeypatch.setattr(health.imaplib, "IMAP4_SSL", Empty)
    monkeypatch.setenv("SMTP_HOST", "smtp.ionos.de")
    send(12)
    send(13)
    rows = [json.loads(line.split(" ", 1)[1]) for line in capsys.readouterr().out.splitlines()
            if line.startswith("[recipient-health] ")]
    assert rows[-1]["attempted"] == rows[-1]["readonly"] == 1
    assert rows[-1]["search_ok"] == rows[-1]["complete"] == expected
    assert rows[-1]["matched_pairs"] == 0
