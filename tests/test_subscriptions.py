"""Simulated HTTPS, SMTP and migration. No real addresses or network."""
from email import message_from_bytes, message_from_string, policy
from email.message import Message
import json
import os
from pathlib import Path
from unittest.mock import Mock

import smtplib
import pytest
import yaml

from newsagent2 import delivery, emailer, main, operational_readiness, subscriptions as sub
from newsagent2.run_context import path_for
from tools import cybermed_teams, run_team_editions


@pytest.fixture
def configured(monkeypatch, tmp_path):
    for k, v in {
        "REPORT_KEY": "cybermed", "REPORT_MODE": "daily", "EMAIL_MODE": "real", "SEND_EMAIL": "1",
        "CYBERMED_AUDIENCE_KEY": "a"*64, "CYBERMED_MANAGED": "1", "SMTP_HOST": "smtp.example.test",
        "SMTP_USER": "out@example.test", "SMTP_PASS": "dummy", "OPENAI_API_KEY": "dummy",
        "DELIVERY_RECIPIENT_HMAC_KEY": "offline-key-only-used-for-private-receipt-tests",
        "DELIVERY_PERIOD_START": "2026-12-29", "DELIVERY_PERIOD_END": "2026-12-29",
        "REPORT_DIR": str(tmp_path / "out"), "DELIVERY_JOURNAL_PATH": str(tmp_path / "journal.json"),
        "RECIPIENTS_CONFIG_JSON": json.dumps({"cybermed": ["withdrawn@example.test"], "cyberlurch": ["other@example.test"]}),
        "TEST_RECIPIENTS_CONFIG_JSON": json.dumps({"cybermed": ["preview@example.test"]}),
    }.items():
        monkeypatch.setenv(k, v)
    fake = Mock()
    conn = fake.return_value
    reply = conn.getresponse.return_value
    reply.status = 200
    reply.headers = Message()
    reply.headers["Content-Type"] = "application/json; charset=utf-8"
    reply.read.return_value = json.dumps({"ok": True, "emails": ["One@example.test","two@example.test"],
                                          "unsubscribe": ["c"*64, "d"*64]}).encode()
    monkeypatch.setattr(sub.http.client, "HTTPSConnection", fake)
    return fake, conn, reply


def test_dynamic_delivery_and_static_isolation(configured, monkeypatch, capsys):
    fake, conn, _ = configured
    assert emailer._delivery_recipients("cybermed","daily","test")[0] == ["preview@example.test"]
    assert emailer._delivery_recipients("cyberlurch","daily","real")[0] == ["other@example.test"]
    assert cybermed_teams._profiles("test")[0][0] == "preview@example.test"
    fake.assert_not_called()
    monkeypatch.setenv("EMAIL_DISCLOSE_RECIPIENTS", "1")
    smtp = Mock()
    smtp.return_value.sendmail.return_value = {}
    monkeypatch.setattr(emailer.smtplib, "SMTP", smtp)
    emailer.send_markdown("Cybermed", "## Top Picks\n\nClinical result.")
    fake.assert_called_once_with("democrit.org", timeout=15)
    method, path, body, headers = conn.request.call_args.args
    assert (method, path) == ("POST", "/cybermed/subscriptions.php")
    assert headers["X-Cybermed-Key"] == "a"*64
    assert json.loads(body) == {"action":"audience", "cadence":"daily", "with_unsubscribe":True}
    calls = smtp.return_value.sendmail.call_args_list
    assert len(calls) == 2 and smtp.call_count == 1
    ids = set()
    for call, recipient, symbol, other in zip(calls, ["one@example.test", "two@example.test"], "cd", "dc"):
        _, recipients, text = call.args
        msg = message_from_string(text, policy=policy.default)
        assert recipients == [recipient] and msg["To"] == recipient
        assert msg["Cc"] is msg["Bcc"] is None
        ids.add(msg["Message-ID"])
        personal = sub.STOP + symbol*64
        assert str(msg["List-Unsubscribe"]).strip() == "<"+personal+">"
        parts = list(msg.iter_parts())
        assert len(parts) == 2
        for part in parts:
            body = part.get_content()
            assert body.count(personal) == 1 and sub.MANAGE in body
            assert "Avprenumerera" in body and other*64 not in body and "@example.test" not in body
            assert body.index("Clinical result.") < body.index(sub.MANAGE) < body.index(personal)
    assert len(ids) == 2
    output = capsys.readouterr().out + path_for("DELIVERY_JOURNAL_PATH").read_text()
    output += "".join(p.read_text() for p in Path(os.environ["REPORT_DIR"]).rglob("*.json"))
    assert "@example.test" not in output and all(s*64 not in output for s in "acd")
    monkeypatch.delenv("CYBERMED_AUDIENCE_KEY")
    with pytest.raises(RuntimeError):
        emailer._delivery_recipients("cybermed","daily","real")
    monkeypatch.delenv("CYBERMED_MANAGED")
    assert emailer._delivery_recipients("cybermed","daily","real")[0] == ["withdrawn@example.test"]


@pytest.mark.parametrize("status,payload", [
    (301, b"{}"), (403, b"{}"), (500, b"private@example.test"),
    (200, b'{"ok":true,"emails":["private@example.test"],"emails":[]}'),
    (200, b'{"ok":true,"emails":["x@example.test,other@example.test"]}'),
    (200, b'{"ok":false,"error":"private@example.test"}'),
    (200, b'{"ok":true,"emails":null}'), (200, b"x"*(sub._LIMIT+1))])
def test_fail_closed_without_following_or_leaking(configured, status, payload, monkeypatch, capsys):
    _, conn, reply = configured
    reply.status, reply.read.return_value = status, payload
    smtp = Mock()
    monkeypatch.setattr(emailer.smtplib, "SMTP", smtp)
    with pytest.raises((RuntimeError, ValueError)) as caught:
        emailer.send_markdown("Cybermed","No recipients")
    smtp.assert_not_called()
    assert conn.request.call_count == 1
    conn.close.assert_called_once()
    assert "example.test" not in str(caught.value) + capsys.readouterr().out
    assert "operational_recipients_invalid" in operational_readiness._configuration("cybermed", "daily")


def test_empty_platform_audience_skips_no_receipt_or_replay(configured, monkeypatch):
    _, _, reply = configured
    reply.read.return_value = b'{"ok":true,"emails":[]}'
    assert not operational_readiness._configuration("cybermed","daily")
    smtp = Mock()
    monkeypatch.setattr(emailer.smtplib, "SMTP", smtp)
    def generate():
        main._record_generation("Daily", "Body")
        main._queue_report("Daily", "Body", no_markers=True)
    monkeypatch.setattr(main, "_main", generate)
    main.main()
    smtp.assert_not_called()
    reply.read.return_value = b'{"ok":true,"emails":[],"unsubscribe":[]}'
    assert sub.audience("weekly", stop_links={}) == []
    row = next(iter(delivery.load_journal(path_for("DELIVERY_JOURNAL_PATH"))["editions"].values()))
    assert delivery.clinical_skip(row) and row["category"] == "no_active_subscribers" and not row["recovery"]
    assert delivery.clinical_skip(dict(row, category="empty_report_policy"))
    for change in (dict(report_key="cyberlurch"), dict(category="send_disabled"), dict(smtp_phase="handoff_started"),
                   dict(status="failed"), dict(accepted=["x"]), dict(state_persisted=True)):
        assert not delivery.clinical_skip(dict(row, **change))
    delivery.verify_reports(Path(os.environ["REPORT_DIR"]), "cybermed", ["daily"], mode="real", send_required=True)


def test_managed_team_not_legacy(configured, monkeypatch):
    _, conn, reply = configured
    monkeypatch.setenv("TEAM_SUBSCRIPTIONS_JSON","invalid")
    row = {"email":"one@example.test", "full":[], "areas":["renal"], "cadence":"monthly",
           "confirmed":True, "enabled":True}
    del row["full"]
    reply.read.return_value = json.dumps({"ok":True,"recipients":[row]}).encode()
    assert cybermed_teams._profiles("real") == [("one@example.test","monthly",{"renal"})]
    assert json.loads(conn.request.call_args.args[2]) == {"action":"audience","cadence":"topics"}
    with pytest.raises(ValueError):
        run_team_editions.mode_for(dict(GITHUB_REPOSITORY="Cyberlurch/NewsAgent2", GITHUB_REF="refs/heads/main",
            GITHUB_EVENT_NAME="workflow_dispatch", REQUEST="test", GITHUB_RUN_ATTEMPT="1", CYBERMED_AUDIENCE_KEY="x"))


@pytest.fixture
def migration(configured, monkeypatch):
    for name in ("CYBERMED_MANAGED","CYBERMED_AUDIENCE_KEY","TEST_RECIPIENTS_CONFIG_JSON"):
        monkeypatch.delenv(name)
    for k,v in dict(GITHUB_REPOSITORY="Cyberlurch/NewsAgent2", GITHUB_REF="refs/heads/main",
                    GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_RUN_ATTEMPT="1",
                    EMAIL_MODE="none", SEND_EMAIL="0", CYBERMED_IMPORT_KEY="b"*64).items():
        monkeypatch.setenv(k,v)
    return configured


def test_migration_merged_confirmed_cybermed_only(migration, monkeypatch, capsys):
    _, conn, reply = migration
    monkeypatch.setenv("CYBERMED_VERIFY_COUNTS", "true")
    monkeypatch.setenv("CYBERMED_IMPORT_COUNTS", json.dumps(dict(daily=1, weekly=1, monthly=1, total=3)))
    monkeypatch.setenv("RECIPIENTS_CONFIG_JSON",json.dumps({
        "cybermed":{"daily":["One@example.test","one@example.test"],"weekly":["two@example.test"],
                    "monthly":["one@example.test"]}, "cyberlurch":["other@example.test"]}))
    row = {"email":"ONE@example.test","areas":["renal","resp"],"cadence":"monthly","confirmed":True,"enabled":True}
    monkeypatch.setenv("TEAM_SUBSCRIPTIONS_JSON",json.dumps({"version":2,"recipients":[
        row,dict(row,email="three@example.test"),dict(row,email="four@example.test",confirmed=False)]}))
    reply.read.return_value = b'{"ok":true,"imported":3,"skipped":0}'
    assert sub.import_once() == (3,0)
    _,_,body,headers = conn.request.call_args.args
    assert headers["X-Cybermed-Key"] == "b"*64
    assert json.loads(body) == {"action":"import","profiles":[
        {"email":"one@example.test","full":["daily","monthly"],"areas":["renal","resp"],"cadence":"monthly"},
        {"email":"two@example.test","full":["weekly"],"areas":[],"cadence":"weekly"},
        {"email":"three@example.test","full":[],"areas":["renal","resp"],"cadence":"monthly"}]}
    assert "@example.test" not in capsys.readouterr().out
    for name,value in (("GITHUB_REF","refs/heads/dev"),("GITHUB_RUN_ATTEMPT","2"),("GITHUB_EVENT_NAME","schedule"),
                       ("SEND_EMAIL","1"),("TEST_RECIPIENTS_CONFIG_JSON","{}"),("CYBERMED_MANAGED","1"),
                       ("RECIPIENTS_CONFIG_JSON","{")):
        with monkeypatch.context() as m:
            m.setenv(name,value)
            with pytest.raises((RuntimeError,ValueError)):
                sub.import_once()
    conn.request.assert_called_once()


def test_no_mail_or_outputs_for_migration_workflow():
    yaml_text = Path(".github/workflows/cybermed-subscription-import.yml").read_text()
    data = yaml.load(yaml_text, Loader=yaml.BaseLoader)
    assert list(data["on"]) == ["workflow_dispatch"]
    inputs = data["on"]["workflow_dispatch"]["inputs"]
    assert set(inputs) == {"verify_counts"} and inputs["verify_counts"]["type"] == "boolean"
    assert "inputs.verify_counts && secrets.CYBERMED_IMPORT_COUNTS" in yaml_text
    assert "RECIPIENTS_JSON_CYBERMED" not in yaml_text
    assert data["permissions"] == {"contents":"read"}
    assert "refs/heads/main" in yaml_text and "github.run_attempt == 1" in yaml_text
    assert not any(t in yaml_text for t in ("SMTP_","upload-artifact","TEST_RECIPIENTS","CYBERMED_AUDIENCE_KEY"))


def test_migration_requires_explicit_lists_and_validates_every_address(migration, monkeypatch, capsys):
    fake, _, _ = migration
    rows = ["demo@example.test"]
    config = dict(daily=rows, weekly=[], monthly=[])
    monkeypatch.setenv("RECIPIENTS_JSON_CYBERMED_DAILY", json.dumps(rows))
    monkeypatch.setenv("EMAIL_TO", rows[0])
    for data in (
        None, rows, {"default": rows}, {"cyberlurch": config}, {"cybermed": rows},
        {"cybermed": {"daily": rows}}, {"cybermed": dict(config, all=rows)},
        {"cybermed": config, "cybermed_weekly": rows}, {"cybermed": config, "all": rows},
        {"cybermed": dict(config, weekly=rows[0])}, {"cybermed": dict(config, monthly=None)},
        *({"cybermed": dict(config, weekly=[rows[0], invalid])}
          for invalid in ("", "bad", None, True, 9, {}, rows, rows[0]+"\n")),
    ):
        monkeypatch.setenv("RECIPIENTS_CONFIG_JSON", json.dumps(data))
        with pytest.raises(ValueError):
            sub.import_once()
    monkeypatch.setenv("RECIPIENTS_CONFIG_JSON", '{"cybermed":{"daily":[],"daily":[],"weekly":[],"monthly":[]}}')
    with pytest.raises(ValueError, match="duplicate_key"):
        sub.import_once()
    fake.assert_not_called()
    assert not capsys.readouterr().out


def test_migration_private_counts_verified_before_first_post(migration, monkeypatch, capsys):
    fake, conn, reply = migration
    rows = ["demo@example.test", "DEMO@example.test"]
    monkeypatch.setenv("RECIPIENTS_CONFIG_JSON", json.dumps({
        "cybermed": dict(daily=rows, weekly=[], monthly=rows)}))
    monkeypatch.setenv("CYBERMED_VERIFY_COUNTS", "true")
    expected = dict(daily=1, weekly=0, monthly=1, total=1)
    for invalid in ("", "{}", "[]", json.dumps(dict(expected, daily=True)),
                    json.dumps(dict(expected, total="1")), json.dumps(dict(expected, weekly=0.0)),
                    *(json.dumps(dict(expected, **{key: 2})) for key in expected)):
        monkeypatch.setenv("CYBERMED_IMPORT_COUNTS", invalid)
        with pytest.raises(ValueError):
            sub.import_once()
    fake.assert_not_called()
    monkeypatch.setenv("CYBERMED_IMPORT_COUNTS", json.dumps(expected))
    reply.read.return_value = b'{"ok":true,"imported":1,"skipped":0}'
    assert sub.import_once() == (1, 0)
    assert json.loads(conn.request.call_args.args[2])["profiles"][0]["full"] == ["daily", "monthly"]
    assert not capsys.readouterr().out


def test_migration_distribution_no_cross_report_members(migration, monkeypatch):
    _, conn, reply = migration
    weekly = [f"member{i}@example.test" for i in range(7)]
    monkeypatch.setenv("RECIPIENTS_CONFIG_JSON",json.dumps({
        "cybermed":{"daily":[weekly[0].upper()],"weekly":weekly,"monthly":[weekly[0]]},
        "cyberlurch":{"daily":["wrong@example.test"],"weekly":["wrong@example.test"]}}))
    reply.read.return_value = b'{"ok":true,"imported":7,"skipped":0}'
    assert sub.import_once() == (len(weekly), 0)
    rows = json.loads(conn.request.call_args.args[2])["profiles"]
    assert {row["email"] for row in rows} == set(weekly)
    assert [sum(c in r["full"] for r in rows) for c in sub.CADENCES] == [1,len(weekly),1]
    assert all(not row["areas"] for row in rows)


def test_lost_configuration_never_restores_a_static_list(configured, monkeypatch):
    _, conn, _ = configured
    monkeypatch.delenv("CYBERMED_AUDIENCE_KEY")
    monkeypatch.setenv("TEAM_SUBSCRIPTIONS_JSON",json.dumps({"version":2,"recipients":[
        {"email":"old@example.test","enabled":True,"confirmed":True,"areas":["renal"],"cadence":"daily"}]}))
    for cadence in (*sub.CADENCES,"yearly"):
        with pytest.raises(RuntimeError, match="subscription_service_unavailable"):
            emailer._delivery_recipients("cybermed",cadence,"real")
    with pytest.raises(RuntimeError, match="subscription_service_unavailable"):
        cybermed_teams._profiles("real")
    conn.request.assert_not_called()


def test_import_failure_categories_never_expose_input():
    assert sub._failure_category(RuntimeError("invalid_import_counts")) == "invalid_import_counts"
    assert sub._failure_category(ValueError("unknown@example.test")) == "internal"
    assert sub._failure_category(Exception("import_https", "sensitive")) == "internal"
    assert sub._failure_category(json.JSONDecodeError("sensitive", "private", 0)) == "configuration_json"


@pytest.mark.parametrize("status,category", [
    (400, "import_request"), (403, "import_authorization"), (409, "import_already_imported"),
    (429, "import_throttle"), (503, "import_storage"), (302, "import_http"),
])
def test_import_http_errors_are_fixed_labels(migration, status, category):
    _, _, reply = migration
    reply.status = status
    reply.read.return_value = b"private@example.test"
    with pytest.raises(RuntimeError) as err:
        sub._post("import", {"profiles": []})
    assert sub._failure_category(err.value) == category
    reply.read.assert_not_called()


@pytest.mark.parametrize("tokens", [None, [], ["c"*64], ["c"*64]*2, ["c"*64, "x"*64],
                                     ["c"*64, 42], ["c"*64, "d"*64+"\n"]])
def test_malformed_stop_links_fail_before_smtp(configured, monkeypatch, tokens):
    _, _, reply = configured
    data = {"ok": True, "emails": ["a@example.test", "b@example.test"]}
    if tokens is not None:
        data["unsubscribe"] = tokens
    reply.read.return_value = json.dumps(data).encode()
    smtp = Mock()
    monkeypatch.setattr(emailer.smtplib, "SMTP", smtp)
    with pytest.raises(RuntimeError, match="invalid_subscription_response"):
        emailer.send_markdown("Cybermed", "Clinical report")
    smtp.assert_not_called()


def test_personal_delivery_retries_only_verified_rejection(configured, monkeypatch):
    _, _, reply = configured
    addresses = ["one@example.test", "two@example.test", "three@example.test"]
    reply.read.return_value = json.dumps({"ok": True, "emails": addresses,
                                          "unsubscribe": [v*64 for v in "cde"]}).encode()
    smtp = Mock()
    send = smtp.return_value.sendmail
    send.side_effect = [{}, smtplib.SMTPRecipientsRefused({addresses[1]: (550,b"5.1.1 rejected")}), {}, {}]
    monkeypatch.setattr(emailer.smtplib, "SMTP", smtp)
    with pytest.raises(delivery.DeliveryError) as err:
        emailer.send_markdown("Cybermed", "Clinical report")
    result = err.value.result
    assert result.status == "partially_accepted" and len(result.accepted) == 2
    assert len(result.rejected) == 1 and result.rejected == result.hard_bounces
    assert not result.unknown
    result = emailer.send_markdown("Cybermed", "Clinical report", retry_rejected=True)
    assert result.status == "accepted_by_smtp" and len(result.accepted) == 3
    assert [c.args[1] for c in send.call_args_list] == [[a] for a in addresses+[addresses[1]]]
    original, retried = [message_from_string(send.call_args_list[i].args[2], policy=policy.default)
                         for i in (1, 3)]
    assert original["Message-ID"] == retried["Message-ID"]
    assert sub.STOP+"d"*64 in retried["List-Unsubscribe"]


@pytest.mark.parametrize("error", [TimeoutError(), {"stranger@example.test": (550,b"rejected")}, None])
def test_uncertain_individual_delivery_preserves_prior_acceptance(configured, monkeypatch, error):
    smtp = Mock()
    send = smtp.return_value.sendmail
    send.side_effect = [{}, error]
    monkeypatch.setattr(emailer.smtplib, "SMTP", smtp)
    for retry in (False, True):
        with pytest.raises(delivery.DeliveryError) as err:
            emailer.send_markdown("Cybermed", "Clinical report", retry_rejected=retry)
        result = err.value.result
        assert result.status == "outcome_unknown" and len(result.accepted) == len(result.unknown) == 1
        assert not result.rejected
    assert send.call_count == 2


def test_personalised_team_message_uses_only_own_stop_link(configured, monkeypatch):
    from datetime import date
    from tools import cybermed_teams as teams
    _, conn, reply = configured
    monkeypatch.setenv("GITHUB_REF", "refs/heads/main")
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    rows = [{"email": who+"@example.test", "areas":["renal"], "cadence":cadence,
             "confirmed":True, "enabled":True} for who, cadence in (("one","monthly"), ("two","weekly"))]
    reply.read.return_value = json.dumps({"ok":True,"recipients":rows,"unsubscribe":["c"*64,"d"*64]}).encode()
    monkeypatch.setattr(teams, "_today", lambda:date(2026,12,25))
    monkeypatch.setattr(teams, "_held", lambda *_:set())
    monkeypatch.setattr(teams, "_library", lambda:({}, []))
    monkeypatch.setattr(teams, "select", lambda *_:[{}])
    monkeypatch.setattr(teams, "_markdown", lambda *_:"Clinical report")
    send = Mock(return_value=True)
    monkeypatch.setattr(teams, "_send", send)
    assert teams.run("real", lambda _: True)["accepted"] == 1
    assert json.loads(conn.request.call_args.args[2]) == {"action":"audience","cadence":"topics","with_unsubscribe":True}
    msg = message_from_bytes(send.call_args.args[-1], policy=policy.default)
    assert msg["To"] == "two@example.test"
    assert str(msg["List-Unsubscribe"]).strip() == "<"+sub.STOP+"d"*64+">"
    for part in msg.iter_parts():
        body = part.get_content()
        assert "Avprenumerera" in body and sub.STOP+"d"*64 in body and "c"*64 not in body
        assert body.count(sub.MANAGE) == 1
