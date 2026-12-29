"""The closing Monthly is a live dependency of automatic annual delivery."""
import json

import pytest

from newsagent2 import edition_plan, main
from newsagent2.cybermed_digest_store import make_cybermed_weekly_digest, prepare_cybermed_monthly_source_digests
from newsagent2.run_context import path_for


def _plan(monkeypatch, tmp_path, trigger, *, retry=False):
    day = "2027-01-05" if retry else "2027-01-04"
    instant = day + "T08:00:00Z"
    plan = edition_plan.make_plan(
        "cybermed", created_at=instant, job_started_at=instant, trigger=trigger,
        logical_date=day if trigger == "workflow_dispatch" else "", mode="real",
    )
    assert [row["cadence"] for row in plan["entries"]] == ["daily", "monthly", "yearly"]
    if retry:
        # A previous receipt can remove Monthly from the remaining plan.
        plan["already_finalized_editions"] = [plan["entries"].pop(1)["edition_id"]]
    assert edition_plan.validate_plan(plan)
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan))
    monkeypatch.setenv("NEWSAGENT_PLAN_PATH", str(path))
    monkeypatch.setenv("GITHUB_EVENT_NAME", trigger)
    monkeypatch.setenv("REPORT_KEY", "cybermed")
    monkeypatch.setenv("REPORT_MODE", "yearly")
    monkeypatch.setenv("EMAIL_MODE", "real")
    monkeypatch.delenv("GITHUB_RUN_ID", raising=False)


@pytest.mark.parametrize("trigger", ["schedule", "workflow_dispatch"])
@pytest.mark.parametrize("retry", [False, True])
def test_annual_waits_for_current_december_then_uses_it(monkeypatch, tmp_path, trigger, retry):
    _plan(monkeypatch, tmp_path, trigger, retry=retry)
    path = path_for("ROLLUPS_STATE_PATH")
    out = tmp_path / "reports"
    sent = []
    monkeypatch.setattr(main, "send_markdown", lambda *args: sent.append(args))

    def render():
        main._run_yearly_report(
            rollups_state_path=str(path), report_key="cybermed",
            base_report_title="Cybermed", base_report_subject="Cybermed",
            report_language="en", report_dir=str(out),
        )

    rows = [{"month": "2025-12", "top_items": [{"title": "Other year"}]},
            {"month": "2026-11", "top_items": [{"title": "November paper", "pmid": "11"}]}]
    with edition_plan.bind_entry("cybermed", "yearly") as entry:
        assert entry["period_end"] == "2026-12-31"
        only_foamed = {"month": "2026-12", "cybermed_items": [{"title": "Podcast", "source_type": "foamed"}],
                       "top_items": [{"title": "Ignored fallback", "source": "pubmed"}]}
        for missing in ([], [{"month": "2026-12", "cybermed_items": [], "top_items": []}], [only_foamed]):
            path.write_text(json.dumps({"reports": {"cybermed": rows + missing}}))
            with pytest.raises(RuntimeError, match="december_rollup_not_ready"):
                edition_plan.check_ready(entry)
            with pytest.raises(RuntimeError, match="december_rollup_not_ready"):
                render()
            assert not sent
        # Known historical gaps should not block a healthy new December.
        field = "cybermed_items" if retry else "top_items"
        rows.append({"month": "2026-12", field: [{"title": "December paper", "pmid": "12",
                                                "bottom_line": "A study result."}]})
        path.write_text(json.dumps({"reports": {"cybermed": rows}}))
        before = path.read_bytes()
        edition_plan.check_ready(entry)
        render()
        assert path.read_bytes() == before
    assert len(sent) == 1 and "December paper" in sent[0][1] and "Other year" not in sent[0][1]
    diag = json.loads((out / "cybermed_yearly_diagnostics.json").read_text())
    assert diag["cybermed_yearly_coverage_start"] == "2026-11-01"
    assert diag["cybermed_yearly_coverage_end"] == "2026-12-31"
    assert diag["cybermed_yearly_coverage_complete"] is False


def _week(start, end, rows):
    week = make_cybermed_weekly_digest(
        period_start=start, period_end=end, generated_at_utc="2026-12-30T06:00:00Z",
        source_digests=rows, pubmed_items=[{"title": "Paper", "source_daily_run_dates": [rows[0]["run_date"]]}],
        foamed_items=[], deep_dives=[], top_picks=[],
    )
    week.update(calendar_policy=edition_plan.POLICY, coverage_end=rows[-1]["run_date"])
    return week


@pytest.mark.parametrize("trigger", ["schedule", "workflow_dispatch"])
def test_december_waits_for_closing_week_but_accepts_earlier_gaps(monkeypatch, tmp_path, trigger):
    _plan(monkeypatch, tmp_path, trigger)
    entry = edition_plan.planned_entry("cybermed", "monthly")
    assert entry["period_start"] == "2026-12-01"
    dates = ["2026-12-23", "2026-12-28", "2026-12-29", "2026-12-30"]
    daily = [{"digest_id": "cybermed_daily_" + day, "run_date": day} for day in dates]
    path_for("CYBERMED_DAILY_DIGEST_STATE_PATH").write_text(json.dumps({"digests": daily}))
    weekly = path_for("CYBERMED_WEEKLY_DIGEST_STATE_PATH")
    before = _week("2026-12-21", "2026-12-25", daily[:1])
    for rows in ([before], [before, _week("2026-12-28", "2027-01-01", daily[1:-1])]):
        weekly.write_text(json.dumps({"digests": rows}))
        with pytest.raises(RuntimeError, match="december_closing_week_not_ready"):
            edition_plan.check_ready(entry)
    closing = _week("2026-12-28", "2027-01-01", daily[1:])
    weekly.write_text(json.dumps({"digests": [before, closing]}))
    edition_plan.check_ready(entry)
    # A rollup persisted on a previous attempt must meet the same constraint.
    row = {"month": "2026-12", "top_items": [{"title": "Paper", "source": "pubmed"}],
           "history_coverage": {"observed": dates[:-1]}}
    with pytest.raises(RuntimeError, match="december_closing_week_not_ready"):
        edition_plan.require_cybermed_december([row], 2026)
    row["history_coverage"]["observed"] = dates
    edition_plan.require_cybermed_december([row], 2026)
    # A cached success cannot paper over missing links in a current rollup.
    row["source_weekly_digest_ids"] = [before["digest_id"]]
    with pytest.raises(RuntimeError, match="december_closing_week_not_ready"):
        edition_plan.require_cybermed_december([row], 2026, weekly_rows=[before, closing], daily_rows=daily)
    row["source_weekly_digest_ids"].append(closing["digest_id"])
    edition_plan.require_cybermed_december([row], 2026, weekly_rows=[before, closing], daily_rows=daily)


def test_holiday_alone_does_not_make_a_week_belong_to_another_month(monkeypatch):
    row = _week("2026-12-28", "2027-01-01", [{"digest_id": "d", "run_date": "2026-12-30"}])
    store = {"digests": [row]}
    selected, _ = prepare_cybermed_monthly_source_digests(store, "2026-12")
    assert selected == [row]
    for source in (store, {"digests": []}):
        selected, diag = prepare_cybermed_monthly_source_digests(source, "2027-01")
        assert not selected
        assert diag["expected_weekly_periods"][0] == "2027-01-04..2027-01-08"
    # A Monday New Year's Eve is never a required Daily date.
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    edition_plan.require_december_closing_week("2029-12", {"observed": []})
    _, diag = prepare_cybermed_monthly_source_digests({"digests": []}, "2029-12")
    assert diag["expected_weekly_periods"][-1] == "2029-12-24..2029-12-28"
