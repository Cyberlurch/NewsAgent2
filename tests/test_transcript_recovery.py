"""Offline Cyberlurch recovery. No provider, SMTP or model traffic."""
from datetime import datetime, timedelta
from email.utils import format_datetime
import json
import os
from pathlib import Path
from unittest.mock import Mock

import pytest
import requests

from newsagent2 import emailer, main, managed_transcripts
from newsagent2.cyberlurch_candidates import Candidates, FIELD
from newsagent2.run_context import path_for
from newsagent2.state_manager import is_processed, load_state
from newsagent2.youtube_content_providers import ProviderResult, fetch_video_content
from newsagent2.youtube_source import configured_identity
from test_cyberlurch_candidates import NOW, configure_cli, select, video

TEXT = "The original recording explains how the council chose a water supplier. " * 15


def response(code, *, retry_after="", body=None):
    resp = Mock(status_code=code, headers={"Retry-After": retry_after}, content=b"json")
    resp.json.return_value = body or {}
    return resp


@pytest.fixture
def provider(monkeypatch):
    monkeypatch.setenv("YOUTUBE_TRANSCRIPT_PROVIDER", "transcriptapi")
    monkeypatch.setenv("YOUTUBE_TRANSCRIPT_API_KEY", "dummy-offline")
    monkeypatch.setenv("MANAGED_TRANSCRIPT_IGNORE_RETRY_STATE", "0")
    monkeypatch.setenv("YOUTUBE_CONTENT_CACHE_TEXT", "0")
    monkeypatch.setenv("CYBERLURCH_CONTENT_PROVIDERS", "managed_transcript,metadata_only")
    monkeypatch.setattr(managed_transcripts, "_utc_now", lambda: NOW)
    get = Mock()
    monkeypatch.setattr(managed_transcripts.requests, "get", get)
    return get


def fetch(iid, diag, description=""):
    return fetch_video_content(video_id=iid, video_url=f"https://www.youtube.com/watch?v={iid}",
                               description=description, diagnostics=diag)


def pending(now=NOW, age=0):
    c = Candidates({"reports": {}}, now, {})
    c.collect([video("retry", age=age)])
    c.attempted("retry")
    return c


@pytest.mark.parametrize("failure", [response(408), response(503), requests.Timeout("private detail")])
def test_timeout_next_daily_prioritized_and_billable_at_most_once_per_edition(provider, monkeypatch, failure):
    provider.side_effect = [failure, response(200, body={"video_id": "retry", "transcript": TEXT})]
    diag = {}
    first = pending()
    result = fetch("retry", diag)
    assert first.defer_or_finish("retry", result, pool_size=14)
    assert not first.collect([])
    assert not fetch("retry", diag).text and provider.call_count == 1
    assert "private detail" not in str(diag)
    tomorrow = NOW + timedelta(days=1)
    monkeypatch.setattr(managed_transcripts, "_utc_now", lambda: tomorrow)
    second = Candidates(first.state, tomorrow, {})
    rows = second.collect([{**video(i), "published_at": tomorrow} for i in range(50)])
    picked = select(rows)
    assert len(picked) == 14 and picked[0]["id"] == "retry"
    assert picked[0]["selection_reason"] == "transcript_recovery"
    second.attempted("retry")
    diag = {}
    result = fetch("retry", diag)
    assert not second.defer_or_finish("retry", result, pool_size=14)
    assert second.counts["transcript_retries_attempted"] == second.counts["transcripts_recovered"] == 1
    assert diag["managed_transcript_attempted_total"] == 1 and provider.call_count == 2
    assert result.source == "managed_transcript" and result.text == TEXT.strip()
    assert not fetch("retry", diag).text and provider.call_count == 2
    for name in ("YOUTUBE_CONTENT_CACHE_PATH", "YOUTUBE_TRANSCRIPT_ATTEMPTS_PATH", "STATE_PATH"):
        content = path_for(name).read_text()
        assert "water supplier" not in content and "_transcript_retry" not in content


@pytest.mark.parametrize("status", [401, 403, 404, 429])
def test_non_transient_errors_do_not_hold_links_and_auth_quota_pause_run(provider, status):
    provider.return_value = response(status, retry_after="172800")
    c = pending()
    diag = {}
    assert not c.defer_or_finish("retry", fetch("retry", diag), pool_size=14)
    fetch("other", diag)
    assert provider.call_count == (2 if status == 404 else 1)
    if status == 429:
        row = managed_transcripts._load_attempts()["attempts"]["transcriptapi:retry"]
        assert datetime.fromisoformat(row["retry_after_utc"]) == NOW + timedelta(days=2)


def test_late_retry_after_and_conflicting_video_cannot_generate_transcript(provider):
    provider.side_effect = [response(503, retry_after=format_datetime(NOW + timedelta(days=7))),
                            response(200, body={"videoId": "unrelated", "transcript": TEXT})]
    c = pending()
    diag = {}
    assert not c.defer_or_finish("retry", fetch("retry", diag), pool_size=14)
    assert not fetch("other", diag).text
    assert diag["provider_error_kind_by_name"]["managed_transcript"] == {"http_503": 1, "video_mismatch": 1}
    assert not path_for("YOUTUBE_CONTENT_CACHE_PATH").exists()


def test_valid_description_beats_deferral_without_claiming_recovery(provider, monkeypatch):
    monkeypatch.setenv("CYBERLURCH_CONTENT_PROVIDERS", "managed_transcript,description,metadata_only")
    provider.return_value = response(408)
    result = fetch("retry", {}, TEXT)
    c = pending()
    assert result.source == "description"
    assert not c.defer_or_finish("retry", result, pool_size=14)
    assert c.counts["transcripts_recovered"] == 0


def test_repeated_timeout_returns_link_and_never_ignores_budget(provider, monkeypatch):
    monkeypatch.setenv("MANAGED_TRANSCRIPT_MAX_VIDEOS_PER_RUN", "1")
    provider.return_value = response(408)
    c = pending()
    assert c.defer_or_finish("retry", fetch("retry", {}), pool_size=14)
    tomorrow = NOW + timedelta(days=1)
    monkeypatch.setattr(managed_transcripts, "_utc_now", lambda: tomorrow)
    second = Candidates(c.state, tomorrow, {})
    second.collect([])
    second.attempted("retry")
    diag = {}
    assert not second.defer_or_finish("retry", fetch("retry", diag), pool_size=14)
    assert second.counts["transcript_retries_attempted"] == 1 and not second.counts["transcripts_recovered"]
    assert not fetch("other", diag).text and diag["managed_transcript_skipped_budget_total"] == 1
    assert provider.call_count == 2


def test_never_empty_edition_exceed_two_deferrals_or_miss_weekend_expiry():
    result = ProviderResult("empty", "", "metadata_only", error_kind="http_408",
                            retry_after_utc=(NOW + timedelta(hours=6)).isoformat())
    assert not pending().defer_or_finish("retry", result, pool_size=1)
    assert not pending(age=49).defer_or_finish("retry", result, pool_size=14)
    friday = NOW + timedelta(days=1)
    assert friday.weekday() == 4
    assert not pending(friday).defer_or_finish("retry", result, pool_size=14)
    c = Candidates({"reports": {}}, NOW, {})
    rows = c.collect([video(i) for i in range(14)])
    for row in rows:
        c.attempted(row["id"])
        c.defer_or_finish(row["id"], result, pool_size=len(rows))
    assert c.counts["transcripts_deferred"] == 2 and c.counts["metadata_only_after_fallbacks"] == 14


def test_retry_cannot_reactivate_channels_or_follow_reassigned_handle():
    ch = {"name": "Flood", "url": "https://youtube.com/@flood", "channel_id": "UC" + "1" * 22}
    c = Candidates({"reports": {}}, NOW, {})
    c.collect([{**video("retry"), "channel_identity": configured_identity(ch).public()}])
    c.attempted("retry")
    next_day = Candidates(c.state, NOW + timedelta(days=1), {})
    assert not next_day.collect([], channels=[])
    assert not next_day.collect([], channels=[{**ch, "enabled": False}])
    assert not next_day.collect([], channels=[{**ch, "channel_id": "UC" + "2" * 22}])
    assert next_day.collect([], channels=[ch])[0]["id"] == "retry"


def test_recovery_respects_topics_and_does_not_promote_unrecovered_metadata():
    rows = [{**video(i), "content_status": "full_text"} for i in range(12)]
    rows += [{**video("link"), "_transcript_retry": True, "content_status": "metadata_only"},
             {**video("retried", age=24), "_transcript_retry": True, "content_status": "full_text"},
             {**video("small", "Small", "Theology", age=12), "content_status": "full_text"}]
    picked = select(rows, n=12, deep=0)
    assert {r["id"] for r in picked}.intersection({"link", "retried", "small"}) == {"retried", "small"}


def test_cli_deferred_id_excluded_from_first_delivery_then_only_it_is_retried(
        monkeypatch, tmp_path, freeze_clock, provider):
    from conftest import accepted_sender_stub
    configure_cli(monkeypatch, tmp_path, freeze_clock, channels=1, count=2, mode="real")
    monkeypatch.setenv("SEND_EMAIL", "1")
    monkeypatch.setenv("DELIVERY_RECIPIENT_HMAC_KEY", "offline-recipient-key-for-testing-only-32")
    monkeypatch.setattr(main, "current_audience_refs", lambda *a: {"a" * 64})
    monkeypatch.setattr(emailer, "current_audience_refs", lambda *a: {"a" * 64})
    monkeypatch.setattr(main, "fetch_video_content", fetch_video_content)
    deliveries = []
    def sender(*args, **kw):
        deliveries.append({r["id"] for r in kw["finalization"]["items_all_new"]})
        return accepted_sender_stub(*args, **kw)
    monkeypatch.setattr(main, "send_markdown", sender)
    provider.side_effect = [response(408), response(404), response(408)]
    main.main()
    state = load_state(str(path_for("STATE_PATH")))
    assert not is_processed(state, "cyberlurch", "youtube", "Channel0-0")
    assert is_processed(state, "cyberlurch", "youtube", "Channel0-1")
    assert state[FIELD]["records"]["Channel0-0"]["stage"] == "selected"
    diag_file = Path(os.environ["REPORT_DIR"]) / "cyberlurch_youtube_diagnostics.json"
    assert json.loads(diag_file.read_text())["daily_candidate_counts"]["transcripts_deferred"] == 1
    main.main()
    assert len(deliveries) == 1
    tomorrow = NOW + timedelta(days=1)
    monkeypatch.setattr(managed_transcripts, "_utc_now", lambda: tomorrow)
    freeze_clock(tomorrow.isoformat())
    main.main()
    assert deliveries == [{"Channel0-1"}, {"Channel0-0"}]
    assert provider.call_count == 3
    assert json.loads(diag_file.read_text())["daily_candidate_counts"]["transcript_retries_attempted"] == 1
