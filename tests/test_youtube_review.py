"""Public YouTube response shapes from the December source review. Offline only."""
from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import MagicMock

import pytest

from newsagent2 import collectors_youtube as yt, collectors_youtube_api as api
from newsagent2 import collectors_youtube_rss as rss, youtube_source as source
from newsagent2.main import load_channels_config


CID = "UC" + "a" * 22
OTHER = "UC" + "b" * 22
NOW = datetime(2026, 12, 25, 12, tzinfo=timezone.utc)
VID = "ABCDEFGHI_1"
CHANNEL = {"name": "Example", "url": "https://www.youtube.com/@example", "channel_id": CID}
ENTRY = f"""<entry>
  <id>yt:video:{VID}</id><yt:videoId>{VID}</yt:videoId>
  <yt:channelId>{CID}</yt:channelId>
  <link rel="alternate" href="https://www.youtube.com/shorts/{VID}"/>
  <title>New video</title>
  <published>2026-12-25T09:00:00Z</published><updated>2026-12-25T09:30:00Z</updated>
</entry>"""


def listing(entries=ENTRY, *, root_id=CID[2:], owner=CID):
    xml = f"""<feed xmlns="http://www.w3.org/2005/Atom" xmlns:yt="http://www.youtube.com/xml/schemas/2015">
      <id>yt:channel:{root_id}</id><yt:channelId>{root_id}</yt:channelId>
      <author><uri>https://www.youtube.com/channel/{owner}</uri></author>{entries}
    </feed>"""
    response = NS(status_code=200, text=xml, raise_for_status=lambda: None)
    client = NS(get=lambda *args, **kwargs: response)
    return rss.list_recent_videos_rss(CHANNEL, now_utc=NOW, client=client, allow_api=False)


@pytest.mark.parametrize("root_id", [CID, CID[2:]])
def test_feed_accepts_official_prefix_variants_and_normalizes_duplicate_shorts(root_id):
    feed = listing(ENTRY * 2, root_id=root_id)
    assert feed.status == "items" and len(feed) == 1
    assert feed[0]["published_at"] == NOW.replace(hour=9)
    assert feed[0]["url"] == f"https://www.youtube.com/watch?v={VID}"


def test_root_prefix_rule_does_not_weaken_uploader_checks():
    assert listing(root_id=OTHER[2:]).status == "identity_conflict"
    assert listing(owner=OTHER).status == "identity_conflict"
    assert listing(ENTRY.replace(CID, CID[2:])).status == "identity_conflict"
    assert listing(ENTRY + ENTRY.replace(CID, OTHER)).status == "identity_conflict"


@pytest.mark.parametrize("link", [
    "https://example.org/watch?v=" + VID,
    "https://www.youtube.com/watch?v=OtherVideo1",
    "https://www.youtube.com/watch?v=12345678901&amp;v=" + VID,
])
def test_foreign_or_inconsistent_link_is_not_used_for_acquisition(link):
    invalid = ENTRY.replace("https://www.youtube.com/shorts/" + VID, link)
    assert listing(invalid).status == "parse_error"
    assert [r["id"] for r in listing(invalid + ENTRY)] == [VID]


def test_edits_and_scheduled_uploads_do_not_enter_the_current_edition():
    assert listing(ENTRY.replace("published", "missing")).status == "parse_error"
    assert listing(ENTRY.replace("25T09:00", "01T09:00")).status == "outside_window"
    assert listing(ENTRY.replace("25T09:00", "25T12:15")).status == "outside_window"


def test_flat_listing_retains_unknown_date_for_api_without_inventing_publication(monkeypatch):
    monkeypatch.delenv("YTDLP_FULL_METADATA_ENRICHMENT", raising=False)
    downloader = MagicMock()
    downloader.return_value.__enter__.return_value.extract_info.return_value = {
        "channel_id": CID, "entries": [{"id": VID}, {"id": VID}, {"id": "future", "upload_date": "20261226"}]
    }
    monkeypatch.setattr(yt.yt_dlp, "YoutubeDL", downloader)
    rows = yt.list_recent_videos(CHANNEL["url"], now_utc=NOW)
    assert len(rows) == 1 and rows[0]["published_at"] is None
    assert rows[0]["uploader_channel_id"] == CID
    assert not downloader.call_args.args[0].get("nocheckcertificate")


def test_metadata_correction_at_date_boundary_uses_one_request(monkeypatch):
    monkeypatch.setenv("YTDLP_FULL_METADATA_ENRICHMENT", "1")
    downloader = MagicMock()
    extract = downloader.return_value.__enter__.return_value.extract_info
    extract.side_effect = [
        {"entries": [{"id": VID, "timestamp": NOW.timestamp() - 86460}]},
        {"id": VID, "timestamp": NOW.timestamp() - 86340},
    ]
    monkeypatch.setattr(yt.yt_dlp, "YoutubeDL", downloader)
    rows = yt.list_recent_videos(CHANNEL["url"], now_utc=NOW)
    assert len(rows) == 1 and extract.call_count == 2


def test_api_respects_requested_ids_and_does_not_confuse_child_rating_with_captions(monkeypatch):
    response = NS(content=b"{}", raise_for_status=lambda: None, json=lambda: {"items": [
        {"id": VID, "status": {"madeForKids": True}},
        {"id": "OtherVideo1", "snippet": {"title": "Unrequested"}},
    ]})
    monkeypatch.setattr(api.requests, "get", lambda *args, **kwargs: response)
    rows = api.fetch_video_snippets([VID, VID], "dummy", {})
    assert set(rows) == {VID} and rows[VID]["caption"] is None
    response.json = lambda: {"items": "invalid"}
    assert api.fetch_video_snippets([VID], "dummy", {}) == {}


def test_large_owner_page_must_match_root_metadata():
    def owner(cid):
        data = {"metadata": {"channelMetadataRenderer": {
            "externalId": CID, "vanityChannelUrl": CHANNEL["url"],
            "channelUrl": "https://www.youtube.com/channel/" + cid,
        }}}
        html = " " * 2_000_001 + "<script>var ytInitialData = " + json.dumps(data) + ";</script>"
        return source.owner_identity(html, CHANNEL["url"])
    assert owner(CID).channel_id == CID
    assert owner(OTHER).status == "conflict"


def test_active_sources_use_unique_ids_and_manual_subset_has_matching_owners():
    data = Path(__file__).resolve().parents[1] / "data"
    channels, _, _ = load_channels_config(str(data / "channels.json"))
    subset, _, _ = load_channels_config(str(data / "youtube_only.json"))
    assert all(source.configured_identity(c).status == "configured" for c in channels)
    assert len({c["channel_id"] for c in channels}) == len(channels)
    by_url = {c["url"]: c["channel_id"] for c in channels}
    assert all(by_url[c["url"]] == c["channel_id"] for c in subset)
    assert by_url["https://www.youtube.com/@end_time_headlines"] == "UCOKsAZ0DrWEZRxzLeHEcMFQ"
    assert by_url["https://www.youtube.com/@Blakwoodz"] == "UCCBw4Zr7ASXnGqAZohUl0Kg"
    assert "https://www.youtube.com/@profjiangclips" not in by_url
