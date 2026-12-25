from __future__ import annotations

import datetime as dt
import os
import re
from typing import Any, Dict, List
from urllib.parse import parse_qs, urlsplit

import feedparser
import requests

_VIDEO_ID = re.compile(r"[0-9A-Za-z_-]{8,64}")


def _diag_inc(diagnostics: dict[str, Any] | None, key: str, amount: int = 1) -> None:
    if diagnostics is not None:
        diagnostics[key] = int(diagnostics.get(key, 0) or 0) + amount


def _utc(value: dt.datetime | None) -> dt.datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.timezone.utc)
    return value.astimezone(dt.timezone.utc)


def _parse_feed_dt(value: Any) -> dt.datetime | None:
    if not value:
        return None
    if isinstance(value, str):
        try:
            text = value.strip().replace("Z", "+00:00")
            return _utc(dt.datetime.fromisoformat(text))
        except (ValueError, OverflowError):
            pass
    if isinstance(value, tuple) and len(value) >= 6:
        try:
            return dt.datetime(*value[:6], tzinfo=dt.timezone.utc)
        except (ValueError, TypeError, OverflowError):
            return None
    return None


def _video_id_from_entry(entry: Any) -> str:
    ids = set()
    for key in ("yt_videoid", "yt_videoId", "videoid", "id"):
        val = str(getattr(entry, key, "") or "").strip()
        if val.startswith("yt:video:"):
            val = val.rsplit(":", 1)[-1]
        if _VIDEO_ID.fullmatch(val):
            ids.add(val)
    link = str(getattr(entry, "link", "") or "").strip()
    # Atom parsers can expose a bare <id> as the link when no alternate
    # URL is given. Never use an arbitrary feed URL for later acquisition.
    if link and link != getattr(entry, "id", None):
        try:
            uri = urlsplit(link)
            if uri.scheme not in {"https", "http"} or uri.netloc.lower() not in {
                "www.youtube.com", "youtube.com", "m.youtube.com",
            }:
                return ""
            if uri.path == "/watch":
                values = parse_qs(uri.query).get("v", [])
                if len(values) != 1:
                    return ""
                linked = values[0]
            elif uri.path.startswith(("/shorts/", "/live/")):
                linked = uri.path.split("/", 2)[2].rstrip("/")
            else:
                return ""
            if not _VIDEO_ID.fullmatch(linked):
                return ""
            ids.add(linked)
        except ValueError:
            return ""
    return ids.pop() if len(ids) == 1 else ""


def parse_youtube_rss(xml_text: str, *, hours: int = 24, max_items: int = 10, now_utc: dt.datetime | None = None) -> List[Dict[str, Any]]:
    return _parse_entries(feedparser.parse(xml_text or ""), hours, max_items, now_utc)


def _published(entry):
    return _parse_feed_dt(getattr(entry, "published", "")) or _parse_feed_dt(getattr(entry, "published_parsed", None))


def _parse_entries(feed, hours, max_items, now_utc):
    if max_items <= 0:
        return []
    if now_utc is None:
        now_utc = dt.datetime.now(dt.timezone.utc)
    else:
        now_utc = _utc(now_utc) or dt.datetime.now(dt.timezone.utc)
    cutoff = now_utc - dt.timedelta(hours=hours)
    channel_name = str(getattr(feed.feed, "title", "") or "").strip()
    out: List[Dict[str, Any]] = []
    seen = set()
    for entry in getattr(feed, "entries", []) or []:
        video_id = _video_id_from_entry(entry)
        if not video_id or video_id in seen:
            continue
        # A description edit is not evidence that an old upload is new.
        published = _published(entry)
        if published is None or not cutoff <= published <= now_utc:
            continue
        seen.add(video_id)
        updated = _parse_feed_dt(entry.get("updated")) or _parse_feed_dt(entry.get("updated_parsed"))
        title = str(getattr(entry, "title", "") or "").strip()
        url = f"https://www.youtube.com/watch?v={video_id}"
        summary = str(getattr(entry, "summary", "") or getattr(entry, "description", "") or "").strip()
        entry_channel = str(getattr(entry, "author", "") or channel_name).strip()
        out.append(
            {
                "id": video_id,
                "title": title,
                "channel": entry_channel,
                "published_at": published,
                "updated_at": updated,
                "url": url,
                "description": summary,
                "_metadata_source": "youtube_rss",
            }
        )
        if len(out) >= max_items:
            break
    return out


def resolve_identity(channel, *, timeout_s=10.0, diagnostics=None, client=None, allow_api=True):
    from .youtube_source import configured_identity, owner_identity, Identity, CHANNEL_ID
    identity = configured_identity(channel)
    if identity.status != "unresolved":
        return identity
    client = client or requests
    url = identity.source_url
    handle = url.rsplit("/@", 1)[-1] if "/@" in url else ""
    api_key = (os.getenv("YOUTUBE_API_KEY") or "").strip() if allow_api else ""
    # At most one forHandle request and one owner-page fallback. A failed API
    # request is counted separately from the video enrichment ID budget.
    if api_key and handle:
        _diag_inc(diagnostics, "youtube_identity_requests_total")
        try:
            response = client.get("https://www.googleapis.com/youtube/v3/channels",
                params={"part": "id", "forHandle": handle, "key": api_key}, timeout=timeout_s)
            response.raise_for_status()
            items = response.json().get("items", [])
            if len(items) == 1 and CHANNEL_ID.fullmatch(items[0].get("id", "")):
                return Identity("resolved", items[0]["id"], "for_handle", url)
            if len(items) > 1:
                return Identity("conflict", evidence="ambiguous_for_handle", source_url=url)
        except Exception:
            _diag_inc(diagnostics, "youtube_identity_errors_total")
    if url:
        _diag_inc(diagnostics, "youtube_identity_requests_total")
        try:
            response = client.get(url, timeout=timeout_s, headers={"User-Agent": "NewsAgent2/1.0"})
            response.raise_for_status()
            actual_url = getattr(response, "url", url)
            if isinstance(actual_url, str) and "consent." in actual_url:
                return Identity(evidence="consent", source_url=url)
            result = owner_identity(response.text or "", url)
            if result.status == "unresolved" and any(host in (response.text or "") for host in ("consent.youtube.com", "consent.google.com")):
                result.evidence = "consent"
            return result
        except requests.exceptions.SSLError:
            return Identity(evidence="tls_error", source_url=url)
        except Exception:
            _diag_inc(diagnostics, "youtube_identity_errors_total")
    return identity


def resolve_channel_id(channel: Dict[str, Any], *, timeout_s: float = 10.0, diagnostics=None) -> str:
    """Compatibility adapter; a legacy name cache is never verification."""
    result = resolve_identity(channel, timeout_s=timeout_s, diagnostics=diagnostics)
    return result.channel_id if result.status in {"configured", "resolved"} else ""


def list_recent_videos_rss(channel, *, hours=24, max_items=10, diagnostics=None, now_utc=None,
                           client=None, allow_api=True):
    from .youtube_source import Listing, Identity
    import xml.etree.ElementTree as ET
    _diag_inc(diagnostics, "rss_fallback_attempted_total")
    identity = resolve_identity(channel, diagnostics=diagnostics, client=client, allow_api=allow_api)
    if identity.status not in {"configured", "resolved"}:
        _diag_inc(diagnostics, "rss_fallback_resolution_failed_total")
        return Listing(status="identity_conflict" if identity.status == "conflict" else "identity_unresolved", identity=identity)
    client = client or requests
    http_status = None
    try:
        response = client.get("https://www.youtube.com/feeds/videos.xml", params={"channel_id": identity.channel_id},
                              timeout=10, headers={"User-Agent": "NewsAgent2/1.0"})
        http_status = response.status_code
        response.raise_for_status()
    except requests.exceptions.SSLError:
        _diag_inc(diagnostics, "rss_fallback_error_total")
        return Listing(status="tls_error", identity=identity)
    except Exception:
        _diag_inc(diagnostics, "rss_fallback_error_total")
        return Listing(status="access_blocked" if http_status in {403, 429} else "fetch_error", identity=identity, http_status=http_status)
    text = response.text or ""
    try:
        root = ET.fromstring(text)
        atom = "{http://www.w3.org/2005/Atom}"
        if root.tag != atom + "feed":
            raise ValueError("not_atom_feed")
        yt = "{http://www.youtube.com/xml/schemas/2015}"
        # YouTube emits the bare 22-character suffix on the feed root
        # and the full UC-prefixed ID on individual uploads.
        channel_id = identity.channel_id
        root_ids = {channel_id, channel_id[2:]}
        feed_id = root.findtext(atom + "id", "").strip()
        feed_uploader = root.findtext(yt + "channelId", "").strip()
        entries = root.findall(atom + "entry")
        author_urls = [e.findtext(atom + "author/" + atom + "uri", "").strip() for e in [root, *entries]]
        if ((feed_id.startswith("yt:channel:") and feed_id.removeprefix("yt:channel:") not in root_ids)
                or (feed_uploader and feed_uploader not in root_ids)
                or any(e.findtext(yt + "channelId", channel_id).strip() != channel_id for e in entries)
                or any("/channel/" in url and url.rstrip("/").rsplit("/channel/", 1)[1] != channel_id for url in author_urls)):
            return Listing(status="identity_conflict", identity=Identity("conflict", identity.channel_id, "feed_mismatch", identity.source_url), http_status=http_status)
        parsed = feedparser.parse(text)
        items = _parse_entries(parsed, hours, max_items, now_utc)
        # A malformed entry is not evidence of a valid old/empty channel.
        if entries and not items:
            if len(parsed.entries) != len(entries) or any(not _video_id_from_entry(e) or not _published(e) for e in parsed.entries):
                raise ValueError("invalid_youtube_entry")
        _diag_inc(diagnostics, "rss_fallback_success_total")
        _diag_inc(diagnostics, "videos_listed_total", len(entries))
        _diag_inc(diagnostics, "videos_kept_after_date_total", len(items))
        return Listing(items, status="items" if items else ("outside_window" if entries else "empty_valid"),
                       identity=identity, raw_count=len(entries), http_status=http_status)
    except (ValueError, ET.ParseError):
        _diag_inc(diagnostics, "rss_fallback_error_total")
        return Listing(status="consent_or_html" if "<html" in text.lower() else "parse_error",
                       identity=identity, http_status=http_status)
