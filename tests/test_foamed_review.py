"""Small synthetic public-feed fixtures. No HTTP, state, model or SMTP access."""
import json
from datetime import datetime, timezone

import pytest

from newsagent2 import collector_foamed as collector
from newsagent2.foamed_sources import load_sources, parse_feed
from newsagent2.store_io import StoreError

NOW = datetime(2026, 12, 25, 16, tzinfo=timezone.utc)
HOME = "https://publisher.example/"
SOURCE = {"name": "Learning", "homepage": HOME, "feed_url": HOME + "feed/"}


def rss(*links, description="A clinical example"):
    rows = "".join(
        f"<item><title>Teaching</title><link>{link}</link>"
        "<pubDate>Fri, 25 Dec 2026 10:00:00 GMT</pubDate>"
        f"<description><![CDATA[{description}]]></description></item>"
        for link in links
    )
    return f'<rss version="2.0"><channel>{rows}</channel></rss>'.encode()


def collect(monkeypatch, source, responses):
    requested = []

    def fetch(session, url, **kwargs):
        requested.append(url)
        body = responses[url]
        if isinstance(body, collector._FetchResult):
            return body
        return collector._FetchResult(True, 200, body, url, None)

    monkeypatch.setattr(collector, "_fetch_url", fetch)
    monkeypatch.setenv("FOAMED_ARTICLE_FETCH", "1")
    monkeypatch.setenv("FOAMED_AUDIT", "0")
    monkeypatch.setenv("FOAMED_FORCE_FALLBACK_SOURCES", "")
    items, stats = collector.collect_foamed_items([source], NOW)
    return items, stats["per_source"][source["name"]], requested


def test_xml_prefix_is_normalized_without_accepting_bad_xml():
    declaration = b'\n\n<?xml version="1.0" encoding="UTF-8"?>'
    feed = rss(HOME + "tutorial")
    assert len(parse_feed(declaration + feed)[0]) == 1
    assert parse_feed(declaration + feed[:-1]) == ([], "parse_failed")
    assert parse_feed(b'<?xml version="1.0" encoding="unknown-encoding"?>' + feed) == ([], "parse_failed")


def test_medical_comparisons_survive_stripping_and_no_script_or_style_remains():
    body = "<p>p < 0.05, age > 65, SpO2 &lt; 90%</p><script>tracker</script><style>test</style>"
    assert collector._strip_html(body) == "p < 0.05, age > 65, SpO2 < 90%"


@pytest.mark.parametrize("response,reason", [
    (b"<title>Just a moment...</title><p>Verify you are human</p>", "possible_bot_challenge"),
    (b'<div class="jf-paywall">Subscribe</div>', "restricted_content"),
    (b"<p>Sign In to view the full tutorial</p>", "restricted_content"),
    (collector._FetchResult(False, 502, None, HOME, None), ""),
    (collector._FetchResult(True, 200, b"<p>Other article</p>", "https://other.example/", None), "unrelated_destination"),
])
def test_unusable_article_never_promotes_rss_to_article(monkeypatch, response, reason):
    url = HOME + "post"
    text = "Learning point. " * 60
    items, row, _ = collect(monkeypatch, SOURCE, {SOURCE["feed_url"]: rss(url, description=text), url: response})
    item = items[0]
    assert item["text"] == text.strip()
    assert item["article_fetch_error_class"] == reason
    assert item["content_source"] == item["final_content_source"] == "rss_full_content"
    assert item["extraction_method"] == "rss"
    assert row["article_fetch_failed"] == 1 and row["article_fetch_success"] == 0


def test_shorter_article_cannot_change_feed_provenance_or_ranking_length(monkeypatch):
    url = HOME + "trial"
    body = b"<title>The fluid challenge</title><p>Clinical text</p>"
    items, row, _ = collect(monkeypatch, SOURCE, {SOURCE["feed_url"]: rss(url, description="Text " * 150), url: body})
    assert row["article_fetch_success"] == 1
    assert items[0]["extraction_method"] == "rss"
    assert items[0]["article_text_length"] == 0
    assert items[0]["text_length"] == 749


def test_feed_links_are_scoped_and_coalesced_before_article_fetch(monkeypatch):
    feed = rss("/post?utm_source=list", HOME + "post", "https://wrongpublisher.example/x",
               "https://user@publisher.example/new", "https://publisher.example:bad/other")
    items, _, requested = collect(monkeypatch, SOURCE, {SOURCE["feed_url"]: feed, HOME + "post": b"<p>Content</p>"})
    assert [it["url"] for it in items] == [HOME + "post"]
    assert requested == [SOURCE["feed_url"], HOME + "post"]


def test_homepage_reused_and_no_access_page_is_scraped(monkeypatch):
    wall = b'<title>Subscribe to keep reading</title><a href="/login">Sign in</a>'
    items, row, requested = collect(monkeypatch, SOURCE, {SOURCE["feed_url"]: rss(), HOME: wall})
    assert not items and row["access_reason"] == "restricted_content"
    assert requested == [SOURCE["feed_url"], HOME]


def test_fallback_does_not_promote_an_old_article_on_revision_date():
    soup = collector.BeautifulSoup(
        '<script type="application/ld+json">{"dateModified":"2026-12-25"}</script>'
        '<meta property="article:published_time" content="2023-02-04">'
        '<time class="updated" datetime="2026-12-25"></time>', "html.parser")
    assert collector._extract_published_datetime(soup).date().isoformat() == "2023-02-04"
    soup.meta.decompose()
    assert collector._extract_published_datetime(soup) is None


@pytest.mark.parametrize("host,include,exclude", [
    ("www.esicm.org", "/esicm-position-paper-example/", "/happy-holidays/"),
    ("thesgem.com", "/2026/11/sgem527-example/", "/2026/11/sgem-memes-527/"),
])
def test_editorial_feed_scope_excludes_unrelated_content(monkeypatch, host, include, exclude):
    home = f"https://{host}"
    source = next(s for s in load_sources("data/cybermed_foamed_sources.json") if s["homepage"] == home + "/")
    items, _, requested = collect(monkeypatch, source, {source["feed_url"]: rss(home + exclude, home + include)})
    assert [item["url"] for item in items] == [home + include]
    assert requested == [source["feed_url"]]


def test_bad_filter_does_not_silently_admit_every_article(tmp_path):
    path = tmp_path / "sources.json"
    path.write_text(json.dumps([{**SOURCE, "candidate_url_allow_regex": "[invalid"}]))
    with pytest.raises(StoreError):
        load_sources(path)


def test_journalfeed_cards_keep_dates_summaries_and_primary_links_separate(monkeypatch):
    source = next(s for s in load_sources("data/cybermed_foamed_sources.json") if s["name"].startswith("JournalFeed"))

    def card(day, number, *, printed=None):
        lead = day == 25
        wrapper = 'article' if lead else 'li'
        css = 'jfj-lead' if lead else 'jfj-item'
        date = ('<div class="top"><span>Latest</span><span>Friday, December 25, 2026</span></div>'
                if lead else f'<div class="jfj-date"><b>{day}</b><span>Dec 2026</span></div>')
        return f"""<{wrapper} class="{css}">{date}
            <h2><a href="https://journalfeed.org/article-a-day/2026/post-{number}/">Title {number}</a></h2>
            <blockquote class="jfj-spoon"><p>Only excerpt {number}</p></blockquote>
            <div class="jfj-cite"><a href="https://pubmed.gov/{number}">Paper</a> PMID: {printed or number}.</div>
            </{wrapper}>"""

    body = card(25, 123) + card(24, 456) + card(23, 789) + card(26, 890) + card(24, 100, printed=999)
    items, row, requested = collect(monkeypatch, source, {source["homepage"]: body.encode()})
    assert requested == [source["homepage"]]
    assert row["rejected_entries"] == 2
    assert [it["text"] for it in items] == ["Only excerpt 123", "Only excerpt 456"]
    for item, number, day in zip(items, [123, 456], [25, 24]):
        assert item["url"].endswith(f"/post-{number}/")
        assert item["published_at"].day == day
        assert item["source_role"] == "commentary"
        assert item["legacy_listing_id"] == source["homepage"]
        assert item["primary_references"][0]["url"] == f"https://pubmed.ncbi.nlm.nih.gov/{number}/"


def test_journalfeed_unknown_layout_never_becomes_a_landing_page_item(monkeypatch):
    source = next(s for s in load_sources("data/cybermed_foamed_sources.json") if s["name"].startswith("JournalFeed"))
    body = '<p>December 25, 2026</p><p>' + 'More than one paper. ' * 15 + '</p>'
    items, row, _ = collect(monkeypatch, source, {source["homepage"]: body.encode()})
    assert not items and row["adapter_result"] == "unsupported_structure"


@pytest.mark.parametrize("status", [403, 404])
def test_valid_advertised_feed_keeps_original_http_evidence_and_recovers_health(monkeypatch, status):
    alternative = HOME + "current.rss"
    source = {**SOURCE, "extraction_strategy": "rss_only"}
    items, row, requested = collect(monkeypatch, source, {
        SOURCE["feed_url"]: collector._FetchResult(False, status, None, SOURCE["feed_url"], None),
        HOME: b'<link rel="alternate" type="application/rss+xml" href="/current.rss">',
        alternative: rss(HOME + "review"),
    })
    assert len(items) == 1 and requested == [SOURCE["feed_url"], HOME, alternative]
    assert row["health"] == "ok_rss" and row["configured_feed_status_code"] == status
    assert row["feed_status_code"] == 200 and not row["blocked"] and not row["error"]


def test_html_time_does_not_inherit_missing_publication_date():
    soup = collector.BeautifulSoup(
        '<footer><time datetime="2026-12-25"></time></footer><time>08:18</time><time>December 2026</time>',
        'html.parser')
    assert collector._extract_published_datetime(soup) is None
