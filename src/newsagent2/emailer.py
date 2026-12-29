# src/newsagent2/emailer.py
from __future__ import annotations

import html as html_module
import json
import os
import re
import smtplib
import ssl
import hashlib
import hmac
from datetime import date
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from urllib.parse import urlsplit

from bs4 import BeautifulSoup, Comment
from typing import Dict, List, Tuple, Union

from markdown import markdown

from .cybermed_quality import assert_no_generation_error_text
from .cybermed_briefing import brief
from .delivery import Coordinator, DeliveryResult, DeliveryError, period
from .run_context import email_mode, send_enabled
from .store_io import StoreError
from . import subscriptions


def _clean_recipient_list(value: object) -> List[str]:
    """Normalize recipient input into a clean list of strings."""
    if value is None:
        return []
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list):
        return []

    out: List[str] = []
    for x in value:
        s = str(x).strip()
        if s:
            out.append(s)
    return out


def _resolve_recipients_from_mapping(
    data: Union[Dict[str, object], List[str], object],
    report_key: str,
    report_mode: str,
) -> List[str]:
    """Resolve recipients from nested/flattened mappings or simple lists.

    Supported shapes:
      - list: ["a@b.com", "c@d.com"]
      - dict: nested {"cybermed": {"daily": [...]}} or flattened {"cybermed_daily": [...]}
      - dict: per-report {"cybermed": [...]} or {"default": [...]}
    """
    if isinstance(data, list):
        return _clean_recipient_list(data)

    if not isinstance(data, dict):
        return []

    key_map: Dict[str, object] = {str(k).lower(): v for k, v in data.items()}
    rk = (report_key or "default").strip().lower() or "default"
    mode = (report_mode or "").strip().lower()

    def _from_nested(obj: object) -> List[str]:
        if isinstance(obj, dict):
            mode_map = {str(k).lower(): v for k, v in obj.items()}
            if mode and mode in mode_map:
                return _clean_recipient_list(mode_map.get(mode))
            for default_key in ("default", "all"):
                if default_key in mode_map:
                    return _clean_recipient_list(mode_map.get(default_key))
            return []
        return _clean_recipient_list(obj)

    if mode:
        for sep in ("_", "-", ""):
            flat_key = f"{rk}{sep}{mode}"
            if flat_key in key_map:
                return _clean_recipient_list(key_map.get(flat_key))

    if rk in key_map:
        recipients = _from_nested(key_map.get(rk))
        if recipients:
            return recipients

    for default_key in ("default", "all"):
        if default_key in key_map:
            recipients = _from_nested(key_map.get(default_key))
            if recipients:
                return recipients

    return []


def _parse_recipients_json_var(var_name: str, report_key: str, report_mode: str) -> Tuple[List[str], str]:
    raw = (os.getenv(var_name) or "").strip()
    if not raw:
        return [], ""

    try:
        data = json.loads(raw)
    except Exception:
        return [], f"env:{var_name}"

    recipients = _resolve_recipients_from_mapping(data, report_key, report_mode)
    return recipients, f"env:{var_name}"


def _parse_recipients_from_env() -> Tuple[List[str], str]:
    raw = (os.getenv("EMAIL_TO", "") or "").strip()
    if not raw:
        return [], ""
    return [x.strip() for x in raw.split(",") if x.strip()], "env:EMAIL_TO"


def _load_recipients_from_file(report_key: str, report_mode: str) -> Tuple[List[str], str]:
    """Load recipients from data/recipients.json (optional local/private fallback)."""
    path = Path("data") / "recipients.json"
    if not path.exists():
        return [], "file:data/recipients.json"

    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return [], "file:data/recipients.json"

    recipients = _resolve_recipients_from_mapping(data, report_key, report_mode)
    return recipients, "file:data/recipients.json"


def _get_recipients(report_key: str, report_mode: str) -> Tuple[List[str], str]:
    rk = (report_key or "default").strip()
    mode = (report_mode or "").strip()
    rk_upper = rk.upper() or "DEFAULT"
    mode_upper = mode.upper()

    # Preferred: combined config for all reports/modes
    raw_config = (os.getenv("RECIPIENTS_CONFIG_JSON") or "").strip()
    if raw_config:
        try:
            data = json.loads(raw_config)
            recipients = _resolve_recipients_from_mapping(data, rk, mode)
            return recipients, "env:RECIPIENTS_CONFIG_JSON"
        except Exception:
            # Fall back only when config is missing or invalid
            pass

    # 1) Mode-specific env var
    if mode_upper:
        rec, src = _parse_recipients_json_var(f"RECIPIENTS_JSON_{rk_upper}_{mode_upper}", rk, mode)
        if rec:
            return rec, src

    # 2) Per-report env var
    rec, src = _parse_recipients_json_var(f"RECIPIENTS_JSON_{rk_upper}", rk, mode)
    if rec:
        return rec, src

    # 3) Combined config JSON
    # (handled above as the highest-priority source; reach here only if missing/invalid)

    # 4) Generic env (nested or flattened)
    rec, src = _parse_recipients_json_var("RECIPIENTS_JSON", rk, mode)
    if rec:
        return rec, src

    # 5) Optional file fallback
    rec, src = _load_recipients_from_file(rk, mode)
    if rec:
        return rec, src

    # 6) EMAIL_TO (legacy)
    rec, src = _parse_recipients_from_env()
    if rec:
        return rec, src

    return [], src or "env:EMAIL_TO"


def _dedupe_preserve(values: List[str]) -> List[str]:
    seen = set()
    out: List[str] = []
    for v in values:
        if v in seen:
            continue
        seen.add(v)
        out.append(v)
    return out


def _get_recipients_union(report_key: str) -> Tuple[List[str], str]:
    rk = (report_key or "default").strip()
    raw_config = (os.getenv("RECIPIENTS_CONFIG_JSON") or "").strip()
    if raw_config:
        try:
            data = json.loads(raw_config)
            if isinstance(data, dict):
                block = data.get(rk) or data.get("default") or data.get("all")
                if isinstance(block, dict):
                    all_modes = []
                    for key in ("daily", "weekly", "monthly", "all", "default"):
                        val = block.get(key)
                        if val:
                            all_modes.extend(_clean_recipient_list(val))
                    deduped = _dedupe_preserve(all_modes)
                    if deduped:
                        return deduped, "env:RECIPIENTS_CONFIG_JSON"
                elif isinstance(block, list):
                    deduped = _dedupe_preserve(_clean_recipient_list(block))
                    if deduped:
                        return deduped, "env:RECIPIENTS_CONFIG_JSON"
        except Exception:
            pass

    recipients: List[str] = []
    sources: List[str] = []
    for mode in ("daily", "weekly", "monthly"):
        rec, src = _get_recipients(rk, mode)
        if rec:
            recipients.extend(rec)
            if src and src not in sources:
                sources.append(src)

    return _dedupe_preserve(recipients), "union:" + ",".join(sources) if sources else "union"

def _plain_email(html: str) -> str:
    """Preserve source links, lists and clinical comparisons in the text part."""
    soup = BeautifulSoup(html, "html.parser")
    # A stacked date in HTML reads as one issue line in text-only clients.
    for stamp in soup.select("h1 span.issue-date"):
        stamp.insert_before(" · ")
    # Reconstitute one line per scorecard before processing nested layout tables.
    # Reader input cannot set classes or custom attributes.
    for table in soup.select("table.rating"):
        line = soup.new_tag("p")
        line.string = " · ".join(cell.get_text(strip=True) for cell in table.select("td.metric"))
        table.replace_with(line)
    for link in soup.find_all("a", href=True):
        if link.get_text(strip=True) != link["href"]:
            link.append(" (" + link["href"] + ")")
    for node in soup.find_all(["hr", "br"]):
        node.replace_with("\n")
    for node in soup.find_all("li"):
        node.insert(0, "• ")
        node.append("\n")
    for node in soup.find_all(["p", "h1", "h2", "h3", "h4", "h5", "h6", "blockquote", "ul", "ol", "tr"]):
        node.insert(0, "\n")
        node.append("\n")
    for node in soup.find_all(["th", "td"]):
        node.append(" ")
    text = re.sub(r"[ \t]+\n", "\n", soup.get_text())
    return re.sub(r"\n{3,}", "\n\n", text).strip() + "\n"


def _reader_html(html: str) -> str:
    """Keep content and HTTP(S) references. Apply trusted mail styling later."""
    soup = BeautifulSoup(html, "html.parser")
    allowed = {"h1", "h2", "h3", "h4", "h5", "h6", "p", "strong", "em", "b", "i", "s",
               "blockquote", "br", "hr", "sub", "sup", "a", "ul", "ol", "li", "pre", "code",
               "table", "thead", "tbody", "tr", "th", "td", "tfoot"}
    for comment in soup.find_all(string=lambda value: isinstance(value, Comment)):
        comment.extract()
    for node in soup.find_all(["script", "iframe", "style", "svg", "object", "form", "template", "head"]):
        node.decompose()
    for node in soup.find_all(True):
        if node.name not in allowed:
            node.unwrap()
            continue
        href = str(node.get("href") or "").strip()
        node.attrs.clear()
        if node.name == "a":
            try:
                url = urlsplit(href)
                valid = (url.scheme in {"http", "https"} and url.hostname and url.username is None
                         and url.port != 0 and not re.search(r"[\x00-\x20\x7f\\]", href))
            except ValueError:
                valid = False
            if valid:
                node["href"] = href
            else:
                node.unwrap()
    return str(soup)


def _extract_metadata_text(block: str) -> str:
    if not block:
        return ""

    pre_match = re.search(r"<pre[^>]*>(.*?)</pre>", block, flags=re.IGNORECASE | re.DOTALL)
    if pre_match:
        return html_module.unescape((pre_match.group(1) or "").strip())

    cleaned = re.sub(r"<[^>]+>", "", block)
    return html_module.unescape(cleaned.strip())


def _extract_run_metadata_for_email(md_body: str) -> Tuple[str, str, bool]:
    """Remove Run Metadata blocks from outgoing email markdown.

    Returns (markdown_without_metadata_block, metadata_text, metadata_removed).
    If no metadata block exists, returns the original markdown, empty text, and False.
    """

    if not md_body:
        return md_body, "", False

    captured = []
    def remove(match):
        value = match.groupdict().get("body")
        value = _extract_metadata_text(match.group(0)) if value is None else value.strip()
        if value:
            captured.append(value)
        return "\n"

    # Some older reports combine several metadata formats. Remove all of
    # them while preserving later reader sections and unrelated disclosures.
    # Consume a heading along with a delimited block. Otherwise the generic
    # heading rule below would swallow ordinary prose after the closing tag.
    heading = r"(?:^#{1,6}[ \t]+Run Metadata[ \t]*\r?\n\s*)?"
    body = re.sub(heading + r"<!--\s*RUN_METADATA_ATTACHMENT_START\b(?:\s*-->)?"
                  r"(?P<body>.*?)(?:<!--\s*)?RUN_METADATA_ATTACHMENT_END\s*-->",
                  remove, md_body, flags=re.I | re.S | re.M)
    body = re.sub(heading + r"<details\b[^>]*>\s*<summary\b[^>]*>(?:(?!</summary>).)*?Run Metadata"
                  r"(?:(?!</summary>).)*?</summary>.*?</details>", remove, body, flags=re.I | re.S | re.M)
    body = re.sub(r"^#{1,6}[ \t]+Run Metadata[ \t]*\r?$.*?(?=^#{1,2}[ \t]+|\Z)",
                  remove, body, flags=re.I | re.S | re.M)
    if body == md_body:
        return md_body, "", False
    body = re.sub(r"\n{3,}", "\n\n", body).strip("\n")
    if md_body.endswith("\n"):
        body += "\n"
    return body, next((value for value in captured if value), ""), True


def _safe_markdown_to_html(md_body: str, *, preserve_line_breaks: bool = False, allow_raw_fallback: bool = True) -> str:
    """Convert Markdown to HTML safely, falling back to a preformatted block.

    - Tries minimal extension sets that work with current Markdown versions.
    - Logs safe failure categories without exception text or report contents.
    - Only allow escaped <pre> fallback when raw Markdown is reader-safe.
    """

    attempts = [
        {"extensions": ["extra", "sane_lists", "md_in_html"]},
        {"extensions": ["extra", "sane_lists"]},
        {"extensions": ["extra"]},
    ]

    for attempt in attempts:
        try:
            return markdown(
                md_body,
                extensions=attempt["extensions"] + (["nl2br"] if preserve_line_breaks else []),
                output_format="html5",
            )
        except Exception as exc:
            print(
                f"[email] WARN: markdown conversion failed "
                f"(extensions={attempt['extensions']}, category=rendering_failure)"
            )

    if not allow_raw_fallback:
        raise ValueError("email_markdown_rendering_failed")
    escaped = html_module.escape(md_body or "")
    print("[email] WARN: falling back to <pre> HTML rendering for email body.")
    return f"<pre>{escaped}</pre>"


_MONTHS = "January February March April May June July August September October November December".split()


def cybermed_subject(base: str, cadence: str, *, today: date | None = None, target_year: int | None = None) -> str:
    """Use the delivery period, including manual overrides, even on a delayed run."""
    if base.casefold() not in {"cybermed", "cybermed report", "the cybermed report"}:
        return base
    if cadence == "yearly" and target_year is not None:
        return f"Cybermed Year in Review · {target_year}"
    first, last = period(cadence, today=today, report_key="cybermed")
    start = date.fromisoformat(first)
    if cadence == "yearly":
        return f"Cybermed Year in Review · {start.year}"
    if cadence == "monthly":
        return f"Cybermed Monthly · {_MONTHS[start.month - 1]} {start.year}"
    if cadence == "weekly":
        # A holiday can close the week before the nominal Friday.
        last = os.getenv("CYBERMED_WEEKLY_COVERAGE_END") or last
    end = date.fromisoformat(last)
    label = f"{end.day} {_MONTHS[end.month - 1][:3]} {end.year}"
    if start < end:
        left = str(start.day)
        if (start.year, start.month) != (end.year, end.month):
            left += " " + _MONTHS[start.month - 1][:3]
        if start.year != end.year:
            left += f" {start.year}"
        label = f"{left}–{label}"
    return f"Cybermed {cadence.title()} · {label}"


def _cybermed_heading(title: str, cadence: str) -> str:
    """Read the issue's own title, never the current clock, when rendering stored mail."""
    if title in {"Cybermed", "The Cybermed Report", "Cybermed Report"}:
        edition = {"daily": "Daily", "weekly": "Weekly", "monthly": "Monthly", "yearly": "Year in Review"}
        if cadence in edition:
            return f"Cybermed {edition[cadence]}"
    if cadence == "monthly" and (match := re.fullmatch(
            r"Cybermed Monthly Report [–—-] (\d{4})-(0[1-9]|1[0-2])", title)):
        return f"Cybermed Monthly · {_MONTHS[int(match[2]) - 1]} {match[1]}"
    if cadence == "yearly" and (match := re.fullmatch(r"Cybermed Year in Review [–—-] (\d{4})", title)):
        return f"Cybermed Year in Review · {match[1]}"
    return title


# Background, title and accent. Evidence and Top Pick colours are independent.
_CYBERMED_HEADERS = {
    "daily":   ("#e6f4f2", "#073e46", "#00776f"),
    "weekly":  ("#e1eff8", "#103b51", "#115f79"),
    "monthly": ("#0b3944", "#f7fffd", "#89ded0"),
    "yearly":  ("#132839", "#fffaf0", "#efc477"),
}


def _masthead(soup: BeautifulSoup, *, medical: bool, cadence: str = "") -> None:
    """Style the existing title with an image-free mark and edition line."""
    heading = soup.find("h1")
    if not heading:
        return
    background, ink, accent = (_CYBERMED_HEADERS.get(cadence, _CYBERMED_HEADERS["daily"])
                               if medical else ("#18273c", "#fffaf0", "#f4be5e"))
    special = medical and cadence in {"monthly", "yearly"}
    font = "Arial,Helvetica,sans-serif" if medical else "Georgia,Times,serif"
    heading["style"] = f"font:700 29px/1.16 {font};letter-spacing:-0.7px;margin:0;color:{ink};"
    if heading.string:
        title = _cybermed_heading(str(heading.string), cadence) if medical else str(heading.string)
        prefix = "Cybermed" if medical else "The Cyberlurch Report"
        if title.startswith(prefix) and title[len(prefix):].strip():
            heading.clear()
            heading.append(prefix + " ")
            edition = soup.new_tag("span", style=(
                f"display:block;font:700 13px/1.4 Arial,sans-serif;letter-spacing:1.2px;color:{accent};"
                "text-transform:uppercase;margin-top:5px;"))
            edition.string = title[len(prefix):].strip()
            if special:
                # The review title takes priority over the wordmark. Keep dates
                # together on small screens and legible in the plain MIME part.
                heading["style"] = f"font:700 16px/1.3 Arial,sans-serif;margin:0;color:{accent};"
                edition["style"] = f"display:block;font:700 24px/1.2 Georgia,serif;margin-top:4px;color:{ink};"
            name, _, issue = str(edition.string).partition(" · ")
            if issue and (special or (medical and cadence == "weekly" and len(issue) > 14)):
                # Keep the date together even when the week crosses a year.
                edition.string = name
                stamp = soup.new_tag("span", attrs={"class": "issue-date", "style": (
                    "display:block;margin-top:4px;letter-spacing:0.3px;text-transform:none;"
                    f"font:700 14px/1.4 Arial,sans-serif;color:{accent};")})
                stamp.string = issue
                edition.append(stamp)
            heading.append(edition)
    notice = heading.find_previous_sibling()
    date = heading.find_next_sibling("p")
    if date and re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}", date.get_text(strip=True)):
        date["style"] = "margin:8px 0 16px;font:13px/1.4 Arial,sans-serif;color:#506077;letter-spacing:0.6px;"
        if date.em:
            date.em["style"] = "font-style:normal;"
    else:
        date = None
    if (notice and notice.name == "blockquote"
            and notice.get_text(strip=True).startswith(("Partial review:", "Teilrückblick ", "Partiell översikt "))):
        (date or heading).insert_after(notice.extract())
        notice["style"] = "margin:0 0 14px;padding:0;"
        if notice.p:
            notice.p["style"] = "font-size:14px;line-height:1.45;color:#506077;margin:0;"
    # Decorative 3x3 mosaic. The logo remains invisible to text-only clients.
    attrs = {"role": "presentation", "border": "0", "cellpadding": "0", "cellspacing": "0"}
    banner = soup.new_tag("table", attrs={**attrs, "width": "100%", "bgcolor": background, "style":
        f"width:100%;border-collapse:collapse;background:{background};border-top:4px solid {accent};"})
    row = soup.new_tag("tr")
    symbol = soup.new_tag("td", width="32", style="width:32px;padding:18px 0 18px 16px;vertical-align:middle;")
    logo = soup.new_tag("table", attrs={**attrs, "aria-hidden": "true", "style": "border-collapse:collapse;"})
    for mask in (("010", "111", "010") if medical else ("001", "011", "111")):
        line = soup.new_tag("tr")
        for bit in mask:
            color = accent if bit == "1" else background
            gap = "" if medical else f"border-right:3px solid {background};"
            line.append(soup.new_tag("td", width="10", height="10", bgcolor=color, style=(
                f"background:{color};width:10px;height:10px;font-size:0;line-height:0;{gap}")))
        logo.append(line)
    symbol.append(logo)
    row.append(symbol)
    cell = soup.new_tag("td", style="padding:18px 12px 18px 14px;vertical-align:middle;")
    heading.replace_with(banner)
    cell.append(heading)
    row.append(cell)
    banner.append(row)


def _style_cyberlurch_longform_html(html: str) -> str:
    """Ink and amber, with serif story headings and compact source lines."""
    soup = BeautifulSoup(html, "html.parser")
    styles = {
        "h2": "font:700 24px/1.3 Georgia,Times,serif;color:#18273c;margin:28px 0 14px;padding-top:14px;border-top:1px solid #d9dde3;",
        "h3": "font-size:16px;line-height:1.35;color:#684716;margin:28px 0 12px;border-left:4px solid #dfa43d;padding-left:10px;",
        "p": "margin:0 0 16px;",
        "hr": "border:0;border-top:1px solid #d9dde3;margin:28px 0;",
        "a": "color:#194879;text-decoration:underline;overflow-wrap:anywhere;",
        "ul": "padding-left:22px;margin:0 0 20px;",
        "li": "margin:0 0 8px;",
        "blockquote": "margin:12px 0;padding-left:12px;border-left:3px solid #dfa43d;",
    }
    for tag in soup.find_all(list(styles)):
        tag["style"] = styles[tag.name]
        if tag.name == "p" and tag.strong and tag.strong.a:
            tag["style"] = "margin:18px 0 8px;line-height:1.35;"
            tag.strong["style"] = "font:700 20px/1.3 Georgia,Times,serif;"
            if tag.em:
                tag.em["style"] = "font:14px/1.5 Arial,sans-serif;color:#536075;"
    _masthead(soup, medical=False)
    return (
        '<div style="background:#ffffff;color:#202936;font-family:-apple-system,BlinkMacSystemFont,'
        "&quot;Segoe UI&quot;,Arial,sans-serif;font-size:16px;line-height:1.55;"
        'max-width:700px;margin:0 auto;padding:20px 18px;overflow-wrap:anywhere;word-wrap:break-word;">'
        + str(soup) + "</div>"
    )


# Compatibility for callers and tests which used the original Monthly name.
_style_cyberlurch_monthly_html = _style_cyberlurch_longform_html


def _scorecard(soup, tag, text):
    """Render validated scores with email-safe cells. Keep evidence as a letter, not a score."""
    labels = text.split(" · ")
    star = labels[0] == "⭐ Top pick"
    if len(labels) > 4 or not any(v.endswith("/5") for v in labels):
        return
    bar, track, tint, ink = (("#a77409", "#e7d6a8", "#fff4d8", "#624407") if star
                             else ("#00796f", "#c2dedb", "#e7f4f2", "#104744"))
    base = {"role": "presentation", "width": "100%", "cellpadding": "0", "cellspacing": "0"}
    table = soup.new_tag("table", attrs={**base, "class": "rating", "bgcolor": tint, "title": text,
        "style": f"background:{tint};border-left:4px solid {bar};margin:8px 0;table-layout:fixed;border-collapse:collapse;"})
    if star:
        row = soup.new_tag("tr")
        cell = soup.new_tag("td", attrs={"class": "metric", "colspan": str(len(labels) - 1),
            "style": f"padding:6px 8px 0;font:700 13px Arial,sans-serif;color:{ink};"})
        cell.string = labels.pop(0)
        row.append(cell)
        table.append(row)
    row = soup.new_tag("tr")
    table.append(row)
    for label in labels:
        cell = soup.new_tag("td", attrs={"class": "metric", "valign": "bottom",
            "style": f"padding:7px 6px;font:700 13px/1.35 Arial,sans-serif;color:{ink};"})
        row.append(cell)
        cell.string = label
        if not label.endswith("/5"):
            cell["valign"] = "middle"
            continue
        # The numeric rating grammar is restricted to integers 1–5 in _ratings.
        score = int(label[-3])
        meter = soup.new_tag("table", attrs={**base, "aria-hidden": "true", "style": "margin-top:5px;"})
        cells = soup.new_tag("tr")
        for size, color in ((score, bar), (5 - score, track)):
            if size:
                part = soup.new_tag("td", attrs={"width": f"{size * 20}%", "bgcolor": color,
                    "height": "6", "style": "font-size:0;line-height:0;"})
                part.string = "\xa0"  # Avoid collapsing empty cells in mail clients.
                cells.append(part)
        meter.append(cells)
        cell.append(meter)
    tag.replace_with(table)


def _style_cybermed_html(html: str, *, cadence: str = "", subject: str = "") -> str:
    """Give Cybermed explicit spacing without relying on mail-client defaults.

    Styles are inline because many email clients discard document stylesheets.
    Editorial prompts stay beside the source finding in both MIME parts.
    No external fonts, images or stylesheets are requested.
    """
    soup = BeautifulSoup(html, "html.parser")
    brief(soup, cadence=cadence, subject=subject)
    styles = {
        "h1": "font-size:28px;line-height:1.25;margin:0 0 12px;font-weight:700;",
        "h2": "font-size:22px;line-height:1.3;color:#075b5a;margin:26px 0 14px;padding-bottom:8px;border-bottom:2px solid #a6d9d3;",
        "h3": "font-size:20px;line-height:1.4;margin:26px 0 12px;",
        "h4": "font-size:17px;line-height:1.4;margin:22px 0 12px;",
        "h5": "font-size:16px;line-height:1.4;margin:20px 0 10px;",
        "h6": "font-size:16px;line-height:1.4;margin:18px 0 10px;",
        "p": "font-size:16px;line-height:1.6;margin:0 0 16px;",
        "ul": "margin:0 0 18px;padding-left:24px;",
        "ol": "margin:0 0 18px;padding-left:24px;",
        "li": "font-size:16px;line-height:1.6;margin:0 0 8px;",
        "a": "color:#134e6d;text-decoration:underline;overflow-wrap:break-word;word-wrap:break-word;",
        "hr": "border:0;border-top:1px solid #d9e2ec;height:0;margin:28px 0;",
        "blockquote": "border-left:3px solid #d9e2ec;margin:0 0 18px;padding:0 0 0 16px;",
        "table": "border-collapse:collapse;width:100%;margin:0 0 18px;",
        "th": "border:1px solid #d9e2ec;padding:8px;text-align:left;vertical-align:top;",
        "td": "border:1px solid #d9e2ec;padding:8px;vertical-align:top;",
        "pre": "white-space:pre-wrap;overflow-wrap:break-word;word-wrap:break-word;font-size:14px;line-height:1.6;margin:0 0 16px;",
        "code": "font-family:Consolas,monospace;font-size:14px;",
    }
    if cadence in {"monthly", "yearly"}:
        ink, rule = ("#0b3944", "#58ac9d") if cadence == "monthly" else ("#132839", "#d5a656")
        styles["h2"] = (f"font:700 23px/1.3 Georgia,serif;color:{ink};margin:26px 0 14px;"
                        f"padding-bottom:8px;border-bottom:2px solid {rule};")
    # Children first so a generic link style cannot overwrite a paper title.
    for tag in reversed(soup.find_all(list(styles))):
        tag["style"] = styles[tag.name]
        if tag.name == "p":
            text = tag.get_text(strip=True)
            if "review-question" in tag.get("class", []):
                shade = "#fff6e3" if cadence == "yearly" else "#e6f4f2"
                tag["style"] = (f"font:16px/1.5 Arial,sans-serif;margin:12px 0 22px;padding:13px 15px;"
                                f"color:{ink};background:{shade};border-left:4px solid {rule};")
                tag.strong["style"] = f"font:700 18px/1.4 Georgia,serif;color:{ink};"
            elif "journal-club" in tag.get("class", []):
                panel, title, accent = _CYBERMED_HEADERS["weekly"]
                tag["style"] = ("font-size:16px;line-height:1.55;margin:10px 0 22px;padding:14px 16px;"
                                f"background:{panel};border-left:4px solid {accent};color:{title};")
                tag.strong["style"] = f"font:700 19px/1.35 Georgia,serif;color:{title};"
            elif "practice" in tag.get("class", []):
                tag["style"] = "font-size:15px;line-height:1.5;margin:0 0 18px;color:#29474a;"
                tag.strong["style"] = "color:#00665e;"
            elif "archive-nav" in tag.get("class", []):
                tag["style"] = "font-size:15px;line-height:1.7;margin:30px 0 5px;padding:17px 0;border-top:2px solid #00776f;"
            elif "rating" in tag.get("class", []):
                palette = ("#fff4d8;color:#624407;border-left:4px solid #d59d2d;" if text.startswith("⭐")
                           else "#e7f4f2;color:#104744;border-left:4px solid #299280;")
                tag["style"] = "font:700 14px/1.6 Arial,sans-serif;margin:8px 0;padding:6px 10px;background:" + palette
                _scorecard(soup, tag, text)
            elif tag.find("strong", recursive=False) and tag.find("a"):
                tag["style"] = "font-size:18px;line-height:1.4;margin:12px 0 6px;color:#466167;"
                if tag.strong.a:
                    tag.strong.a["style"] = "font:700 20px/1.26 Georgia,serif;color:#0b414b;text-decoration:underline;overflow-wrap:anywhere;"
            elif text.startswith("BOTTOM LINE:"):
                tag["style"] = "font-size:16px;line-height:1.55;margin:6px 0 18px;padding:0 0 0 12px;border-left:3px solid #8ccdc0;"
                if tag.strong:
                    tag.strong["style"] = "font-size:12px;letter-spacing:.5px;color:#00665e;"
        if cadence == "yearly" and tag.name == "h3" and not tag.a:
            tag["style"] = "font:700 18px/1.4 Arial,sans-serif;margin:24px 0 12px;color:#785016;letter-spacing:0.4px;"
        if tag.name == "h2" and tag.get_text(strip=True) == "Top Picks":
            tag["style"] = "margin:22px 0 14px;padding:12px 16px;font:700 22px/1.3 Georgia,serif;color:#fff;background:#083a43;border-left:5px solid #e8ba67;"

    _masthead(soup, medical=True, cadence=cadence)
    # A presentation table works without flex/grid or a retained <head> block.
    wrapper = soup.new_tag("table", attrs={
        "role": "presentation", "width": "100%", "align": "center",
        "cellpadding": "0", "cellspacing": "0", "border": "0",
        "style": "width:100%;max-width:720px;table-layout:fixed;border-collapse:collapse;background:#ffffff;",
    })
    row = soup.new_tag("tr")
    cell = soup.new_tag("td", attrs={"style": (
        "padding:20px 16px;color:#243247;font-family:Arial,Helvetica,sans-serif;"
        "font-size:16px;line-height:1.6;overflow-wrap:break-word;word-wrap:break-word;"
    )})
    for node in list(soup.contents):
        cell.append(node)
    row.append(cell)
    wrapper.append(row)
    return str(wrapper)


def _render_email_html(md_body: str, *, report_key: str, cadence: str, subject: str = "") -> str:
    """Use the same deterministic presentation for sending and offline previews."""
    report_key, cadence = report_key.lower(), cadence.lower()
    clean, _, _ = _extract_run_metadata_for_email(md_body)
    html = _reader_html(_safe_markdown_to_html(clean, preserve_line_breaks=report_key == "cybermed",
                                                allow_raw_fallback=report_key != "cybermed"))
    if report_key == "cybermed":
        return _style_cybermed_html(html, cadence=cadence, subject=subject)
    if report_key == "cyberlurch":
        return _style_cyberlurch_longform_html(html)
    return html


def _delivery_recipients(report_key: str, report_mode: str, mode: str, *, stop_links=None):
    if mode == "test":
        try:
            config = json.loads(os.getenv("TEST_RECIPIENTS_CONFIG_JSON") or "null")
        except ValueError:
            config = None
        if report_mode == "yearly":
            to_list = _dedupe_preserve([r for cadence in ("daily", "weekly", "monthly", "yearly")
                for r in _resolve_recipients_from_mapping(config, report_key, cadence)])
        else:
            to_list = _resolve_recipients_from_mapping(config, report_key, report_mode)
        recipients_source = "test_config"
    elif mode == "real" and report_key == "cybermed" and subscriptions.managed():
        return subscriptions.audience(report_mode, stop_links=stop_links), subscriptions.SOURCE
    else:
        to_list, recipients_source = (_get_recipients_union(report_key) if report_mode == "yearly"
                                      else _get_recipients(report_key, report_mode))
    return _dedupe_preserve(to_list), recipients_source


def current_audience_refs(report_key: str, cadence: str) -> set[str]:
    key = os.getenv("DELIVERY_RECIPIENT_HMAC_KEY") or ""
    if len(key.encode()) < 32:
        raise RuntimeError("recipient_hmac_key_missing")
    recipients, source = _delivery_recipients(report_key, cadence, email_mode())
    if not recipients and source != subscriptions.SOURCE:
        raise RuntimeError("smtp_recipient_configuration_missing")
    return {hmac.new(key.encode(), recipient.strip().casefold().encode(), hashlib.sha256).hexdigest() for recipient in recipients}


def _subscription_footer(plain: str, html: str, stop_link: str) -> tuple[str, str]:
    """Append trusted controls only after rendering, never to the saved report."""
    end = "</td></tr></table>"
    if not html.endswith(end):
        raise ValueError("missing_cybermed_wrapper")
    footer = (
        '<p style="border-top:1px solid #c8dedd;margin:28px 0 0;padding:16px 0 0;'
        'font:15px/1.6 Arial,sans-serif;text-align:center">'
        f'<a style="color:#075b5a;text-decoration:underline" href="{subscriptions.MANAGE}">Manage subscription</a><br>'
        f'<a style="display:inline-block;padding:10px 0;color:#093e48;text-decoration:underline;'
        f'font-weight:bold" href="{stop_link}">Avprenumerera · Unsubscribe</a></p>'
    )
    plain += f"\nManage subscription: {subscriptions.MANAGE}\nAvprenumerera · Unsubscribe: {stop_link}\n"
    return plain, html[:-len(end)] + footer + end


def _private_message(subject, sender, address, edition_id, plain, html, stop_link):
    # A stable per-mailbox SMTP ID avoids coalescing distinct messages. The
    # journal tracks the edition; neither ID contains the unsubscribe token.
    key = os.environ["DELIVERY_RECIPIENT_HMAC_KEY"].encode()
    identity = hmac.new(key, f"cybermed-mail:{edition_id}:{address}".encode(), hashlib.sha256).hexdigest()
    text, rendered = _subscription_footer(plain, html, stop_link)
    msg = MIMEMultipart("alternative")
    msg["Subject"], msg["From"], msg["To"] = subject, sender, address
    msg["Message-ID"] = f"<{identity}@newsagent2.invalid>"
    msg["List-Unsubscribe"] = f"<{stop_link}>"
    msg.attach(MIMEText(text, "plain", "utf-8"))
    msg.attach(MIMEText(rendered, "html", "utf-8"))
    return msg.as_string()


def _deliver_private(smtp, sender, recipients, render, inflight, outcome):
    """One envelope per reader, one TLS session and a cumulative delivery receipt."""
    accepted, rejected, refusals = [], [], {}
    inflight()
    for index, address in enumerate(recipients):
        try:
            refused = smtp.sendmail(sender, [address], render(address))
        except smtplib.SMTPRecipientsRefused as exc:
            refused = exc.recipients
            if not refused:
                return outcome("outcome_unknown", accepted, rejected, "ambiguous_recipient_rejection", refusals)
        except smtplib.SMTPResponseException:
            # DATA or sender was refused, not evidence of an invalid mailbox.
            refused = {address: None}
        except Exception:
            return outcome("outcome_unknown", accepted, rejected, "smtp_completion_unknown", refusals)
        if not isinstance(refused, dict) or (refused and set(refused) != {address}):
            return outcome("outcome_unknown", accepted, rejected, "invalid_smtp_response", refusals)
        if refused:
            rejected.append(address)
            refusals.update(refused)
        else:
            accepted.append(address)
        if index + 1 < len(recipients):
            # Persist known results before the next DATA, with all outstanding
            # recipients still uncertain. A crash must never cause a blind replay.
            outcome("outcome_unknown", accepted, rejected, "smtp_in_flight", refusals)
    status = "accepted_by_smtp" if not rejected else ("partially_accepted" if accepted else "failed")
    outcome(status, accepted, rejected, "recipient_rejection" if rejected else "", refusals)


def send_markdown(subject: str, md_body: str, *, coordinator: Coordinator | None = None,
                  finalization: dict | None = None, retry_rejected: bool = False) -> DeliveryResult:
    """Return a journalled SMTP outcome; required errors fail without raw logs.

    Test mode resolves ONLY TEST_RECIPIENTS_CONFIG_JSON, never production
    recipient variables, EMAIL_TO or the private production recipients file.
    """
    report_key = (os.getenv("REPORT_KEY") or "cyberlurch").strip().lower()
    report_mode = (os.getenv("REPORT_MODE") or "daily").strip().lower()
    mode = email_mode()
    coordinator = coordinator or Coordinator(report_key, report_mode, mode=mode)
    if report_key == "cybermed":
        assert_no_generation_error_text(md_body, boundary="email_body")
    md_without_metadata, _, _ = _extract_run_metadata_for_email(md_body)
    if mode == "none" or not send_enabled():
        return coordinator.skip(md_without_metadata, "send_disabled", finalization=finalization)

    host, user, pw = os.getenv("SMTP_HOST"), os.getenv("SMTP_USER"), os.getenv("SMTP_PASS")
    from_addr = os.getenv("EMAIL_FROM") or user
    try:
        port = int(os.getenv("SMTP_PORT") or "587")
    except ValueError:
        port = 0
    stop_links = {}
    to_list, recipients_source = _delivery_recipients(report_key, report_mode, mode, stop_links=stop_links)
    to_list = _dedupe_preserve(to_list)
    managed = recipients_source == subscriptions.SOURCE
    if managed and not to_list:
        return coordinator.skip(md_without_metadata, "no_active_subscribers", finalization=finalization)
    if not (host and user and pw and from_addr and to_list and 0 < port <= 65535):
        coordinator.generated(md_without_metadata, finalization)
        raise DeliveryError(coordinator.failure("smtp_configuration_missing", generated=True))
    try:
        html = _render_email_html(md_without_metadata, report_key=report_key, cadence=report_mode, subject=subject)
        if managed and (set(stop_links) != set(to_list) or not html.endswith("</td></tr></table>")):
            raise ValueError("invalid_personal_delivery")
        plain = _plain_email(html)
    except Exception as exc:
        # Never pass unchecked raw markup to the HTML part on renderer errors.
        print(f"[email] WARN: rendering failure category={type(exc).__name__}")
        if report_key == "cybermed":
            # Raw Markdown contains audit-only source status and coverage notes.
            raise DeliveryError(coordinator.failure("cybermed_rendering_failed", generated=True)) from None
        plain = md_without_metadata
        html = f"<pre>{html_module.escape(plain)}</pre>"

    # Cybermed never puts a group distribution list in a visible header,
    # including during the transition from legacy recipient configuration.
    disclose_recipients = (report_key != "cybermed" and not managed
                           and (os.getenv("EMAIL_DISCLOSE_RECIPIENTS") or "").strip() == "1")
    if managed:
        header_to_value = None
        header_to_mode = "individual"
    elif len(to_list) <= 1:
        header_to_value = ", ".join(to_list)
        header_to_mode = "single"
    elif disclose_recipients:
        header_to_value = ", ".join(to_list)
        header_to_mode = "disclosed"
    else:
        header_to_value = from_addr
        header_to_mode = "undisclosed"

    print(f"[email] header_to_mode={header_to_mode}")

    def transport(message_id, recipients, inflight, outcome):
        if not managed:
            msg = MIMEMultipart("mixed")
            msg["Subject"], msg["From"] = subject, from_addr
            msg["To"] = ", ".join(recipients) if disclose_recipients else header_to_value
            msg["Message-ID"] = message_id
            alternative = MIMEMultipart("alternative")
            alternative.attach(MIMEText(plain, "plain", "utf-8"))
            alternative.attach(MIMEText(html, "html", "utf-8"))
            msg.attach(alternative)
        smtp = None
        data_started = False
        try:
            smtp = smtplib.SMTP(host, port, timeout=60)
            smtp.starttls(context=ssl.create_default_context())
            smtp.login(user, pw)
            if managed:
                data_started = True
                def render(address):
                    return _private_message(subject, from_addr, address, message_id, plain, html, stop_links[address])
                return _deliver_private(smtp, from_addr, recipients, render, inflight, outcome)
            inflight()
            data_started = True
            refused = smtp.sendmail(from_addr, recipients, msg.as_string())
            if not isinstance(refused, dict) or not set(refused).issubset(set(recipients)):
                outcome("outcome_unknown", [], [], "invalid_smtp_response")
            else:
                rejected = [r for r in recipients if r in refused]
                accepted = [r for r in recipients if r not in refused]
                status = "accepted_by_smtp" if not rejected else ("partially_accepted" if accepted else "failed")
                outcome(status, accepted, rejected, "recipient_rejection" if rejected else "", refused)
        except (StoreError, DeliveryError):
            raise
        except smtplib.SMTPRecipientsRefused as exc:
            if set(exc.recipients) == set(recipients):
                outcome("failed", [], recipients, "all_recipients_rejected", exc.recipients)
            else:
                outcome("outcome_unknown", [], [], "ambiguous_recipient_rejection")
        except smtplib.SMTPResponseException:
            outcome("failed", [], recipients, "smtp_explicit_rejection")
        except Exception:
            if managed and data_started:
                # The per-reader loop records transport errors itself. Never
                # overwrite a saved partial receipt if persisting progress fails.
                raise
            outcome("outcome_unknown" if data_started else "failed", [], [] if data_started else recipients,
                    "smtp_completion_unknown" if data_started else "smtp_connection_failed")
        finally:
            if smtp is not None:
                try:
                    smtp.quit()
                except Exception:
                    # QUIT failure cannot reverse a known DATA acceptance.
                    pass
    result = coordinator.deliver(md_without_metadata, to_list, transport, finalization=finalization,
                                 retry_rejected=retry_rejected)
    print(f"[email] smtp_result={result.status} accepted_count={len(result.accepted)} rejected_count={len(result.rejected)}")
    return result
