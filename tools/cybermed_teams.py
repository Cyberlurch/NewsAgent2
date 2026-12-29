"""One private Cybermed reading list per opted-in address and period.

The workflow supplies a durable one-way claim. This module never writes the
regular newsletter journal, generates new clinical evidence or exports a list.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from email.message import EmailMessage
from email.policy import SMTP
from email.utils import format_datetime, parseaddr
import hashlib
import hmac
import html
import json
import os
import re
import smtplib
import ssl
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from newsagent2.clinical_editorial import ensure_paper_picks
from newsagent2.clinical_reader import verified_reader_summary
from newsagent2.paper_delivery import apply_publication_status
from newsagent2.pubmed_presentation import reader_rating_line
from newsagent2.cybermed_quality import assert_no_generation_error_text
from newsagent2.delivery import load_journal
from newsagent2.recipient_health import held_ids
from newsagent2.run_context import path_for
if __package__:
    from . import export_cybermed as export
else:
    import export_cybermed as export

PORTAL = "https://democrit.org/cybermed/"
MANAGE = PORTAL + "#manage"
AREAS = {
    "general-icu": "Intensive care", "cns": "Neuro & pain", "resp": "Respiratory care",
    "circ": "Circulation", "renal": "Kidney & dialysis", "nutrition": "Nutrition",
    "access": "Vascular access", "ethics": "Ethics", "donation": "Organ donation",
    "infection": "Infection & coagulation", "general-op": "Anaesthesia", "nora": "NORA",
    "surgery": "Surgery & urology", "obs": "Obstetrics & gynaecology", "ent": "ENT & dental",
    "ortho": "Orthopaedics & regional anaesthesia", "paeds": "Paediatrics",
    "transport": "Transport & preparedness", "acute": "Emergency care", "education": "Education",
    "research": "Research", "documentation": "Documentation",
}


def period(day: date, cadence: str):
    if cadence == "sample":
        return day - timedelta(days=29), day
    if cadence == "daily" and day.weekday() < 5:
        return day - timedelta(days=2 if day.weekday() == 0 else 0), day
    if cadence == "weekly" and day.weekday() == 4:
        return day - timedelta(days=6), day
    if cadence == "monthly" and day.day == 1:
        end = day - timedelta(days=1)
        return end.replace(day=1), end
    return None


def _address(value):
    # Exactly one ordinary ASCII mailbox. No display names or SMTP syntax.
    if not isinstance(value, str) or len(value) > 254 or not re.fullmatch(
        r"[A-Za-z0-9_+%-]+(?:\.[A-Za-z0-9_+%-]+)*@"
        r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+[A-Za-z]{2,63}", value
    ) or len(value.split("@")[0]) > 64:
        raise ValueError("invalid_address")
    return value.casefold()


def _unique(pairs):
    if len(dict(pairs)) != len(pairs):
        raise ValueError("duplicate_key")
    return dict(pairs)


def subscriptions(raw):
    if not raw.strip():
        return []
    data = json.loads(raw, object_pairs_hook=_unique)
    if (not isinstance(data, dict) or set(data) != {"version", "recipients"}
            or type(data["version"]) is not int or data["version"] != 2
            or not isinstance(data["recipients"], list) or len(data["recipients"]) > 500):
        raise ValueError("invalid_team_configuration")
    active, seen = [], set()
    for row in data["recipients"]:
        if not isinstance(row, dict) or set(row) != {"email", "cadence", "areas", "enabled", "confirmed"}:
            raise ValueError("invalid_profile")
        address = _address(row["email"])
        topics = row["areas"]
        if (address in seen or row["cadence"] not in ("daily", "weekly", "monthly")
                or type(row["enabled"]) is not bool or type(row["confirmed"]) is not bool
                or not isinstance(topics, list) or not topics or any(t not in AREAS for t in topics)):
            raise ValueError("invalid_profile")
        seen.add(address)
        if row["confirmed"] and row["enabled"]:
            active.append((address, row["cadence"], set(topics)))
    return active


def _profiles(mode, *, stop_links=None):
    if mode == "real":
        from newsagent2.subscriptions import audience, managed
        return subscriptions(audience("topics", stop_links=stop_links) if managed()
                             else os.getenv("TEAM_SUBSCRIPTIONS_JSON", ""))
    from newsagent2.emailer import _delivery_recipients
    recipients, source = _delivery_recipients("cybermed", "daily", "test")
    if len(recipients) != 1 or source != "test_config":
        raise ValueError("single_test_recipient_required")
    return [(_address(recipients[0]), "sample", {"resp", "renal"})]


def _library():
    store = json.loads(path_for("CYBERMED_DAILY_DIGEST_STATE_PATH").read_text(encoding="utf-8"))
    # Legacy bottom lines can be stale. Use only a summary that passes the
    # same source, identity and evidence checks as the standard publication.
    originals = {}
    for _, rows in sorted(export._production_rows(store), key=lambda x: x[0]):
        # A stored digest may predate the final Daily ranking pass. Use the same
        # criteria on the in-memory edition before filtering by topic. A topic
        # with no qualifying selection must not acquire its own arbitrary star.
        ensure_paper_picks(apply_publication_status(rows), "daily")
        for row in rows:
            if row.get("source_type") == "pubmed":
                originals[str(row.get("pmid"))] = row
    archive = export.build_archive(store)
    for p in archive["papers"]:
        raw = originals.get(p["id"], {})
        if (p["kind"] != "notice" and raw
                and p["doi"] == export._doi(raw.get("doi"))
                and p["title"] == export._text(raw.get("title"), 900)):
            p["ratings"] = reader_rating_line(raw)
            if raw.get("clinical_summary"):
                p["summary"] = export._text(verified_reader_summary(raw), 900)
    picks = json.loads((export.ROOT / "web/cybermed/picks.json").read_text(encoding="utf-8"))
    return archive, picks


def select(archive, picks, topics, start, end):
    rows = archive["papers"]
    blocked = set(archive.get("blockedPmids", []))
    withdrawn = set(archive.get("blockedDois", []))
    for p in rows:
        if p["kind"] == "notice":
            blocked.update([p["id"], *p.get("related", [])])
            if p["doi"]:
                withdrawn.add(p["doi"].lower())
    merged = {p["id"]: p for p in rows}
    for p in picks:
        key, doi = p["id"], p["doi"].lower()
        if (not re.fullmatch(r"[1-9][0-9]{0,9}|WHO-[0-9]{13}", key) or key in blocked or doi in withdrawn
                or p["added"] > end.isoformat()):
            continue
        old = merged.get(key, {})
        if old.get("doi") and doi and old["doi"].lower() != doi:
            continue
        merged[key] = {**p, "ratings": old.get("ratings", ""),
                       "areas": sorted(set(p["areas"]) | set(old.get("areas", []))),
                       "added": max(p["added"], old.get("added", "")), "editorial": True}
    rank = {"guideline": 1, "consensus": 1, "rct": 3, "review": 4}
    chosen, seen = [], set()
    candidates = [p for p in merged.values() if start.isoformat() <= p["added"] <= end.isoformat()
                  and topics.intersection(p["areas"])]
    candidates.sort(key=lambda p: p["added"], reverse=True)
    candidates.sort(key=lambda p: (min(rank.get(p["kind"], 5), 2 if p["top"] else 5),
                                   not p.get("editorial", False)))
    for p in candidates:
        doi = p["doi"].lower()
        if p["kind"] == "notice" or p["id"] in blocked or doi in withdrawn or (doi and doi in seen):
            continue
        seen.add(doi)
        chosen.append(p)
    return chosen


def _literal(s):
    # Entity-escape Markdown metacharacters too. Untrusted titles cannot
    # introduce links or extra markup in the Markdown-to-HTML conversion.
    return re.sub(r"[\[\]\\*_`~!]", lambda m: f"&#{ord(m[0])};", html.escape(s, quote=False))


def _paper_url(p):
    return PORTAL + "#paper/" + p["id"]


def _markdown(rows, archive, topics, cadence, start, end):
    from newsagent2.practice_review import weekly_club, practice_review, PRACTICE_LABELS, PRIOR_GUIDANCE
    label = "TEST · 30-day sample" if cadence == "sample" else cadence.title()
    areas = " · ".join(name for code, name in AREAS.items() if code in topics)
    interval = str(start) if start == end else f"{start} – {end}"
    md = [f"# Cybermed · Team edition · {label}", f"**{areas}**", f"Added to Cybermed · {interval}"]
    normal = [p for p in rows if p["kind"] != "notice"]
    club = {}
    if cadence in ("weekly", "sample") and normal:
        curated = [p for p in normal if p.get("editorial")]
        club = weekly_club({**archive, "papers": normal}, picks=curated, as_of=end.isoformat())
        normal.sort(key=lambda p: p["id"] != club.get("id"))
    # Keep every guideline. Limit other items for a short team brief.
    featured = [p for p in normal if p["kind"] in {"guideline", "consensus"} or p["id"] == club.get("id")]
    others = [p for p in normal if p not in featured]
    shown = featured + others[:max(0, 8 - len(featured))]
    shown.sort(key=lambda p: (p["id"] != club.get("id"), not p["top"]))
    remaining = "Also in your areas" if club or any(p["top"] for p in shown) else "Selected papers"
    section = ""
    for p in shown:
        current = p["id"] == club.get("id")
        if current:
            md.extend(["## Journal club of the week", "**Clinical question**  " + _literal(club["question"])])
        else:
            target = "Top Picks" if p["top"] else remaining
            if target != section:
                md.append("## " + target)
                section = target
        url = f"https://pubmed.ncbi.nlm.nih.gov/{p['id']}/" if p["id"].isdigit() else "https://www.who.int/publications/i/item/" + p["id"][4:]
        md.append(f"**[{_literal(p['title'])}]({url})** — *{_literal(p['journal'])}*")
        rating = " · ".join(filter(None, ["⭐ Top pick" if p["top"] else "", p.get("ratings")]))
        if rating:
            md.append(_literal(rating))
        links = f"[Cybermed]({_paper_url(p)}) · Added {p['added']}"
        if re.fullmatch(r"https://pmc\.ncbi\.nlm\.nih\.gov/articles/PMC[1-9][0-9]*/", p.get("free", "")):
            links += f" · [Free full text]({p['free']})"
        md.append(links)
        if p.get("summary"):
            md.append("**BOTTOM LINE:** " + _literal(p["summary"]))
        if current or p["top"]:
            info = practice_review(p)
            if info:
                md.append(f"**Practice changing?** {PRACTICE_LABELS[info['code']]} · {_literal(info['why'])}")
        if current:
            also = club.get("also", "")
            if re.fullmatch(r"[1-9][0-9]{0,9}", also) and also not in archive.get("blockedPmids", []):
                name = PRIOR_GUIDANCE[p["id"]][1]
                md.append(f"[Compare with {name}](https://pubmed.ncbi.nlm.nih.gov/{also}/)")
            md.append("**For discussion**  " + _literal(club["discussion"]))
    if len(normal) > len(shown):
        md.append(f"{len(normal) - len(shown)} more matches in [the archive]({PORTAL}#archive).")
    return "\n\n".join(md)


def _message(address, sender, opaque, body, cadence, day, *, stop_link=None):
    from newsagent2 import emailer
    assert_no_generation_error_text(body, boundary="team_email")
    if not stop_link:
        body += f"\n\n[Manage subscription or unsubscribe]({MANAGE})"
    rendered = emailer._render_email_html(body, report_key="cybermed", cadence=cadence)
    plain = emailer._plain_email(rendered)
    if stop_link:
        plain, rendered = emailer._subscription_footer(plain, rendered, stop_link)
    # Keep the complete HTTPS List-Unsubscribe URI on one ASCII header line.
    msg = EmailMessage(policy=SMTP.clone(max_line_length=160))
    msg["From"], msg["To"] = sender, address
    msg["Message-ID"] = f"<{opaque}@newsagent2.invalid>"
    msg["Date"] = format_datetime(datetime.now(ZoneInfo("Europe/Stockholm")))
    msg["List-Unsubscribe"] = f"<{stop_link or MANAGE}>"
    prefix = "[TEST] " if cadence == "sample" else ""
    msg["Subject"] = f"{prefix}Cybermed · Team edition · {cadence.title()} · {day}"
    msg.set_content(plain)
    msg.add_alternative(rendered, subtype="html")
    return msg.as_bytes()


def _mac(key, value):
    return hmac.new(key, value.encode(), hashlib.sha256).hexdigest()


def _held(key, addresses):
    ctx = SimpleNamespace(mode="real", report_key="cybermed", initial_receipt=None,
                          edition_id="team", journal=load_journal(path_for("DELIVERY_JOURNAL_PATH")))
    refs = {a: _mac(key, a) for a in addresses}
    holds = held_ids(ctx, refs, _mac(key, "newsagent2-key-id"))
    return {a for a in refs if refs[a] in holds}


def _send(claim, opaque, sender, address, payload):
    smtp = smtplib.SMTP(os.environ["SMTP_HOST"], int(os.getenv("SMTP_PORT") or "587"), timeout=30)
    try:
        smtp.starttls(context=ssl.create_default_context())
        smtp.login(os.environ["SMTP_USER"], os.environ["SMTP_PASS"])
        acquired = claim(opaque)
        if acquired is False:
            return False
        if acquired is not True:
            raise RuntimeError("claim_failed")
        if smtp.sendmail(sender, [address], payload) != {}:
            raise RuntimeError("smtp_not_accepted")
        return True
    finally:
        try:
            smtp.quit()
        except Exception:
            smtp.close()


def _today():
    return datetime.now(ZoneInfo("Europe/Stockholm")).date()


def _run(mode, claim):
    counts = dict(accepted=0, already_claimed=0, empty=0, held=0, disabled=0)
    if (mode not in ("real", "test") or mode != os.getenv("EMAIL_MODE")
            or os.getenv("GITHUB_REF") != "refs/heads/main"
            or os.getenv("GITHUB_EVENT_NAME") != ("schedule" if mode == "real" else "workflow_dispatch")):
        raise RuntimeError("invalid_team_route")
    if os.getenv("SEND_EMAIL") != "1":
        counts["disabled"] = 1
        return counts
    day = _today()
    stop_links = {}
    due = [(addr, freq, topics, span) for addr, freq, topics in _profiles(mode, stop_links=stop_links)
           if (span := period(day, freq))]
    if not due:
        return counts
    key = os.environ["DELIVERY_RECIPIENT_HMAC_KEY"].encode()
    if len(key) < 32 or not all(os.getenv(k) for k in ("SMTP_HOST", "SMTP_USER", "SMTP_PASS")):
        raise RuntimeError("team_configuration_missing")
    sender = _address(parseaddr(os.getenv("EMAIL_FROM") or os.environ["SMTP_USER"])[1])
    run = os.getenv("GITHUB_RUN_ID", "")
    if mode == "test" and not re.fullmatch(r"[0-9]+", run):
        raise RuntimeError("test_id_missing")
    held = _held(key, [item[0] for item in due]) if mode == "real" else set()
    archive, picks = _library()
    for address, cadence, topics, (start, end) in due:
        if address in held:
            counts["held"] += 1
            continue
        rows = select(archive, picks, topics, start, end)
        if not rows:
            counts["empty"] += 1
            continue
        identity = f"team:{address}:{cadence}:{start}:{end}" if mode == "real" else f"team-test:{run}:{address}"
        opaque = _mac(key, identity)
        body = _markdown(rows, archive, topics, cadence, start, end)
        payload = _message(address, sender, opaque, body, cadence, end, stop_link=stop_links.get(address))
        accepted = _send(claim, opaque, sender, address, payload)
        counts["accepted" if accepted else "already_claimed"] += 1
    return counts


def run(mode, claim):
    """No exception text from JSON, the mailbox, SMTP or credentials escapes."""
    try:
        return _run(mode, claim)
    except Exception:
        raise RuntimeError("team_edition_failed_check_reservations_before_retry") from None
