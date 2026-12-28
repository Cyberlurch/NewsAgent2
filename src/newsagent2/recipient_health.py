"""Short-lived address holds from delivery receipts. No mailbox writes or alerts."""
from __future__ import annotations

import imaplib
import json
import os
import re
import ssl
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from email import policy
from email.parser import BytesParser, Parser
from email.utils import parseaddr

WINDOW = timedelta(days=14)
MAX_BYTES = 65536


def bad_address(reply) -> bool:
    """Only unambiguous RCPT address errors. Quota, policy, DATA and 4xx don't qualify."""
    if not isinstance(reply, (tuple, list)) or len(reply) != 2 or reply[0] not in (550, 551, 553):
        return False
    info = reply[1]
    return isinstance(info, bytes) and bool(re.match(rb"^5\.1\.(?:1|10)(?:\s|$)", info.strip()))


def failures(raw: bytes):
    """Read machine fields only, never free text, forwarded mail or diagnostic prose."""
    if not isinstance(raw, bytes) or len(raw) > MAX_BYTES:
        return
    msg = BytesParser(policy=policy.default).parsebytes(raw)
    if (msg.get_content_type() != "multipart/report" or msg.get_param("report-type") != "delivery-status"
            or msg.get_all("Return-Path") != ["<>"]):
        return
    parts = list(msg.iter_parts())
    if len(parts) != 3 or parts[1].get_content_type() != "message/delivery-status":
        return
    original = parts[2]
    if original.get_content_type() == "text/rfc822-headers":
        headers = Parser(policy=policy.default).parsestr(original.get_content(), headersonly=True)
    elif original.get_content_type() == "message/rfc822" and len(original.get_payload()) == 1:
        headers = original.get_payload(0)
    else:
        return
    mids = headers.get_all("Message-ID", [])
    if len(mids) != 1 or not re.fullmatch(r"<[a-f0-9]{64}@newsagent2\.invalid>", mids[0]):
        return
    for block in parts[1].get_payload()[1:]:
        if (block.get_all("Action") != ["failed"] or block.get_all("Status") not in (["5.1.1"], ["5.1.10"])
                or len(block.get_all("Final-Recipient", [])) != 1):
            continue
        match = re.fullmatch(r"rfc822;\s*([^<>\s;,]+@[^<>\s;,]+)", block["Final-Recipient"].strip(), re.I)
        if not match:
            continue
        if block.get_all("Original-Recipient") and block.get_all("Original-Recipient") != [block["Final-Recipient"]]:
            continue
        yield str(mids[0]), match[1].casefold()


def _reports(user, password, since, stats=None):
    """Bound the read to recent MIME reports in the sender's INBOX on IONOS DE."""
    stats = {} if stats is None else stats
    stats.update(attempted=1, complete=0, fetched=0, fetch_errors=0)
    deadline = time.monotonic() + 10
    with imaplib.IMAP4_SSL("imap.ionos.de", 993, ssl_context=ssl.create_default_context(), timeout=4) as box:
        box.login(user, password)
        if box.select("INBOX", readonly=True)[0] != "OK":
            return
        stats["readonly"] = 1
        status, data = box.uid("SEARCH", None, "SINCE", since.strftime("%d-%b-%Y"),
                               "HEADER", "Content-Type", '"multipart/report"')
        if status != "OK" or not data or not isinstance(data[0], bytes):
            return
        uids = data[0].split()
        stats.update(search_ok=1, candidates=len(uids), capped=max(0, len(uids) - 20))
        for uid in reversed(uids[-20:]):
            if time.monotonic() >= deadline:
                stats["timeout"] = 1
                return
            status, records = box.uid("FETCH", uid, f"(BODY.PEEK[]<0.{MAX_BYTES}>)")
            if status != "OK":
                stats["fetch_errors"] += 1
                continue
            before = stats["fetched"]
            for part in records or ():
                if isinstance(part, tuple) and len(part) == 2 and isinstance(part[1], bytes):
                    stats["fetched"] += 1
                    yield part[1]
            if stats["fetched"] == before:
                stats["fetch_errors"] += 1
        stats["complete"] = int(not stats["capped"] and not stats["fetch_errors"])


def held_ids(coordinator, refs, key_id, *, now=None):
    """Resolve holds only on a fresh production handoff, before opening SMTP."""
    if coordinator.mode != "real" or coordinator.initial_receipt:
        return set()
    now = now or datetime.now(timezone.utc)
    eligible, held = {}, set()
    audience = set(refs.values())
    for row in coordinator.journal["editions"].values():
        if (row["report_key"] != coordinator.report_key or not row["edition_id"].endswith(":production")
                or row.get("recipient_key_id") != key_id or row["edition_id"] == coordinator.edition_id):
            continue
        stamp = datetime.fromisoformat((row.get("hard_bounce_at_utc") or row["updated_at_utc"]).replace("Z", "+00:00"))
        if not stamp.tzinfo or not now - WINDOW < stamp <= now:
            continue
        held.update(audience.intersection(row.get("hard_bounces", [])))
        if audience.intersection(row["accepted"]):
            eligible[row["message_id"]] = set(row["accepted"])
    user = os.getenv("SMTP_USER", "")
    sender = os.getenv("EMAIL_FROM") or user
    stats = dict(attempted=0, readonly=0, search_ok=0, complete=0, direct_holds=len(held),
                 eligible_editions=len(eligible), parse_errors=0, matched_pairs=0, dsn_holds=0)
    if (not eligible or (os.getenv("SMTP_HOST") or "").lower() != "smtp.ionos.de"
            or not user or "@" not in user or parseaddr(sender)[1].casefold() != user.casefold()
            or os.getenv("BOUNCE_IMAP_ENABLED", "1") != "1"):
        stats["skipped"] = "configuration" if eligible else "no_history"
        _audit(stats)
        return held
    seen = defaultdict(set)
    addresses = {address.casefold(): ref for address, ref in refs.items()}
    try:
        for raw in _reports(user, os.environ["SMTP_PASS"], now - WINDOW, stats):
            try:
                for mid, address in failures(raw):
                    ref = addresses.get(address)
                    if ref and ref in eligible.get(mid, ()):
                        seen[ref].add(mid)
            except Exception:
                stats["parse_errors"] += 1
                continue  # One malformed report must not affect other receipts.
    except Exception:
        stats.update(error=1, complete=0)
    if stats["parse_errors"]:
        stats["complete"] = 0
    pauses = {ref for ref, editions in seen.items() if len(editions) >= 2}
    stats.update(matched_pairs=sum(map(len, seen.values())), dsn_holds=len(pauses))
    _audit(stats)
    return held | pauses


def _audit(stats):
    # Fixed internal counters only. A logging outage must never block SMTP.
    try:
        print("[recipient-health] " + json.dumps(stats, sort_keys=True), flush=True)
    except OSError:
        pass
