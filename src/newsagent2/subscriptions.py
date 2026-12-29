"""Private, read-only Cybermed audience lookup. No recipient data is cached on disk."""
from __future__ import annotations

import http.client
import json
import os
import re

MANAGE = "https://democrit.org/cybermed/#manage"
CADENCES = ("daily", "weekly", "monthly")
SOURCE = "cybermed_subscriptions"
_LIMIT = 1024 * 1024


def managed():
    # The independent flag prevents a missing/rotated key from resubscribing
    # withdrawn mailboxes via the old static list after cutover.
    return bool(os.getenv("CYBERMED_AUDIENCE_KEY") or os.getenv("CYBERMED_MANAGED") == "1")


def mailbox(value):
    """Single mailbox only, with the same syntax as the subscription service."""
    if not isinstance(value, str) or len(value) > 254 or not re.fullmatch(
        r"[A-Za-z0-9_+%-]+(?:\.[A-Za-z0-9_+%-]+)*@"
        r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+[A-Za-z]{2,63}", value
    ) or len(value.split("@")[0]) > 64:
        raise ValueError("invalid_address")
    return value.casefold()


def unique(pairs):
    if len(dict(pairs)) != len(pairs):
        raise ValueError("duplicate_key")
    return dict(pairs)


def _post(action, fields):
    """One bounded HTTPS POST. No redirect, retry, URL parameters, or body logging."""
    try:
        if action not in ("import", "audience"):
            raise ValueError
        key = os.environ["CYBERMED_IMPORT_KEY" if action == "import" else "CYBERMED_AUDIENCE_KEY"]
        if not re.fullmatch("[a-f0-9]{64}", key):
            raise ValueError
        body = json.dumps({**fields, "action": action}, separators=(",", ":")).encode()
        if len(body) > _LIMIT:
            raise ValueError
        connection = http.client.HTTPSConnection("democrit.org", timeout=15)
        try:
            connection.request("POST", "/cybermed/subscriptions.php", body,
                               {"Content-Type": "application/json", "X-Cybermed-Key": key})
            response = connection.getresponse()
            if response.status != 200 or response.headers.get_content_type() != "application/json":
                raise ValueError
            raw = response.read(_LIMIT + 1)
            if len(raw) > _LIMIT:
                raise ValueError
            data = json.loads(raw, object_pairs_hook=unique)
            if not isinstance(data, dict) or data.get("ok") is not True:
                raise ValueError
            return data
        finally:
            connection.close()
    except Exception:
        raise RuntimeError("cybermed_subscription_service_unavailable") from None


def audience(cadence):
    if cadence not in (*CADENCES, "yearly", "topics"):
        raise ValueError("unknown_cadence")
    data = _post("audience", {"cadence": cadence})
    field = "recipients" if cadence == "topics" else "emails"
    if set(data) != {"ok", field} or not isinstance(data[field], list):
        raise RuntimeError("invalid_subscription_response")
    if cadence == "topics":
        # Strict profile schema, active flag, topic validation and duplicate
        # rejection are shared with the existing isolated team sender.
        return json.dumps({"version": 2, "recipients": data[field]})
    return list(dict.fromkeys(mailbox(value) for value in data[field]))


def import_once():
    """Only callable in the dedicated manual import workflow, never during delivery."""
    if (os.getenv("GITHUB_REPOSITORY") != "Cyberlurch/NewsAgent2" or
            os.getenv("GITHUB_REF") != "refs/heads/main" or
            os.getenv("GITHUB_EVENT_NAME") != "workflow_dispatch" or
            os.getenv("GITHUB_RUN_ATTEMPT") != "1" or
            os.getenv("EMAIL_MODE") != "none" or os.getenv("SEND_EMAIL") != "0" or
            managed() or os.getenv("TEST_RECIPIENTS_CONFIG_JSON")):
        raise RuntimeError("invalid_subscription_import_scope")
    from .emailer import _get_recipients
    from tools.cybermed_teams import subscriptions

    profiles = {}

    def profile(address):
        address = mailbox(address)
        return profiles.setdefault(address, {"email": address, "full": [], "areas": [], "cadence": "weekly"})

    # No generic file/EMAIL_TO fallback is imported. A malformed secret must
    # abort the entire transfer before the server marks the import completed.
    sources = {"RECIPIENTS_CONFIG_JSON", "RECIPIENTS_JSON_CYBERMED",
               *("RECIPIENTS_JSON_CYBERMED_" + cadence.upper() for cadence in CADENCES)}
    for name in sources:
        if os.getenv(name) and not isinstance(json.loads(os.environ[name], object_pairs_hook=unique), (dict, list)):
            raise ValueError("invalid_legacy_config")
    for cadence in CADENCES:
        emails, source = _get_recipients("cybermed", cadence)
        if emails and source not in {"env:" + name for name in sources}:
            raise ValueError("unexpected_import_source")
        for address in emails:
            full = profile(address)["full"]
            if cadence not in full:
                full.append(cadence)
    for address, cadence, areas in subscriptions(os.getenv("TEAM_SUBSCRIPTIONS_JSON", "")):
        profile(address).update(areas=sorted(areas), cadence=cadence)
    if not profiles:
        raise RuntimeError("empty_subscription_import")
    result = _post("import", {"profiles": list(profiles.values())})
    if (set(result) != {"ok", "imported", "skipped"} or
            any(type(n) is not int or n < 0 for n in (result["imported"], result["skipped"])) or
            result["imported"] + result["skipped"] != len(profiles)):
        raise RuntimeError("invalid_import_response")
    return result["imported"], result["skipped"]


if __name__ == "__main__":
    try:
        imported, skipped = import_once()
        print(f"Cybermed: {imported} imported, {skipped} existing preferences preserved. No email sent.")
    except Exception:
        raise SystemExit("Cybermed import did not complete verification. Check server status before retrying.") from None
