"""Private, read-only Cybermed audience lookup. No recipient data is cached on disk."""
from __future__ import annotations

import http.client
import json
import os
import re

MANAGE = "https://democrit.org/cybermed/#manage"
STOP = "https://democrit.org/cybermed/#avsluta/"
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
    stage = "credential"
    try:
        if action not in ("import", "audience"):
            raise ValueError
        key = os.environ["CYBERMED_IMPORT_KEY" if action == "import" else "CYBERMED_AUDIENCE_KEY"]
        if not re.fullmatch("[a-f0-9]{64}", key):
            raise ValueError
        stage = "payload"
        body = json.dumps({**fields, "action": action}, separators=(",", ":")).encode()
        if len(body) > _LIMIT:
            raise ValueError
        stage = "https"
        connection = http.client.HTTPSConnection("democrit.org", timeout=15)
        try:
            connection.request("POST", "/cybermed/subscriptions.php", body,
                               {"Content-Type": "application/json", "X-Cybermed-Key": key,
                                "User-Agent": "NewsAgent2/Cybermed", "Accept": "application/json"})
            response = connection.getresponse()
            stage = {400: "request", 403: "authorization", 409: "already_imported",
                     429: "throttle", 503: "storage", 200: "response"}.get(response.status, "http")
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
        if action == "import":
            raise RuntimeError("import_" + stage) from None
        raise RuntimeError("cybermed_subscription_service_unavailable") from None


def audience(cadence, *, stop_links: dict[str, str] | None = None):
    """Only delivery requests personal links. Bind them before any holds or filtering."""
    if cadence not in (*CADENCES, "yearly", "topics"):
        raise ValueError("unknown_cadence")
    field = "recipients" if cadence == "topics" else "emails"
    options = {"with_unsubscribe": True} if stop_links is not None else {}
    data = _post("audience", {"cadence": cadence, **options})
    keys = {"ok", field}
    if stop_links is not None:
        keys.add("unsubscribe")
    if set(data) != keys or not isinstance(data[field], list):
        raise RuntimeError("invalid_subscription_response")
    rows = data[field]
    if cadence == "topics" and not all(isinstance(row, dict) for row in rows):
        raise RuntimeError("invalid_subscription_response")
    addresses = [mailbox(row.get("email") if cadence == "topics" else row) for row in rows]
    if stop_links is not None:
        tokens = data["unsubscribe"]
        if (not isinstance(tokens, list) or len(tokens) != len(addresses)
                or not all(isinstance(t, str) and re.fullmatch(r"[a-f0-9]{64}", t) for t in tokens)
                or len(set(tokens)) != len(tokens) or len(set(addresses)) != len(addresses)):
            raise RuntimeError("invalid_subscription_response")
        stop_links.update({addr: STOP + t for addr, t in zip(addresses, tokens, strict=True)})
    if cadence == "topics":
        # Strict profile schema, active flag, topic validation and duplicate
        # rejection are shared with the existing isolated team sender.
        return json.dumps({"version": 2, "recipients": rows})
    return list(dict.fromkeys(addresses))


def _check_import_counts(profiles):
    """Keep expected counts out of public dispatch inputs and runner logs."""
    verify = os.getenv("CYBERMED_VERIFY_COUNTS", "false")
    if verify == "false":
        return
    if verify != "true":
        raise ValueError("invalid_verification_option")
    expected = json.loads(os.getenv("CYBERMED_IMPORT_COUNTS", ""), object_pairs_hook=unique)
    actual = {c: sum(c in row["full"] for row in profiles.values()) for c in CADENCES}
    actual["total"] = len(profiles)
    if (not isinstance(expected, dict) or any(type(n) is not int for n in expected.values())
            or expected != actual):
        raise ValueError("invalid_import_counts")


def import_once():
    """Only callable in the dedicated manual import workflow, never during delivery."""
    if (os.getenv("GITHUB_REPOSITORY") != "Cyberlurch/NewsAgent2" or
            os.getenv("GITHUB_REF") != "refs/heads/main" or
            os.getenv("GITHUB_EVENT_NAME") != "workflow_dispatch" or
            os.getenv("GITHUB_RUN_ATTEMPT") != "1" or
            os.getenv("EMAIL_MODE") != "none" or os.getenv("SEND_EMAIL") != "0" or
            managed() or os.getenv("TEST_RECIPIENTS_CONFIG_JSON")):
        raise RuntimeError("invalid_subscription_import_scope")
    from tools.cybermed_teams import subscriptions

    profiles = {}

    def profile(address):
        address = mailbox(address)
        return profiles.setdefault(address, {"email": address, "full": [], "areas": [], "cadence": "weekly"})

    # One explicit list per cadence, even if empty. Reject ambiguous shapes
    # rather than silently dropping a list or applying a delivery fallback.
    config = json.loads(os.getenv("RECIPIENTS_CONFIG_JSON", ""), object_pairs_hook=unique)
    if (not isinstance(config, dict) or set(config) - {"cybermed", "cyberlurch"}
            or not isinstance(config.get("cybermed"), dict)
            or set(config["cybermed"]) != set(CADENCES)):
        raise ValueError("invalid_legacy_config")
    for cadence in CADENCES:
        emails = config["cybermed"][cadence]
        if not isinstance(emails, list):
            raise ValueError("invalid_legacy_list")
        for address in emails:
            full = profile(address)["full"]
            if cadence not in full:
                full.append(cadence)
    for address, cadence, areas in subscriptions(os.getenv("TEAM_SUBSCRIPTIONS_JSON", "")):
        profile(address).update(areas=sorted(areas), cadence=cadence)
    if not 1 <= len(profiles) <= 500:
        raise RuntimeError("invalid_subscription_import_size")
    _check_import_counts(profiles)
    result = _post("import", {"profiles": list(profiles.values())})
    if (set(result) != {"ok", "imported", "skipped"} or
            any(type(n) is not int or n < 0 for n in (result["imported"], result["skipped"])) or
            result["imported"] + result["skipped"] != len(profiles)):
        raise RuntimeError("invalid_import_response")
    return result["imported"], result["skipped"]


def _failure_category(exc):
    # Public workflow output must never interpolate an exception or response.
    if isinstance(exc, json.JSONDecodeError):
        return "configuration_json"
    if isinstance(exc, ImportError):
        return "dependencies"
    for label in (
        "invalid_subscription_import_scope", "invalid_legacy_config", "invalid_legacy_list",
        "invalid_address", "duplicate_key", "invalid_subscription_import_size",
        "invalid_verification_option", "invalid_import_counts", "invalid_team_configuration",
        "invalid_profile", "import_credential", "import_payload", "import_https", "import_http",
        "import_request", "import_authorization", "import_already_imported", "import_throttle",
        "import_storage", "import_response", "invalid_import_response",
    ):
        if exc.args == (label,):
            return label
    return "internal"


if __name__ == "__main__":
    try:
        import_once()
        print("Cybermed import verified. No email sent.")
    except Exception as exc:
        category = _failure_category(exc)
        raise SystemExit(f"Cybermed import stopped ({category}). Check server status before retrying.") from None
