"""Offline packaging test. Run this file directly for the PHP CLI integration check.

The pytest isolation policy does not allow non-Python child processes.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
from tools.ionos.build import build


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


READ, IMPORT = digest("offline read fixture"), digest("offline import fixture")
EDITOR = "editor@example.test"


def package(tmp_path):
    service = tmp_path / "configured.php"
    source = (ROOT / "web/cybermed/subscriptions.php").read_text(encoding="utf-8")
    service.write_text(source.replace("__EDITOR__", EDITOR).replace("__READ_HASH__", digest(READ))
                       .replace("__IMPORT_HASH__", digest(IMPORT)), encoding="utf-8")
    build(service, tmp_path)
    public = tmp_path / "public"
    gateway = public / "subscriptions.php"
    assert list(public.iterdir()) == [gateway]
    code = gateway.read_text(encoding="utf-8")
    assert not re.search(r"[\w.+%-]+@[\w.-]+|[0-9a-f]{64}", code, re.I)
    assert all(value not in code for value in (READ, IMPORT, digest(READ), digest(IMPORT), EDITOR))
    worker = (tmp_path / "private/cybermed-service.php").read_text(encoding="utf-8")
    assert all(value in worker for value in (EDITOR, digest(READ), digest(IMPORT)))
    assert READ not in worker and IMPORT not in worker
    return code


def test_keyless_gateway(tmp_path):
    package(tmp_path)


def check_cli(tmp_path):
    php = shutil.which(os.getenv("PHP_BINARY") or "php")
    if not php:
        raise SystemExit("Set PHP_BINARY to a PHP CLI with PDO SQLite and OpenSSL.")
    php = str(Path(php).resolve())
    code = package(tmp_path)
    host = tmp_path / "private"
    root = host / "democrit"
    gateway = root / "cybermed/subscriptions.php"
    gateway.parent.mkdir(parents=True)
    # Exercise the complete HTTP entry point with synthetic requests from stdin.
    worker = host / "cybermed-service.php"
    script = worker.read_text(encoding="utf-8").replace("if (PHP_SAPI==='cli') return;", "")
    worker.write_text(script.replace("php://input", "php://stdin")
                      .replace("return mail(", "return test_mail("), encoding="utf-8")
    gateway.write_text(code, encoding="utf-8")

    def request(action, status, key=None, *, method="POST", origin=None, **data):
        server = dict(DOCUMENT_ROOT=str(root), HTTPS="on", HTTP_HOST="democrit.org",
                      REQUEST_METHOD=method, CONTENT_TYPE="application/json", REMOTE_ADDR="192.0.2.1")
        if key:
            server["HTTP_X_CYBERMED_KEY"] = key
        if origin:
            server["HTTP_ORIGIN"] = origin
        setup = """$_SERVER=json_decode(getenv('SERVER_FIXTURE'),true);
            function test_mail($to,$subject,$body,$headers) {
                file_put_contents('outbox.txt',$body);
                return true;
            }
            register_shutdown_function(function(){fwrite(STDERR,(string)(http_response_code() ?: 200));});
            require 'democrit/cybermed/subscriptions.php';"""
        result = subprocess.run([php, "-d", "disable_functions=mail", "-r", setup], cwd=host,
                                env={"SERVER_FIXTURE": json.dumps(server)}, timeout=10, check=True,
                                input=json.dumps(dict(action=action, **data)), capture_output=True, text=True)
        assert result.stderr == str(status), action
        return json.loads(result.stdout)

    denied = {"ok": False, "error": "expired"}
    assert request("check", 403) == denied
    assert not (host / "cybermed-private").exists()
    assert request("check", 200, READ) == dict(ok=True, ready=False, mail=False)
    row = dict(email="reader@example.test", full=["weekly"], areas=[], cadence="weekly")
    assert request("import", 403, READ, profiles=[row]) == denied
    assert request("import", 200, IMPORT, profiles=[row]) == dict(ok=True, imported=1, skipped=0)
    assert request("check", 200, READ) == dict(ok=True, ready=True, mail=False)
    assert request("import", 409, IMPORT, profiles=[row]) == dict(ok=False, error="conflict")
    for key in (None, IMPORT):
        assert request("audience", 403, key, cadence="weekly") == denied
    assert request("audience", 200, READ, cadence="weekly") == dict(ok=True, emails=[row["email"]])
    assert request("audience", 200, READ, cadence="daily") == dict(ok=True, emails=[])
    for key in (None, IMPORT):
        assert request("audience", 403, key, cadence="weekly", with_unsubscribe=True) == denied
    result = request("audience", 200, READ, cadence="weekly", with_unsubscribe=True)
    token, = result["unsubscribe"]
    assert re.fullmatch("[a-f0-9]{64}", token)
    assert request("audience", 200, READ, cadence="daily", with_unsubscribe=True) == dict(
        ok=True, emails=[], unsubscribe=[])
    website = "https://democrit.org"
    assert request("request_stop", 200, origin=website, email="missing@example.test") == {"ok": True}
    outbox = host / "outbox.txt"
    assert not outbox.exists()
    assert request("request_stop", 200, origin=website, email=row["email"]) == {"ok": True}
    message = outbox.read_text(encoding="utf-8")
    assert "https://democrit.org/cybermed/#avsluta/" + token in message
    assert message.count("https://") == 1 and row["email"] not in message and "#manage" not in message
    assert request("unsubscribe", 403, method="GET", origin=website, token=token) == denied
    assert request("unsubscribe", 400, origin="https://example.test", token=token)["ok"] is False
    assert request("unsubscribe", 400, READ, token=token)["ok"] is False
    assert request("open", 403, origin=website, token=token) == denied
    assert request("audience", 200, READ, cadence="weekly", with_unsubscribe=True) == result
    assert request("unsubscribe", 200, origin=website, token=token) == {"ok": True}
    assert request("unsubscribe", 403, origin=website, token=token) == denied
    assert request("audience", 200, READ, cadence="weekly") == dict(ok=True, emails=[])
    assert row["email"].encode() not in (host / "cybermed-private/profiles.sqlite").read_bytes()
    assert [p for p in root.rglob("*") if p.is_file()] == [gateway]


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        check_cli(Path(folder).resolve())
