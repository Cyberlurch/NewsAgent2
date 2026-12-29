"""One sealed team run. A production claim is persisted before SMTP, never retried."""
import os
import re
import subprocess
import sys

REMOTE = "https://github.com/Cyberlurch/NewsAgent2.git"
REF = "refs/heads/cybermed-team-claims"
KEY = re.compile(r"[0-9a-f]{64}")
SHA = re.compile(r"[0-9a-f]{40}")


def mode_for(env):
    if (env.get("GITHUB_REPOSITORY") != "Cyberlurch/NewsAgent2" or
            env.get("GITHUB_REF") != "refs/heads/main" or env.get("GITHUB_RUN_ATTEMPT") != "1"):
        raise ValueError("invalid dispatch")
    event = env.get("GITHUB_EVENT_NAME")
    if event == "schedule" and not env.get("REQUEST") and not env.get("TEST_RECIPIENTS_CONFIG_JSON"):
        return "real"
    if (event == "workflow_dispatch" and env.get("REQUEST") in ("check", "test")
            and not env.get("TEAM_SUBSCRIPTIONS_JSON") and not env.get("CYBERMED_AUDIENCE_KEY")
            and not env.get("GH_TOKEN")):
        return env["REQUEST"]
    raise ValueError("ambiguous dispatch")


def git(*args, data=""):
    # Never hand the subscriber list or SMTP credentials to a child process.
    env = {k: os.environ[k] for k in ("PATH", "HOME", "GH_TOKEN")}
    env["GIT_TERMINAL_PROMPT"] = "0"
    cmd = ["git", "-c", "credential.helper=!gh auth git-credential", "-c", "user.name=github-actions",
           "-c", "user.email=github-actions@users.noreply.github.com", *args]
    p = subprocess.run(cmd, input=data, capture_output=True, env=env, text=True, timeout=30, check=True)
    return p.stdout.rstrip("\n")


class Claims:
    """Compare-and-append on an independent, single-file, opaque ledger."""
    def __init__(self, mode):
        self.mode = mode
        self.entries = set()
        self.head = ""

    def load(self):
        found = git("ls-remote", "--refs", REMOTE, REF)
        if not found:
            return
        sha, ref = found.split()
        if ref != REF or not SHA.fullmatch(sha):
            raise ValueError
        git("fetch", "--no-tags", "--depth=1", REMOTE, REF)
        if git("rev-parse", "FETCH_HEAD") != sha or not re.fullmatch(
                r"100644 blob [0-9a-f]{40}\tclaims.txt", git("ls-tree", sha)):
            raise ValueError
        rows = git("show", sha + ":claims.txt").splitlines()
        if not rows or not all(KEY.fullmatch(x) for x in rows):
            raise ValueError
        self.head, self.entries = sha, set(rows)

    def __call__(self, token):
        if not KEY.fullmatch(token):
            raise ValueError
        if self.mode == "test":
            if self.entries:
                return False
            self.entries.add(token)
            return True
        if self.mode != "real":
            raise ValueError
        if not self.head:
            self.load()
        if token in self.entries:
            return False
        body = "\n".join(sorted(self.entries | {token})) + "\n"
        blob = git("hash-object", "-w", "--stdin", data=body)
        tree = git("mktree", data=f"100644 blob {blob}\tclaims.txt\n")
        parent = ["-p", self.head] if self.head else []
        commit = git("commit-tree", tree, *parent, "-m", "Reserve a Cybermed team delivery")
        if not SHA.fullmatch(commit):
            raise ValueError
        # A concurrent push is rejected by ordinary fast-forward checks.
        git("push", REMOTE, commit + ":" + REF)
        self.head = commit
        self.entries.add(token)
        return True


def main(check):
    from cybermed_teams import run
    mode = mode_for(os.environ)
    if check:
        print("Team routing validated. No delivery in this step.")
        return
    if mode == "check" or mode != os.getenv("EMAIL_MODE"):
        raise ValueError
    from newsagent2.subscriptions import managed
    if os.getenv("SEND_EMAIL") != "1" or (mode == "real" and not managed() and not os.getenv("TEAM_SUBSCRIPTIONS_JSON")):
        print("No active team configuration or delivery paused.")
        return
    result = run(mode, Claims(mode))
    if mode == "test" and result["accepted"] != 1:
        raise ValueError
    print("Team delivery", mode, " ".join(f"{key}={int(result[key])}" for key in
          ("accepted", "held", "already_claimed", "empty", "disabled")))


if __name__ == "__main__":
    try:
        main(sys.argv[1:] == ["--check"])
    except Exception:
        sys.exit("Team dispatch stopped. Verify configuration and claims before any further dispatch.")
