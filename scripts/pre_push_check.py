"""Review reachable Git content and personal commit identity without printing secrets."""

import json
import re
import subprocess
from pathlib import Path, PurePosixPath

PATTERNS = {
    "github_token": re.compile(rb"(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})"),
    "aws_access_key": re.compile(rb"(?:AKIA|ASIA)[A-Z0-9]{16}"),
    "private_key": re.compile(rb"-----BEGIN (?:RSA |EC |DSA |OPENSSH )?PRIVATE KEY-----"),
    "jwt": re.compile(rb"eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"),
    "credential_url": re.compile(rb"https?://[^\s/@:]+:[^\s/@]+@"),
    "secret_assignment": re.compile(
        rb"(?i)(?:password|secret|api[_-]?key|access[_-]?token)\s*[:=]\s*[\"'][^\s\"']{16,}[\"']"
    ),
}
PRIVATE_PARTS = {".aws", ".ssh", ".codex", ".claude", ".venv", "workspace"}


def content_findings(path: str, data: bytes) -> list[str]:
    parts = PurePosixPath(path).parts
    findings = []
    if (
        set(parts) & PRIVATE_PARTS
        or any(p == ".env" or p.startswith(".env.") for p in parts)
        or path.endswith((".pem", ".key", ".p12", ".pfx", ".duckdb", ".docx"))
    ):
        findings.append("private_file_path")
    findings.extend(name for name, pattern in PATTERNS.items() if pattern.search(data))
    return findings


def git(*args: str) -> bytes:
    return subprocess.check_output(["git", *args])


def audit() -> dict:
    expected_name = git("config", "--local", "user.name").decode().strip()
    expected_email = git("config", "--local", "user.email").decode().strip()
    if not expected_name or not expected_email:
        raise ValueError("Local personal Git identity must be configured")
    issues = []
    identities = (
        git("log", "--all", "--format=%H%x00%an%x00%ae%x00%cn%x00%ce").decode().splitlines()
    )
    for identity in identities:
        commit, *actual = identity.split("\0")
        if actual != [expected_name, expected_email, expected_name, expected_email]:
            issues.append({"object": commit, "rule": "unexpected_author_or_committer"})
    if re.search(rb"(?im)^co-authored-by:", git("log", "--all", "--format=%B")):
        issues.append({"rule": "coauthorship_trailer"})
    objects = git("rev-list", "--objects", "--all").decode().splitlines()
    blobs = 0
    for entry in objects:
        oid, _, path = entry.partition(" ")
        if git("cat-file", "-t", oid).strip() != b"blob":
            continue
        blobs += 1
        for rule in content_findings(path, git("cat-file", "blob", oid)):
            issues.append({"object": oid, "path": path, "rule": rule})
    # Include staged/new tracked files as well as reachable historical versions.
    for raw_path in git("ls-files", "-z").split(b"\0"):
        if raw_path:
            path = raw_path.decode()
            if Path(path).is_file():
                for rule in content_findings(path, Path(path).read_bytes()):
                    issues.append({"path": path, "rule": rule})
    return {
        "commits_checked": len(identities),
        "historical_blobs_checked": blobs,
        "issues": issues,
        "status": "blocked" if issues else "passed",
    }


if __name__ == "__main__":
    result = audit()
    print(json.dumps(result, indent=2))
    raise SystemExit(1 if result["issues"] else 0)
