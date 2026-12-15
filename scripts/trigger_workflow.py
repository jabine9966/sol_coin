#!/usr/bin/env python3
"""Manual trigger script for the SOL Whale Watch GitHub Actions workflow.

Retained from the first manual Actions run: dispatches
.github/workflows/whale-monitor.yml via the GitHub API and polls the run
until it completes. The separate scheduled workflow
(.github/workflows/whale-monitor-schedule.yml) runs automatically every
30 minutes without this script.

Token sources (first match wins):
  1. env GITHUB_TOKEN / GH_TOKEN
  2. ~/.git-credentials (git credential-store format)

Usage:
  python3 scripts/trigger_workflow.py [--mode all|scan|monitor]
                                      [--force-interval auto|all|30m|2h|4h|8h]
                                      [--repo owner/name] [--no-wait]
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

WORKFLOW = "whale-monitor.yml"
API = "https://api.github.com"


def load_token():
    for var in ("GITHUB_TOKEN", "GH_TOKEN"):
        if os.environ.get(var):
            return os.environ[var]
    cred = Path.home() / ".git-credentials"
    if cred.exists():
        m = re.search(r"://[^:]+:([^@\s]+)@github\.com", cred.read_text())
        if m:
            return m.group(1)
    sys.exit("No GitHub token: set GITHUB_TOKEN or ~/.git-credentials")


def call(token, method, path, payload=None):
    # curl is used instead of urllib: it proved much more reliable than
    # urllib for api.github.com on this network (connection resets).
    cmd = ["curl", "-sS", "-m", "30", "-X", method, API + path, "-w", "\n%{http_code}",
           "-H", f"Authorization: Bearer {token}",
           "-H", "Accept: application/vnd.github+json",
           "-H", "X-GitHub-Api-Version: 2022-11-28",
           "-H", "User-Agent: sol-coin-trigger/1.0"]
    if payload is not None:
        cmd += ["-H", "Content-Type: application/json", "-d", json.dumps(payload)]
    last = None
    for attempt in range(4):
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode == 0 and "\n" in r.stdout:
            body, code = r.stdout.rsplit("\n", 1)
            code = int(code)
            if code >= 400:
                print(f"HTTP {code} {body[:500]}", file=sys.stderr)
                sys.exit(1)
            return json.loads(body) if body.strip() else {}
        last = (r.stdout[:200], r.stderr[:200])
        time.sleep(3 * (attempt + 1))
    sys.exit(f"request failed {method} {path}: {last}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", "jabine9966/sol_coin"))
    ap.add_argument("--workflow", default=WORKFLOW)
    ap.add_argument("--mode", choices=["all", "scan", "monitor"], default="all")
    ap.add_argument("--force-interval", choices=["auto", "all", "30m", "2h", "4h", "8h"], default="auto")
    ap.add_argument("--no-wait", action="store_true")
    ap.add_argument("--timeout-minutes", type=float, default=10)
    args = ap.parse_args()

    token = load_token()
    base = f"/repos/{args.repo}"
    before = call(token, "GET", f"{base}/actions/workflows/{args.workflow}/runs?per_page=1")
    before_id = (before.get("workflow_runs") or [{}])[0].get("id")

    call(token, "POST", f"{base}/actions/workflows/{args.workflow}/dispatches",
         {"ref": "main", "inputs": {"mode": args.mode, "force_interval": args.force_interval}})
    print(f"dispatched {args.workflow} on {args.repo} (mode={args.mode}, force_interval={args.force_interval})")
    if args.no_wait:
        return

    deadline = time.time() + args.timeout_minutes * 60
    while time.time() < deadline:
        time.sleep(15)
        runs = call(token, "GET", f"{base}/actions/workflows/{args.workflow}/runs?per_page=5")
        for run in runs.get("workflow_runs") or []:
            if run.get("id") == before_id:
                continue
            print(f"run {run['id']}: status={run.get('status')} conclusion={run.get('conclusion')}")
            if run.get("status") == "completed":
                print("run url:", run.get("html_url"))
                sys.exit(0 if run.get("conclusion") == "success" else 2)
            break
    sys.exit("timeout waiting for workflow run")


if __name__ == "__main__":
    main()
