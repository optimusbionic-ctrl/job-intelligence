#!/usr/bin/env python3
"""Fast lane: check every watched employer board for new motion postings in under a minute.

Usage: python3 scripts/fastlane.py <app>

Reads the registry (feeds/<app>/companies.json) and the boards found by name lookup (boards_auto.json),
asks each board's public API for its current postings, and compares them with the postings seen before
(research/fastlane_seen_<app>.json). New ones are logged with how long after publication they were seen
(research/fastlane_log_<app>.json) and reported to the workflow, which then runs the full feed at once.

It writes files only when something new appears, so a quiet check leaves no commit behind.
"""
import concurrent.futures as cf
import datetime as dt
import importlib.util
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = dt.datetime.now(dt.timezone.utc)


def main():
    app = sys.argv[1]
    feed = os.path.join(ROOT, "feeds", app)
    spec = importlib.util.spec_from_file_location(f"{app}_pipeline", os.path.join(feed, "pipeline.py"))
    P = importlib.util.module_from_spec(spec); spec.loader.exec_module(P)
    cfg = json.load(open(os.path.join(feed, "agent.json"), encoding="utf-8")) if os.path.exists(os.path.join(feed, "agent.json")) else {}
    boards, used = [], set()
    for path in ("companies.json", "boards_auto.json"):
        p = os.path.join(feed, path)
        if not os.path.exists(p): continue
        for c in json.load(open(p, encoding="utf-8")):
            a = c.get("ats")
            if isinstance(a, dict) and a.get("type") in P.ATS_FN and (a["type"], a["slug"]) not in used:
                used.add((a["type"], a["slug"])); boards.append((a["type"], a["slug"], c["name"]))
    boards = boards[: (cfg.get("fast_lane") or {}).get("max_boards_per_run", 400)]

    def one(b):
        t0 = time.time()
        try:
            return b, [r for r in P.ATS_FN[b[0]](b[1], b[2])], None, time.time() - t0
        except Exception as e:
            return b, [], repr(e)[:120], time.time() - t0

    t0 = time.time(); found, failed = [], 0
    with cf.ThreadPoolExecutor(max_workers=16) as ex:
        for b, recs, err, _ in ex.map(one, boards):
            if err: failed += 1
            found += recs
    seen_p = os.path.join(ROOT, "research", f"fastlane_seen_{app}.json")
    log_p = os.path.join(ROOT, "research", f"fastlane_log_{app}.json")
    first = not os.path.exists(seen_p)
    seen = set(json.load(open(seen_p)) if not first else [])
    new = [r for r in found if r.get("source_job_id") and r["source_job_id"] not in seen]
    took = time.time() - t0
    print(f"[fastlane] {app}: {len(boards)} boards in {took:.0f}s, {failed} did not answer, {len(found)} motion postings, {len(new)} new" + (" (first run: baseline only)" if first else ""))
    if new:
        log = json.load(open(log_p)) if os.path.exists(log_p) else []
        for r in new:
            posted, lag = r.get("posted_at"), None
            try:
                if isinstance(posted, str): posted = dt.datetime.fromisoformat(posted.replace("Z", "+00:00"))
                if posted and posted.tzinfo is None: posted = posted.replace(tzinfo=dt.timezone.utc)
                lag = round((NOW - posted).total_seconds() / 60) if posted else None
                posted = posted.isoformat(timespec="seconds") if posted else None
            except Exception:
                posted = str(posted) if posted else None
            if not first:
                log.append(dict(id=r["source_job_id"], title=r.get("title"), company=r.get("company"), url=r.get("url"), posted_at=posted,
                                detected_at=NOW.isoformat(timespec="seconds"), minutes_after_posting=lag))
                print(f"[fastlane] new: {r.get('title')} at {r.get('company')}" + (f", posted {lag} min ago" if lag is not None else ""))
        os.makedirs(os.path.dirname(seen_p), exist_ok=True)
        json.dump(sorted(seen | {r["source_job_id"] for r in new}), open(seen_p, "w"), indent=0)
        if not first:
            json.dump(log[-300:], open(log_p, "w", encoding="utf-8"), ensure_ascii=False, indent=0)
    out = os.environ.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a") as f:
            f.write(f"new={0 if first else len(new)}\nchanged={'1' if new else '0'}\n")


if __name__ == "__main__":
    main()
