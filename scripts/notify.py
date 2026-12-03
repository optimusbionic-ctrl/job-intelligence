#!/usr/bin/env python3
"""Phone alerts for strong new roles, with a daily cap, quiet hours and a daily digest.

Usage: python3 scripts/notify.py <app> [--dry-run]

Channels are switched on by repository secrets; the first one that accepts the message is used:
  WhatsApp (official Cloud API)   WHATSAPP_TOKEN, WHATSAPP_PHONE_ID, WHATSAPP_TO   [optional WHATSAPP_TEMPLATE]
  Telegram                        TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
  ntfy push                       NTFY_TOPIC

WhatsApp only delivers free-form messages for 24 hours after you last messaged the business number. Outside
that window this falls back to the template named in WHATSAPP_TEMPLATE if set (Meta charges for it), and
otherwise to the next channel. With no channel configured it prints what it would have sent and records nothing.
"""
import datetime as dt
import glob
import json
import os
import sys
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = dt.datetime.now(dt.timezone.utc)
SITE = {"mi": "https://optimusbionic-ctrl.github.io/job-intelligence/mi/", "qa": "https://optimusbionic-ctrl.github.io/job-intelligence/qa/"}
BAND = {"exceptional": "Exceptional", "recommended": "Highly recommended", "review": "Worth reviewing", "low": "Low priority"}
LIKE = {"likely": "likely to meet your target", "possible": "could meet your target", "unlikely": "unlikely to meet your target", "unknown": "not enough data"}


def post(url, data=None, headers=None, as_json=True, timeout=20):
    body = json.dumps(data).encode() if as_json and data is not None else data
    h = {"User-Agent": "job-intelligence-notify/1.0"}
    if as_json and data is not None: h["Content-Type"] = "application/json"
    h.update(headers or {})
    req = urllib.request.Request(url, data=body, headers=h, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")
    except Exception as e:
        return 0, repr(e)


def send_whatsapp(text, title, url):
    tok, pid, to = os.environ.get("WHATSAPP_TOKEN"), os.environ.get("WHATSAPP_PHONE_ID"), os.environ.get("WHATSAPP_TO")
    if not (tok and pid and to): return None
    api = f"https://graph.facebook.com/{os.environ.get('WHATSAPP_API_VERSION', 'v23.0')}/{pid}/messages"
    s, b = post(api, dict(messaging_product="whatsapp", to=to, type="text", text=dict(body=text[:4000], preview_url=False)), {"Authorization": f"Bearer {tok}"})
    if s == 200: return True
    tpl = os.environ.get("WHATSAPP_TEMPLATE")
    if tpl:  # outside the 24-hour window only an approved template is accepted
        s2, b2 = post(api, dict(messaging_product="whatsapp", to=to, type="template", template=dict(name=tpl, language=dict(code=os.environ.get("WHATSAPP_TEMPLATE_LANG", "en")),
                      components=[dict(type="body", parameters=[dict(type="text", text=title[:120]), dict(type="text", text=url)])])), {"Authorization": f"Bearer {tok}"})
        if s2 == 200: return True
        b = b2
    print("[notify] WhatsApp did not accept the message:", b[:240])
    return False


def send_telegram(text, title, url):
    tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not (tok and chat): return None
    s, b = post(f"https://api.telegram.org/bot{tok}/sendMessage", dict(chat_id=chat, text=text[:4000], disable_web_page_preview=True))
    if s != 200: print("[notify] Telegram did not accept the message:", b[:240])
    return s == 200


def send_ntfy(text, title, url):
    topic = os.environ.get("NTFY_TOPIC")
    if not topic: return None
    s, b = post(f"{os.environ.get('NTFY_SERVER', 'https://ntfy.sh').rstrip('/')}/{urllib.parse.quote(topic)}", text.encode("utf-8"),
                {"Title": title.encode("ascii", "ignore").decode()[:120] or "New role", "Click": url, "Tags": "briefcase"}, as_json=False)
    if s != 200: print("[notify] ntfy did not accept the message:", b[:240])
    return s == 200


def send(text, title, url):
    """Return the channel name that accepted the message, '' if every configured one refused, None if none is configured."""
    tried = False
    for name, fn in (("whatsapp", send_whatsapp), ("telegram", send_telegram), ("ntfy", send_ntfy)):
        r = fn(text, title, url)
        if r is None: continue
        tried = True
        if r: return name
    return "" if tried else None


def ago(iso):
    try:
        m = (NOW - dt.datetime.fromisoformat(iso.replace("Z", "+00:00"))).total_seconds() / 60
    except Exception:
        return None
    return f"{round(m)} min ago" if m < 90 else f"{round(m / 60)} h ago" if m < 36 * 60 else f"{round(m / 1440)} days ago"


def lpa(n):
    return f"₹{n / 100000:.1f}".rstrip("0").rstrip(".") + " LPA"


def role_message(j, o, site):
    pay = o["pay"]
    rng = f"{lpa(pay['low'])}–{lpa(pay['high'])}, " if pay.get("low") and pay.get("high") else ""
    lines = [f"{j['title']} — {j['company']}",
             f"Score {o['score']}/100 · {BAND[o['band']]}",
             f"Pay: {rng}{LIKE[pay['likelihood']]} ({pay['label']}, {pay['confidence']} confidence)",
             f"Where: {(j.get('location') or 'Not stated')[:70]}" + (f" · {j['work_mode']}" if j.get("work_mode") else ""),
             (f"Posted {ago(j['posted_at'])}" if j.get("posted_at") and ago(j["posted_at"]) else f"First seen {ago(j.get('first_seen') or '') or 'just now'}") + f" · via {j.get('source_primary') or 'job board'}",
             f"Contact: {o['reasons']['access']}",
             f"Why: {o['reasons']['skills']}",
             "", f"Job: {j.get('apply_url') or j.get('url')}", f"Details: {site}#job={j['id']}"]
    return "\n".join(lines)


def main():
    app = sys.argv[1]; dry = "--dry-run" in sys.argv
    db = os.path.join(ROOT, "db", app)
    cfg_p, opp_p = os.path.join(ROOT, "feeds", app, "agent.json"), os.path.join(db, "meta", "opportunity.json")
    if not (os.path.exists(cfg_p) and os.path.exists(opp_p)):
        print(f"[notify] {app}: no agent settings or scores, skipped"); return
    A = json.load(open(cfg_p, encoding="utf-8"))["alerts"]
    opp = json.load(open(opp_p, encoding="utf-8"))["map"]
    jobs = {}
    for f in glob.glob(os.path.join(db, "jobs", "*.json")):
        j = json.load(open(f, encoding="utf-8")); jobs[j["id"]] = j
    st_p = os.path.join(ROOT, "research", f"notify_state_{app}.json")
    st = json.load(open(st_p)) if os.path.exists(st_p) else {"sent": {}, "days": {}, "last_digest": None, "started_at": NOW.isoformat(timespec="seconds")}
    tz = ZoneInfo(A.get("timezone", "Asia/Kolkata")); local = NOW.astimezone(tz)
    today = local.date().isoformat(); hm = local.strftime("%H:%M")
    q0, q1 = A.get("quiet_hours", ["23:00", "07:30"])
    quiet = (q0 <= hm or hm < q1) if q0 > q1 else (q0 <= hm < q1)
    site = SITE.get(app, "")
    fresh_cut = NOW - dt.timedelta(hours=A.get("fresh_hours", 72))

    def is_fresh(j):
        try:
            return dt.datetime.fromisoformat((j.get("first_seen") or "").replace("Z", "+00:00")) >= fresh_cut
        except Exception:
            return False

    cand = [(o, jobs[i]) for i, o in opp.items() if i in jobs and o["eligible"] and i not in st["sent"] and is_fresh(jobs[i])]
    instant = sorted([c for c in cand if c[0]["score"] >= A["min_score"]], key=lambda c: -c[0]["score"])
    sent_today = st["days"].get(today, 0); log = []
    if quiet and instant:
        print(f"[notify] quiet hours ({q0}–{q1}): holding {len(instant)} alert(s) until they end")
    elif instant:
        for o, j in instant:
            if sent_today >= A["max_per_day"]:
                print(f"[notify] daily limit of {A['max_per_day']} reached; the rest go into the digest"); break
            msg = role_message(j, o, site)
            if dry: print("--- would send ---\n" + msg); continue
            ch = send(msg, f"{j['title']} — {j['company']} ({o['score']})", j.get("apply_url") or j.get("url") or site)
            if ch is None: print("[notify] no channel configured. Would have sent:\n" + msg); break
            if ch:
                st["sent"][j["id"]] = dict(at=NOW.isoformat(timespec="seconds"), channel=ch, score=o["score"]); sent_today += 1; log.append(j["id"])
    # daily digest: the best of what was found in the last day that did not get its own alert
    if not quiet and hm >= A.get("digest_at", "09:00") and st.get("last_digest") != today:
        day_cut = NOW - dt.timedelta(hours=24)
        rest = sorted([(o, j) for o, j in cand if j["id"] not in st["sent"] and o["score"] >= json.load(open(cfg_p))["bands"]["review"]
                       and dt.datetime.fromisoformat(j["first_seen"].replace("Z", "+00:00")) >= day_cut], key=lambda c: -c[0]["score"])[:5]
        total_new = sum(1 for j in jobs.values() if is_fresh(j) and dt.datetime.fromisoformat(j["first_seen"].replace("Z", "+00:00")) >= day_cut)
        if rest or total_new:
            lines = [f"Daily digest · {local.strftime('%a %d %b')}", f"{total_new} new role(s) found in the last 24 hours; {len(rest)} worth a look." if rest else
                     f"{total_new} new role(s) found in the last 24 hours. None reached {json.load(open(cfg_p))['bands']['review']}/100."]
            for o, j in rest:
                lines += ["", f"{o['score']}/100 · {j['title']} — {j['company']}", f"Pay: {LIKE[o['pay']['likelihood']]} ({o['pay']['label']})", f"{site}#job={j['id']}"]
            msg = "\n".join(lines)
            if dry: print("--- would send digest ---\n" + msg)
            else:
                ch = send(msg, "Job digest", site)
                if ch is None: print("[notify] no channel configured. Digest would have been:\n" + msg)
                elif ch:
                    st["last_digest"] = today
                    for o, j in rest: st["sent"][j["id"]] = dict(at=NOW.isoformat(timespec="seconds"), channel=ch, score=o["score"], digest=True)
    if dry: return
    st["days"] = {d: n for d, n in {**st["days"], today: sent_today}.items() if d >= (local.date() - dt.timedelta(days=14)).isoformat()}
    cut = (NOW - dt.timedelta(days=60)).isoformat()
    st["sent"] = {k: v for k, v in st["sent"].items() if v.get("at", "") >= cut}
    os.makedirs(os.path.dirname(st_p), exist_ok=True)
    json.dump(st, open(st_p, "w", encoding="utf-8"), ensure_ascii=False, indent=0, sort_keys=True)
    print(f"[notify] {app}: {len(instant)} role(s) at {A['min_score']}+, sent {len(log)} now, {sent_today} today")


if __name__ == "__main__":
    main()
