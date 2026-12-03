#!/usr/bin/env python3
"""The 100-point opportunity score and the pay view.

Usage: python3 scripts/opportunity.py <app>

Reads db/<app>/ (jobs, companies, salary_benchmarks, company_sizes, meta/verify) and feeds/<app>/agent.json,
and writes db/<app>/meta/opportunity.json:
  {map: {job_id: {score, band, eligible, blockers, parts{7}, reasons{7}, pay{...}}}, weights, target_pay_inr}

Every part is a 0-100 sub-score; the total is their weighted average, so the weights are the points each part
can contribute. Nothing here calls a model or the network: it is all rules over data the feed already holds.

The pay view never invents a number. It carries one of three labels:
  stated       the posting itself gives a figure
  estimated    employee-reported figures for design roles at this same company
  speculative  no figures; a judgement from company type, size and stage only
"""
import datetime as dt
import glob
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = dt.datetime.now(dt.timezone.utc)
STRONG_CATS = {"AI", "SaaS", "Fintech", "Developer tools", "Creative software", "Consumer tech"}
MATURE = {"Late-stage private", "Public", "Growth-stage private"}
MOTION_RX = re.compile(r"(?i)motion|animat|video")
DESIGN_RX = re.compile(r"(?i)design|creative|visual|brand|\bux\b|\bui\b|art director")


def load_dir(d):
    out = {}
    for f in glob.glob(os.path.join(d, "*.json")):
        try:
            out[os.path.basename(f)[:-5]] = json.load(open(f, encoding="utf-8"))
        except Exception:
            pass
    return out


def ts(s):
    try:
        return dt.datetime.fromisoformat((s or "").replace("Z", "+00:00"))
    except Exception:
        return None


def lpa(n):
    return f"₹{n / 100000:.1f}".rstrip("0").rstrip(".") + " LPA"


def pay_view(job, company, benches, size, target):
    """Return the pay view for one role. See the module docstring for the three labels."""
    s = job.get("salary") or {}
    src = []
    if s.get("state") == "verified" and s.get("inr_max"):
        lo, hi = s.get("inr_min") or s["inr_max"], s["inr_max"]
        src.append(dict(name=s.get("source_name") or "The posting", url=s.get("source_url"), date=(s.get("verified_at") or "")[:10], note=s.get("note")))
        ai = s.get("applies_india", True)
        if ai is True:
            like = "likely" if hi >= target else "possible" if hi >= 0.8 * target else "unlikely"
            return dict(label="stated", low=lo, high=hi, likelihood=like, confidence="high", sources=src,
                        reason=f"The posting lists {lpa(lo)}–{lpa(hi)}." if lo != hi else f"The posting lists {lpa(hi)}.")
        if ai == "unconfirmed":
            like = "likely" if lo >= 1.5 * target else "possible" if hi >= target else "unlikely"
            return dict(label="stated", low=lo, high=hi, likelihood=like, confidence="medium", sources=src,
                        reason=f"The posting lists {lpa(lo)}–{lpa(hi)} for a worldwide-remote role. Confirm that it applies to hires in India.")
        like = "possible" if hi >= 2 * target else "unknown"
        return dict(label="speculative", low=None, high=None, likelihood=like, confidence="low", sources=src,
                    reason=f"The posting lists pay for another country only (about {lpa(lo)}–{lpa(hi)} converted). India-based pay is usually lower and is not stated.")

    mine = [b for b in benches if b.get("company_slug") == job.get("company_slug") and b.get("currency") == "INR" and (b.get("low") or b.get("avg") or b.get("high"))]
    motion = [b for b in mine if MOTION_RX.search(b.get("role") or b.get("label") or "")]
    design = motion or [b for b in mine if DESIGN_RX.search(b.get("role") or b.get("label") or "")]
    if design:
        vals = [v for b in design for v in (b.get("low"), b.get("avg"), b.get("high")) if v]
        lo, hi = min(vals), max(vals)
        for b in design[:4]:
            src.append(dict(name=b.get("source_name"), url=b.get("source_url"), date=b.get("retrieved_at"), note=b.get("label") or b.get("role")))
        senior = job.get("seniority") in ("senior", "lead", "staff", "principal", "head")
        if lo >= target: like = "likely"
        elif hi >= target: like = "possible"
        elif hi >= 0.7 * target and senior and company.get("tier") == 1: like = "possible"
        else: like = "unlikely"
        roles = ", ".join(sorted({(b.get("role") or "design roles") for b in design})[:3])
        return dict(label="estimated", low=lo, high=hi, likelihood=like, confidence="medium" if motion and len(design) >= 2 else "low", sources=src,
                    reason=f"Employee-reported pay at {job.get('company')} for {roles}: {lpa(lo)}–{lpa(hi)}. These figures cover all levels, not this role.")

    # no figures at all: judge from the kind of company only, and say so
    why, like = [], "unknown"
    cat, tier, mat = company.get("category"), company.get("tier"), company.get("maturity")
    big = (size or {}).get("max") or (size or {}).get("employees") or 0
    intl = (company.get("india_hiring") or {}).get("india_based") is False and (job.get("india") or {}).get("status") in ("confirmed", "likely")
    if cat == "Agency / studio":
        like = "unlikely"; why.append("agencies and studios in India rarely pay at this level")
    elif (tier == 1 and cat in STRONG_CATS and not company.get("inferred")) or mat in MATURE:
        like = "possible"; why.append(f"{(mat or cat or 'product').lower()} company in a well-paying category" if mat else f"{cat} product company")
    elif intl and job.get("work_mode") == "remote":
        like = "possible"; why.append("international employer hiring remotely in India")
    elif tier == 3 and 0 < big <= 200:
        like = "unlikely"; why.append(f"small employer ({(size or {}).get('range') or big} people)")
    if big >= 1000: why.append(f"{(size or {}).get('range') or big} employees")
    if size and size.get("source_url"):
        src.append(dict(name=size.get("source_name"), url=size.get("source_url"), date=(size.get("checked_at") or "")[:10], note="company size"))
    return dict(label="speculative", low=None, high=None, likelihood=like, confidence="low", sources=src,
                reason=("No pay figure found for this company. Judged from company type only: " + "; ".join(why) + ".") if why else
                       "No pay figure found for this company, and not enough is known about it to judge.")


PAY_SCORE = {("stated", "likely"): 100, ("stated", "possible"): 72, ("stated", "unlikely"): 12,
             ("estimated", "likely"): 85, ("estimated", "possible"): 62, ("estimated", "unlikely"): 22,
             ("speculative", "possible"): 52, ("speculative", "unknown"): 40, ("speculative", "unlikely"): 25}


def main():
    app = sys.argv[1]
    db = os.path.join(ROOT, "db", app)
    cfg_p = os.path.join(ROOT, "feeds", app, "agent.json")
    if not os.path.exists(cfg_p):
        print(f"[opportunity] {app}: no agent.json, skipped"); return
    cfg = json.load(open(cfg_p, encoding="utf-8"))
    W, target, bands = cfg["weights"], cfg["target_pay_inr"], cfg["bands"]
    jobs, companies = load_dir(os.path.join(db, "jobs")), load_dir(os.path.join(db, "companies"))
    benches = list(load_dir(os.path.join(db, "salary_benchmarks")).values())
    sizes = {v.get("slug"): v for v in load_dir(os.path.join(db, "company_sizes")).values()}
    vp = os.path.join(db, "meta", "verify.json")
    verify = (json.load(open(vp, encoding="utf-8")).get("map") or {}) if os.path.exists(vp) else {}
    out = {}
    for jid, j in jobs.items():
        status = (verify.get(jid) or {}).get("s") or j.get("status")
        if status in ("closed", "excluded"):
            continue
        co = companies.get(j.get("company_slug") or "", {})
        sc = j.get("scores") or {}
        pay = pay_view(j, co, benches, sizes.get(j.get("company_slug")), target)
        sen = j.get("seniority")
        posted, seen = ts(j.get("posted_at")), ts(j.get("first_seen"))
        ref = posted or seen
        age = (NOW - ref).total_seconds() / 86400 if ref else 99
        fresh = 100 if age <= 1 else 90 if age <= 3 else 75 if age <= 7 else 55 if age <= 14 else 35 if age <= 30 else 15
        if not posted: fresh = min(fresh, 80)
        access = 100 if j.get("has_hiring_manager") else 85 if j.get("has_named_contact") else 70 if j.get("has_public_email") else 60 if j.get("contacts_count") else 25
        growth = round(0.5 * sc.get("ai", 45) + 0.3 * (100 if sen in ("lead", "staff", "principal", "head") else 80 if sen == "senior" else 50)
                       + 0.2 * (100 if j.get("kind") in ("product-motion", "creative-tech") else 70 if j.get("kind") in ("motion", "brand-motion") else 45))
        parts = dict(skills=round(0.7 * sc.get("skill", 50) + 0.3 * sc.get("seniority", 60)), pay=PAY_SCORE.get((pay["label"], pay["likelihood"]), 40),
                     loc=sc.get("location", 40), co=min(sc.get("company", 40), 60) if co.get("inferred") else sc.get("company", 40), growth=growth, fresh=fresh, access=access)
        score = round(sum(parts[k] * W[k] for k in W) / sum(W.values()))
        india = j.get("india") or {}
        blockers = []
        if status == "stale": blockers.append("Not confirmed as still open")
        if sen == "junior": blockers.append("Junior role")
        if india.get("status") not in ("confirmed", "likely"): blockers.append("Employer has not shown it hires from India")
        if age > 30: blockers.append("Posted more than 30 days ago")
        if pay["label"] == "stated" and pay["likelihood"] == "unlikely": blockers.append("Stated pay is below your target")
        when = "today" if age <= 1 else f"{round(age)} days ago"
        reasons = dict(
            skills=f"{(j.get('kind') or 'role').replace('-', ' ')}, {sen or 'level not stated'}" + (f"; tools you use: {', '.join((j.get('tools') or [])[:3])}" if j.get("tools") else ""),
            pay=pay["reason"],
            loc=(india.get("reason") or "")[:160] or "Location fit not stated",
            co=("Company type guessed from the job description; " if co.get("inferred") else "") + f"{co.get('category') or 'Company type unknown'}" + (f", {co.get('maturity').lower()}" if co.get("maturity") else "") + (f", tier {co.get('tier')}" if co.get("tier") else ""),
            growth="Lead-level scope" if sen in ("lead", "staff", "principal", "head") else "Senior scope" if sen == "senior" else "Scope not senior",
            fresh=(f"Posted {when}" if posted else f"First seen {when}; posting date not given"),
            access="Hiring manager identified" if j.get("has_hiring_manager") else "Named contact available" if j.get("has_named_contact") else "Public careers email" if j.get("has_public_email") else "Company contact on file" if j.get("contacts_count") else "No contact found yet")
        band = "exceptional" if score >= bands["exceptional"] else "recommended" if score >= bands["recommended"] else "review" if score >= bands["review"] else "low"
        out[jid] = dict(score=score, band=band, eligible=not blockers, blockers=blockers, parts=parts, reasons=reasons, pay=pay)
    os.makedirs(os.path.join(db, "meta"), exist_ok=True)
    doc = dict(map=out, weights=W, target_pay_inr=target, bands=bands, updated_at=NOW.isoformat(timespec="seconds"))
    json.dump(doc, open(os.path.join(db, "meta", "opportunity.json"), "w", encoding="utf-8"), ensure_ascii=False, sort_keys=True)
    el = [v for v in out.values() if v["eligible"]]
    print(f"[opportunity] {app}: scored {len(out)}, eligible {len(el)}, 90+ {sum(v['score'] >= 90 for v in el)}, 80+ {sum(v['score'] >= 80 for v in el)}, 65+ {sum(v['score'] >= 65 for v in el)}")


if __name__ == "__main__":
    main()
