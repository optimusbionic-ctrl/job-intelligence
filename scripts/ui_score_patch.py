#!/usr/bin/env python3
"""Motion app page: the 100-point score (seven parts), the pay view, and #job=<id> links. Idempotent."""
import sys

R = [
("""const WEIGHT_DEFS = [
  { k: 'skill', label: 'Product motion & core skills', def: 30 },
  { k: 'company', label: 'Company type & quality', def: 20 },
  { k: 'seniority', label: 'Seniority & experience', def: 15 },
  { k: 'ai', label: 'AI / interaction / creative tech', def: 10 },
  { k: 'comp', label: 'Compensation potential', def: 15 },
  { k: 'location', label: 'Location & work arrangement', def: 10 },
];""",
"""const WEIGHT_DEFS = [
  { k: 'skills', label: 'Skills and experience match', def: 25 },
  { k: 'pay', label: 'Pay potential', def: 25 },
  { k: 'loc', label: 'Remote and location fit', def: 15 },
  { k: 'co', label: 'Company quality', def: 10 },
  { k: 'growth', label: 'Career growth', def: 10 },
  { k: 'fresh', label: 'Freshness', def: 10 },
  { k: 'access', label: 'Access to a decision-maker', def: 5 },
];
const SCORE_BANDS = [[90, 'Exceptional opportunity'], [80, 'Highly recommended'], [65, 'Worth reviewing'], [0, 'Low priority']];
const scoreBand = n => SCORE_BANDS.find(b => n >= b[0])[1];
const oppOf = j => S.meta?.opportunity?.map?.[j.id] || null;
const PAY_LIKE = { likely: ['Likely to meet your target', 'good'], possible: ['Could meet your target', 'info'], unlikely: ['Unlikely to meet your target', 'warn'], unknown: ['Not enough data to judge', 'plain'] };
const PAY_LABEL = { stated: 'Stated in the posting', estimated: 'Estimated from employee-reported pay', speculative: 'Speculative: company type only' };"""),

("function subScores(j) { const sc = { ...(j.scores || {}), skill: skillScore(j) }; sc.comp = compFromPay(j, sc.comp ?? 60); return sc; }",
"""function subScores(j) {
  const sc = { ...(j.scores || {}), skill: skillScore(j) }; sc.comp = compFromPay(j, sc.comp ?? 60);
  const o = oppOf(j);
  if (o) return { ...sc, ...o.parts };
  // no engine score for this role yet: derive the seven parts from what the role carries
  const age = (NOW() - (ts(j.posted_at) || ts(j.first_seen) || 0)) / DAY;
  return { ...sc, skills: Math.round(.7 * sc.skill + .3 * (sc.seniority ?? 60)), pay: sc.comp, loc: sc.location ?? 40, co: sc.company ?? 40, growth: sc.ai ?? 45,
    fresh: age <= 1 ? 100 : age <= 3 ? 90 : age <= 7 ? 75 : age <= 14 ? 55 : age <= 30 ? 35 : 15,
    access: j.has_hiring_manager ? 100 : j.has_named_contact ? 85 : j.has_public_email ? 70 : j.contacts_count ? 60 : 25 };
}"""),

("""<div><b style="font-size:15px">Fit ${fitOf(j)} of 100</b><p class="muted">Weighted from six criteria. Change the weights in Profile & matching.</p></div></div>
  <div class="sec"><h3>Score breakdown</h3><div class="scores">${WEIGHT_DEFS.map(d => `<div class="srow"><span class="lbl">${d.label}</span><span class="track"><i style="width:${sc[d.k] ?? 0}%"></i></span><span class="v">${sc[d.k] ?? '—'}</span><span class="w">×${Math.round((+w[d.k] || 0) / tot * 100)}%</span></div>`).join('')}</div></div>""",
"""<div><b style="font-size:15px">${fitOf(j)} of 100 · ${scoreBand(fitOf(j))}</b><p class="muted">Seven parts, weighted. The points each part can add are shown on the right. Change the weights in Profile & matching.</p></div></div>
  ${oppOf(j)?.blockers?.length ? `<div class="callout warn"><b>Not sent as an alert</b><span>${oppOf(j).blockers.map(esc).join(' · ')}</span></div>` : ''}
  <div class="sec"><h3>Score breakdown</h3><div class="scores">${WEIGHT_DEFS.map(d => `<div class="srow"><span class="lbl">${d.label}${oppOf(j)?.reasons?.[d.k] ? `<small class="why-s">${esc(oppOf(j).reasons[d.k])}</small>` : ''}</span><span class="track"><i style="width:${sc[d.k] ?? 0}%"></i></span><span class="v">${sc[d.k] ?? '—'}</span><span class="w">${Math.round((sc[d.k] ?? 0) * (+w[d.k] || 0) / tot)}/${Math.round((+w[d.k] || 0) / tot * 100)}</span></div>`).join('')}</div></div>"""),

("""  const cb = companyBench(j.company_slug); const mb = marketBench();
  const fnd = S.ws.finds.get(`salary-${j.company_slug}`); const busy = S.findBusy === `salary-${j.company_slug}`;
  return `${top}""",
"""  const cb = companyBench(j.company_slug); const mb = marketBench();
  const fnd = S.ws.finds.get(`salary-${j.company_slug}`); const busy = S.findBusy === `salary-${j.company_slug}`;
  const pv = oppOf(j)?.pay; const tgt = S.meta?.opportunity?.target_pay_inr;
  const view = pv ? `<div class="paycard payview"><div class="pc-h"><span class="pill ${PAY_LIKE[pv.likelihood][1]}">${PAY_LIKE[pv.likelihood][0]}</span><span class="pill plain">${PAY_LABEL[pv.label]}</span><span class="pill outline">${esc(pv.confidence)} confidence</span></div>
    <div class="pc-s"><b>Can ${esc(j.company)} meet ${tgt ? lpa(tgt) : 'your target'}?</b></div>
    ${pv.low && pv.high ? `<div class="pc-v num">${lpa(pv.low)} – ${lpa(pv.high)}</div>` : ''}
    <div class="pc-s">${esc(pv.reason)}</div>
    ${(pv.sources || []).filter(x => safeUrl(x.url)).length ? `<div class="pc-s muted">Sources: ${pv.sources.filter(x => safeUrl(x.url)).map(x => `<a href="${esc(x.url)}" target="_blank" rel="noopener">${esc(x.name || 'source')}</a>${x.date ? ` (${esc(x.date)})` : ''}`).join(' · ')}</div>` : ''}
    ${pv.label === 'speculative' ? '<div class="pc-s muted">No figure is shown because none was found. Ask for the range early.</div>' : ''}</div>` : '';
  return `${view}${top}"""),

("function route() { const h = (location.hash || '').slice(1); S.view = VIEWS.some(v => v[0] === h) ? h : 'overview'; }",
"function route() { const h = (location.hash || '').slice(1); const jm = h.match(/^job=([\\w-]+)/); if (jm) { S.pendingJob = jm[1]; S.view = 'explorer'; return; } S.view = VIEWS.some(v => v[0] === h) ? h : 'overview'; }"),

("    overlay(); S.loaded.jobs = true; buildIndex(); scheduleRender();",
 "    overlay(); S.loaded.jobs = true; buildIndex(); scheduleRender();\n    if (S.pendingJob) { const pj = S.pendingJob; S.pendingJob = null; if (S.jobs.has(pj)) setTimeout(() => openDrawer(pj), 60); else toast('That role is no longer listed.'); }"),

("  const high = open.filter(j => fit.get(j.id) >= 75);", "  const high = open.filter(j => fit.get(j.id) >= 65);"),
("if (fitOf(j) >= 75) w.hi++;", "if (fitOf(j) >= 65) w.hi++;"),
("${kpi('High fit', high.length, 'Fit score 75 or higher', ['go-filter', 'fit75'])}", "${kpi('Worth a look', high.length, 'Score 65 or higher of 100', ['go-filter', 'fit75'])}"),
("if (v === 'fit75') f.minFit = 75;", "if (v === 'fit75') f.minFit = 65;"),
(".srow .lbl{color:var(--fg-2)}", ".srow .lbl{color:var(--fg-2)}.srow .lbl .why-s{display:block;font-size:11.5px;color:var(--mute);line-height:1.35;margin-top:2px}.srow{align-items:start}.srow .track{margin-top:7px}.paycard.payview{margin-bottom:14px}"),
]


def apply(s):
    if "const oppOf = j =>" in s:
        return s
    for a, b in R:
        assert s.count(a) == 1, a[:70]
        s = s.replace(a, b, 1)
    return s


if __name__ == "__main__":
    for p in sys.argv[1:]:
        s = open(p, encoding="utf-8").read(); t = apply(s); open(p, "w", encoding="utf-8").write(t); print(p, "patched" if t != s else "already patched")
