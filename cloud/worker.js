/**
 * Job Intelligence hub: a free Cloudflare Worker.
 *
 * 1. scheduled(): starts the GitHub "fast lane" workflow on time (GitHub's own schedule is often hours late).
 * 2. email():     reads job-alert emails (LinkedIn, Naukri, Indeed, Wellfound) forwarded to an Email Routing
 *                 address and saves the roles in the repo's inbox, then starts a refresh.
 * 3. fetch():     a small status page, so you can see it is alive.
 *
 * Settings (Worker → Settings → Variables and Secrets):
 *   GITHUB_TOKEN  secret   fine-grained token for this repo: Actions read/write, Contents read/write
 *   GITHUB_REPO   text     optimusbionic-ctrl/job-intelligence
 *   APP           text     mi
 * Trigger (Worker → Settings → Triggers → Cron): every 5 minutes, or every 2 minutes
 */
const GH = "https://api.github.com";

async function gh(env, path, method = "GET", body) {
  const r = await fetch(`${GH}/repos/${env.GITHUB_REPO}${path}`, {
    method,
    headers: { Authorization: `Bearer ${env.GITHUB_TOKEN}`, Accept: "application/vnd.github+json", "User-Agent": "job-intelligence-hub", "X-GitHub-Api-Version": "2022-11-28" },
    body: body ? JSON.stringify(body) : undefined,
  });
  return r;
}

const dispatch = (env, workflow, inputs) => gh(env, `/actions/workflows/${workflow}/dispatches`, "POST", inputs ? { ref: "main", inputs } : { ref: "main" });

/* ---------- reading an alert email without any library ---------- */
function decodeQP(s) {
  const bytes = [];
  s = s.replace(/=\r?\n/g, "");
  for (let i = 0; i < s.length; i++) {
    if (s[i] === "=" && /^[0-9A-Fa-f]{2}$/.test(s.substr(i + 1, 2))) { bytes.push(parseInt(s.substr(i + 1, 2), 16)); i += 2; }
    else bytes.push(s.charCodeAt(i) & 0xff);
  }
  return new TextDecoder("utf-8").decode(new Uint8Array(bytes));
}
function decodeB64(s) {
  const bin = atob(s.replace(/\s+/g, ""));
  return new TextDecoder("utf-8").decode(Uint8Array.from(bin, c => c.charCodeAt(0)));
}
function textPart(raw) {
  // returns the best plain-text view of a MIME message: text/plain if present, otherwise text/html with tags removed
  const parts = [];
  (function walk(chunk) {
    const cut = chunk.search(/\r?\n\r?\n/);
    if (cut < 0) return;
    const head = chunk.slice(0, cut).replace(/\r?\n[ \t]+/g, " "), body = chunk.slice(cut).replace(/^\r?\n\r?\n/, "");
    const ct = (head.match(/^content-type:\s*([^;\r\n]+)/im) || [])[1] || "text/plain";
    const boundary = (head.match(/boundary="?([^";\r\n]+)"?/i) || [])[1];
    if (/^multipart\//i.test(ct) && boundary) { body.split("--" + boundary).slice(1).forEach(p => { if (!p.startsWith("--")) walk(p.replace(/^\r?\n/, "")); }); return; }
    const enc = ((head.match(/^content-transfer-encoding:\s*(\S+)/im) || [])[1] || "").toLowerCase();
    let text = body;
    try { if (enc === "quoted-printable") text = decodeQP(body); else if (enc === "base64") text = decodeB64(body); } catch (e) {}
    parts.push({ type: ct.trim().toLowerCase(), text });
  })(raw);
  const plain = parts.find(p => p.type === "text/plain");
  if (plain) return plain.text;
  const html = parts.find(p => p.type === "text/html");
  return html ? html.text.replace(/<a [^>]*href="([^"]+)"[^>]*>/gi, " $1 ").replace(/<(br|\/p|\/div|\/tr|\/h\d)[^>]*>/gi, "\n").replace(/<[^>]+>/g, "").replace(/&amp;/g, "&").replace(/&nbsp;/g, " ") : "";
}
const JOB_URLS = [
  { id: "linkedin", name: "LinkedIn job alert (email)", rx: /https?:\/\/(?:[a-z]+\.)?linkedin\.com\/(?:comm\/)?jobs\/view\/(\d+)/i, canon: m => `https://www.linkedin.com/jobs/view/${m[1]}` },
  { id: "naukri", name: "Naukri job alert (email)", rx: /https?:\/\/(?:www\.)?naukri\.com\/job-listings-[^\s?"<>]+/i, canon: m => m[0] },
  { id: "indeed", name: "Indeed job alert (email)", rx: /https?:\/\/(?:[a-z]+\.)?indeed\.com\/(?:rc\/clk|viewjob|pagead\/clk)\?[^\s"<>]*?jk=([0-9a-f]+)/i, canon: m => `https://in.indeed.com/viewjob?jk=${m[1]}` },
  { id: "wellfound", name: "Wellfound job alert (email)", rx: /https?:\/\/(?:www\.)?wellfound\.com\/jobs\/(\d+)[^\s"<>]*/i, canon: m => `https://wellfound.com/jobs/${m[1]}` },
];
const WANT = /motion|animat|creative technolog|design technolog|interaction design|visual design|brand design|video/i;

export function parseAlert(raw, now = new Date()) {
  const text = textPart(raw);
  const lines = text.split(/\r?\n/).map(l => l.trim());
  const out = [], seen = new Set();
  lines.forEach((line, i) => {
    for (const s of JOB_URLS) {
      const m = line.match(s.rx);
      if (!m) continue;
      const url = s.canon(m);
      if (seen.has(url)) return;
      // the three non-empty lines before the link are normally title, company, location
      const before = [];
      for (let k = i - 1; k >= 0 && before.length < 3; k--) { if (lines[k] && !/^https?:|^view job|^apply|^-+$/i.test(lines[k])) before.unshift(lines[k]); else if (before.length) break; }
      const inline = line.replace(m[0], "").replace(/view job:?|apply now:?/gi, "").trim();
      const [title, company, location] = before.length ? before : [inline];
      if (!title || title.length > 140 || !WANT.test(title)) return;
      seen.add(url);
      out.push({ title, company: company || "", location: location || "", url, source_id: s.id, source_name: s.name, source_kind: "search", found_at: now.toISOString(), remote: /remote/i.test(location || "") });
    }
  });
  return out.filter(l => l.company);
}

export default {
  async scheduled(event, env, ctx) {
    const r = await dispatch(env, "fastlane.yml");
    if (!r.ok) console.log("dispatch failed", r.status, await r.text());
  },

  async email(message, env, ctx) {
    const raw = await new Response(message.raw).text();
    const leads = parseAlert(raw);
    if (!leads.length) return;
    const stamp = new Date().toISOString().replace(/[-:]/g, "").slice(0, 13) + "Z";
    const path = `/contents/inbox/${env.APP || "mi"}/email-${stamp}-${Math.random().toString(36).slice(2, 6)}.json`;
    const content = btoa(unescape(encodeURIComponent(JSON.stringify(leads, null, 1))));
    const r = await gh(env, path, "PUT", { message: `Job alert email: ${leads.length} role(s)`, content, branch: "main" });
    if (!r.ok) { console.log("inbox save failed", r.status, await r.text()); return; }
    // saving to inbox/ is a push, which starts the full refresh by itself
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/run" && request.method === "POST" && request.headers.get("authorization") === `Bearer ${env.GITHUB_TOKEN}`) {
      const r = await dispatch(env, "fastlane.yml");
      return new Response(r.ok ? "started" : `failed ${r.status}`, { status: r.ok ? 200 : 502 });
    }
    return new Response("Job Intelligence hub is running.", { headers: { "content-type": "text/plain" } });
  },
};
