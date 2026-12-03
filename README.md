# Job Intelligence: free feeds that run by themselves

Free, Claude-independent copies of **QA Intelligence** (Siddhant) and **Motion Intelligence** (Prashant).

A GitHub Action runs every 30 minutes, with no Claude subscription or credits. Claude is only used when you press **Fetch with Claude** in the app. Each run:

1. pulls fresh roles from the same official job-board and employer ATS APIs the Claude monitors use (Shine, Workable, Cutshort, Himalayas, Remotive, RemoteOK, Working Nomads, Jobicy, HN Who's Hiring, Dribbble, Motionographer, Greenhouse, Ashby, Lever, SmartRecruiters);
2. looks up more employers' own job boards by name (`scripts/discover_boards.py`, candidates in `research/candidates_<app>.txt`) and reads every board it finds on each run;
3. applies the same filters, fit scores, India-hiring checks, deduplication and alert rules;
4. saves the results in `db/` and publishes both apps on GitHub Pages.

Everything runs on GitHub's free plan. Public repositories get unlimited Actions minutes and free Pages hosting.

## Career agent (Motion Intelligence)

- **Fast lane:** `.github/workflows/fastlane.yml` checks every watched employer board in about 10 seconds and starts a full refresh when a new motion posting appears. `cloud/worker.js` starts it on time; see `cloud/README.md`.
- **100-point score and pay view:** `scripts/opportunity.py`, settings in `feeds/mi/agent.json`.
- **Phone alerts:** `scripts/notify.py`. Add any one set of secrets under **Settings → Secrets and variables → Actions**:

| Channel | Secrets |
|---|---|
| Telegram | `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` |
| WhatsApp (official Cloud API) | `WHATSAPP_TOKEN`, `WHATSAPP_PHONE_ID`, `WHATSAPP_TO`, optional `WHATSAPP_TEMPLATE` |
| ntfy push | `NTFY_TOPIC` |

Plan, limits and what is not possible: `docs/AGENT.md`.

## Extra free sources (optional keys)

Every run also reads `scripts/extra_sources.py`:

| Source | Key | What it adds |
|---|---|---|
| `inbox/<app>/` | none | LinkedIn, Naukri, Indeed and other search-index finds that Claude's monitor saves here when it runs |
| The Muse | none | design roles worldwide (Motion Intelligence) |
| Adzuna | free: `ADZUNA_APP_ID`, `ADZUNA_APP_KEY` from developer.adzuna.com | India-wide listings plus remote roles in the UK and US (Adzuna's predicted salaries are ignored) |
| Jooble | free: `JOOBLE_KEY` from jooble.org/api/about | aggregated listings from many Indian and global boards |
| Tavily | free: `TAVILY_API_KEY` from app.tavily.com (1,000 searches/month) | LinkedIn / Naukri / ATS search-index leads without Claude, 3 times a day |

Add keys under **Settings → Secrets and variables → Actions → New repository secret**. Sources without a key are skipped.
New finds are also written to `export/<app>_leads.json`, which Claude's monitor imports when it runs, so both versions stay in step.

## One-time setup (about 5 minutes)

1. Create a new **public** repository on GitHub, for example `job-intelligence`. Leave it empty.
2. Upload everything in this folder, including the hidden `.github` folder. You can either:
   - push with git: `git remote add origin https://github.com/<you>/job-intelligence.git && git push -u origin main`, or
   - drag the files into the repo page on github.com ("uploading an existing file"). If `.github/workflows/feeds.yml` doesn't upload, create it with **Add file → Create new file** and paste its contents.
3. Go to **Settings → Pages**, and under **Build and deployment → Source**, choose **GitHub Actions**.
4. Go to **Actions**. If GitHub asks, click **I understand my workflows, go ahead and enable them**. Then open **Hourly job feeds** and click **Run workflow** once.
5. After about 5 minutes the sites are live at:
   - `https://<you>.github.io/job-intelligence/` (landing page)
   - `https://<you>.github.io/job-intelligence/qa/` (QA Intelligence)
   - `https://<you>.github.io/job-intelligence/mi/` (Motion Intelligence)

From then on it refreshes at about :07 and :37 past every hour. GitHub can start scheduled runs a few minutes late when it's busy. Each run commits the updated data, which also stops GitHub from pausing the schedule for inactivity.

## What's the same, and what needs Claude

| | Free copy | Claude version |
|---|---|---|
| Hourly role feed from all live APIs | ✅ | ✅ |
| Fit scores, filters, Game QA / Software QA sections, India-hiring checks | ✅ | ✅ |
| Companies, pay context, alerts (bell) | ✅ | ✅ |
| Tracker, notes, saved searches, exports | ✅ (kept in your browser) | ✅ (synced to your account) |
| New LinkedIn / Naukri search-index leads, LinkedIn page and salary lookups | earlier ones kept | ✅ |
| AI analysis, outreach drafts, resume reading, people finders | ❌ | ✅ |
| Phone push alerts | ❌ (chosen: no alerts) | ✅ |

The two versions keep separate databases. The Claude apps and their scheduled monitors are unchanged.

## Privacy and rules

- Only public job postings, company names and public careers contacts are stored in `db/`. No resumes, tracker entries, notes, phone numbers or personal email addresses are in this repo.
- Your tracker and notes in the free copy are saved in the browser you use (localStorage). They don't sync between devices.
- Sources are read only through their official public APIs, with rate limits and robots.txt respected. LinkedIn, Naukri, Indeed and foundit pages are never fetched.
- Pay is shown only when the posting lists it or a salary site reports it for that exact employer (with the link). Everything else says Undisclosed; nothing is estimated.

## Files

```
.github/workflows/feeds.yml   30-minute schedule + Pages deploy
feeds/qa, feeds/mi            pipeline.py (fetch + score), sync.py (diff + alerts), companies.json, benchmarks.json
scripts/run_feed.py           runs one feed and applies the changes to db/
scripts/build_pages.py        builds site/ from web/ (adds the standalone runtime)
web/standalone.js             serves the app's data from data.json instead of Claude
db/                           the database (one JSON file per record)
```

Run locally (Python 3.10+, no packages needed): `python3 scripts/run_feed.py qa && python3 scripts/run_feed.py mi && python3 scripts/build_pages.py`, then `cd site && python3 -m http.server`.
