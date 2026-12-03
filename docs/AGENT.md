# Career agent: plan, what is built, and what is not possible

Principle: apply less, apply earlier, apply smarter. Everything here runs at ₹0 a month.

## How it fits together

```
Cloudflare Worker (timer, alert emails)        optional but recommended
        │ starts
        ▼
Fast lane (GitHub Action, ~10 s)   checks ~200 employer boards for new motion postings
        │ on a new posting
        ▼
Full refresh (GitHub Action)       all sources → dedupe → live check → India check → fit
        ▼
Opportunity score (rules, no AI)   seven parts, 100 points, reasons, pay view
        ▼
Alerts (WhatsApp / Telegram / ntfy)   cap per day, quiet hours, daily digest
        ▼
Site (GitHub Pages)                same data, score breakdown, pay view, #job=<id> links
```

## Built (Phase 1)

| Piece | File | Notes |
|---|---|---|
| Fast lane | `scripts/fastlane.py`, `.github/workflows/fastlane.yml` | ~200 boards in about 10 seconds; records minutes between posting and detection |
| On-time scheduler + alert-email reader | `cloud/worker.js` | needs your Cloudflare account; see `cloud/README.md` |
| 100-point score | `scripts/opportunity.py` | skills 25, pay 25, location 15, company 10, growth 10, freshness 10, contact access 5 |
| Pay view | `scripts/opportunity.py` | labelled stated / estimated / speculative; no figure unless a source gives one |
| Phone alerts | `scripts/notify.py` | switched on by secrets; 10 a day at most; quiet hours 23:00–07:30 IST; digest at 09:00 |
| Settings | `feeds/mi/agent.json` | target pay, weights, bands, alert rules |

## Real detection delay by source

| Source | Delay after posting |
|---|---|
| Watched employer boards (Greenhouse, Ashby, Lever, SmartRecruiters) | timer interval (2–5 min with the Worker) + ~3 min to score and alert |
| Same boards without the Worker | whenever GitHub runs the schedule: minutes to hours |
| Job boards (Shine, Workable, Cutshort, Himalayas, Remotive and others) | next full refresh |
| LinkedIn, Naukri, Indeed, Wellfound | when their alert email arrives (needs the email step in `cloud/README.md`) |

## Verified limits

| Service | What was checked | Source |
|---|---|---|
| GitHub Actions schedule | A 30-minute schedule in this repo ran every 2–2.5 hours | this repo's run history, Dec 2026 |
| Cloudflare Workers free | 100,000 requests/day, 5 cron triggers/account, 50 subrequests, 10 ms CPU per request | developers.cloudflare.com/workers/platform/limits |
| WhatsApp Cloud API | Free-form messages are free only for 24 h after you message the number; utility templates are free inside that window and charged outside it; there is no monthly free allowance | developers.facebook.com/documentation/business-messaging/whatsapp/pricing |

Not yet verified (needed for later phases): Telegram limits, free contact-lookup tiers, free model tiers.

## Not possible, and what is done instead

- **Instant discovery.** No job source pushes new postings to outsiders. Boards are polled; LinkedIn and Naukri arrive by alert email.
- **Unlimited free WhatsApp alerts.** Free only inside the 24-hour window. Reply to the bot once a day, or use Telegram or ntfy.
- **Salary for every role.** When no source gives a figure the pay view says so and judges from company type only.
- **Automated LinkedIn commenting or messaging.** Against LinkedIn's terms; drafts only, you post.

## Next phases

2. Pay intelligence from more sources, company signals, contact discovery.
3. Outreach drafts, mailbox integration, hiring posts, one-tap approval.
4. Application agent: approval mode, then autonomous after a dry-run week.
5. Outcome tracking and the weekly report.
