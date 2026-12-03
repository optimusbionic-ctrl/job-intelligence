# Hub worker: on-time checks and job-alert emails (free)

GitHub's own schedule is unreliable for frequent jobs. In this repo a "every 30 minutes" schedule actually ran
about every 2 to 2.5 hours. This small Cloudflare Worker starts the fast lane on time instead, and can also
read job-alert emails. It fits the Workers free plan (100,000 requests a day, 5 cron triggers per account).

## Set it up (about 10 minutes, once)

1. **Create a GitHub token.** GitHub → Settings → Developer settings → Fine-grained tokens → Generate new token.
   Repository access: only `job-intelligence`. Permissions: **Actions: Read and write**, **Contents: Read and write**.
   Copy the token.
2. **Create the Worker.** Cloudflare dashboard → Workers & Pages → Create → Worker → name it `job-hub` → Deploy.
   Then **Edit code**, replace everything with the contents of `cloud/worker.js`, and Deploy.
3. **Add settings.** Worker → Settings → Variables and Secrets:
   - `GITHUB_TOKEN` (type Secret): the token from step 1
   - `GITHUB_REPO` (text): `optimusbionic-ctrl/job-intelligence`
   - `APP` (text): `mi`
4. **Add the timer.** Worker → Settings → Triggers → Cron Triggers → Add → `*/5 * * * *` (every 5 minutes).
   Use `*/2 * * * *` for every 2 minutes; both are within the free plan.
5. **Check it.** GitHub → Actions → "Fast lane" should now show a run every few minutes.

## Optional: job-alert emails (LinkedIn, Naukri, Indeed, Wellfound)

This brings LinkedIn and Naukri roles in within a minute or two of the alert email, without scraping those sites.

1. Cloudflare → your domain → Email → Email Routing → enable it.
2. Routing rules → create an address such as `jobs@yourdomain` → Action: **Send to a Worker** → `job-hub`.
3. In LinkedIn, Naukri and the others, create job alerts for your target titles and set them to email
   immediately. In Gmail add a filter that forwards those alert emails to `jobs@yourdomain`
   (Gmail asks you to confirm the forwarding address once; the confirmation mail arrives in the Worker's
   logs: Worker → Logs → look for the confirmation link).

The email reader has been tested on a sample in the LinkedIn text layout only. Forward one real alert first and
check that a file appears under `inbox/mi/`.
