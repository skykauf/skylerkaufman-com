# skylerkaufman.com

Apex hub that routes to project subdomains:

- [health.skylerkaufman.com](https://health.skylerkaufman.com/) — metrics dashboard
- [travel.skylerkaufman.com](https://travel.skylerkaufman.com/) — year on a map
- [books.skylerkaufman.com](https://books.skylerkaufman.com/) — Goodreads library
- [volleyball.skylerkaufman.com](https://volleyball.skylerkaufman.com/) — achievements & results
- [career.skylerkaufman.com](https://career.skylerkaufman.com/) — GitHub timeline
- [education.skylerkaufman.com](https://education.skylerkaufman.com/) — high school and mit
- [writing.skylerkaufman.com](https://writing.skylerkaufman.com/) — school essays
- [finance.skylerkaufman.com](https://finance.skylerkaufman.com/) — income, spending and savings
- [gambling.skylerkaufman.com](https://gambling.skylerkaufman.com/) — sports betting results in units

Analytics tools at `volleyball-analytics.skylerkaufman.com` remain deployed and reachable by direct URL / legacy redirects, but stay intentionally unlisted from the landing page. `family.skylerkaufman.com` is likewise deployed but currently unlinked from the homepage.

Aggregate traffic for the hub and homepage-linked sites is at [skylerkaufman.com/visitors](https://skylerkaufman.com/visitors), including hourly page views, country counts, rejected non-US attempt totals, likely-bot totals inferred from recorded user agents, and region and city counts for new hub visits. The homepage link order is unchanged.

Deployed as Vercel project **skylerkaufman-hub** (`www` + apex → www).

Legacy volleyball paths (`/volley-chat/`, `/fivb-explorer/`, `/math-meteor/`, `/api/*`, etc.) permanently redirect to the analytics subdomain via `vercel.json`.

Achievements dashboard: [`skykauf/skyler-volleyball`](https://github.com/skykauf/skyler-volleyball). Analytics tools: [`skykauf/volleyball`](https://github.com/skykauf/volleyball).
