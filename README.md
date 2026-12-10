# skylerkaufman.com

Apex hub that routes to project subdomains:

- [volleyball.skylerkaufman.com](https://volleyball.skylerkaufman.com/) — achievements & results
- [health.skylerkaufman.com](https://health.skylerkaufman.com/)
- [travel.skylerkaufman.com](https://travel.skylerkaufman.com/)
- [books.skylerkaufman.com](https://books.skylerkaufman.com/)
- [career.skylerkaufman.com](https://career.skylerkaufman.com/)

Analytics tools at `volleyball-analytics.skylerkaufman.com` remain deployed and reachable by direct URL / legacy redirects, but stay intentionally unlisted from the landing page.

Deployed as Vercel project **skylerkaufman-hub** (`www` + apex → www).

Legacy volleyball paths (`/volley-chat/`, `/fivb-explorer/`, `/math-meteor/`, `/api/*`, etc.) permanently redirect to the analytics subdomain via `vercel.json`.

Achievements dashboard: [`skykauf/skyler-volleyball`](https://github.com/skykauf/skyler-volleyball). Analytics tools: [`skykauf/volleyball`](https://github.com/skykauf/volleyball).
